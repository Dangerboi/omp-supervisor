package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// scriptedChild answers RPC commands from a function: data for success, an error text for a refusal.
type scriptedChild struct {
	job   *Job
	child *rpcChild
	out   io.WriteCloser
	log   string
}

func startScriptedChild(t *testing.T, answer func(cmd map[string]any) (any, string)) *scriptedChild {
	t.Helper()
	dir := newTestStores(t)
	childStdin, supervisorWrites := io.Pipe()
	supervisorReads, childStdout := io.Pipe()
	logFile, err := os.Create(filepath.Join(dir, "subagents.log"))
	if err != nil {
		t.Fatal(err)
	}
	job := &Job{ID: "sub_parent", PID: os.Getpid(), Status: "running", Steerable: true, StartTime: time.Now(), CWD: dir, LogPath: logFile.Name(), RootSessionID: "root-1", ParentSessionID: "parent-1"}
	prompted := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(childStdin)
		scanner.Buffer(nil, 4<<20)
		for scanner.Scan() {
			var cmd map[string]any
			if json.Unmarshal(scanner.Bytes(), &cmd) != nil {
				continue
			}
			data, refusal := answer(cmd)
			resp := map[string]any{"type": "response", "id": cmd["id"], "command": cmd["type"], "success": refusal == ""}
			if refusal != "" {
				resp["error"] = refusal
			} else if data != nil {
				resp["data"] = data
			}
			line, _ := json.Marshal(resp)
			childStdout.Write(append(line, '\n'))
			if cmd["type"] == "prompt" {
				close(prompted)
			}
		}
	}()
	child := startRPCChild(globalStore, job, supervisorWrites, supervisorReads, logFile, "work")
	job.mu.Lock()
	job.rpc = child
	job.mu.Unlock()
	globalStore.add(job)
	t.Cleanup(func() {
		child.close()
		childStdout.Close()
		childStdin.Close()
		<-child.readDone
		logFile.Close()
	})
	s := &scriptedChild{job: job, child: child, out: childStdout, log: logFile.Name()}
	s.emit(t, map[string]any{"type": "ready"})
	select {
	case <-prompted:
	case <-time.After(10 * time.Second):
		t.Fatal("the job was never prompted")
	}
	return s
}

func (s *scriptedChild) emit(t *testing.T, frame any) {
	t.Helper()
	line, err := json.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.out.Write(append(line, '\n')); err != nil {
		t.Fatal(err)
	}
}

func (s *scriptedChild) lifecycle(t *testing.T, id, status string) {
	s.emit(t, map[string]any{"type": "subagent_lifecycle", "payload": map[string]any{"id": id, "agent": "task", "description": "look " + id, "status": status}})
}

func callSubagents(t *testing.T, args map[string]any) (map[string]any, string) {
	t.Helper()
	args["job_id"] = "sub_parent"
	result, payload := callTool(t, handleSubagents, args)
	if result.IsError {
		return nil, fmt.Sprint(result.Content)
	}
	return payload, ""
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestSubagentRecordSurvivesTheJobAndARestart(t *testing.T) {
	var live []any
	s := startScriptedChild(t, func(cmd map[string]any) (any, string) {
		if cmd["type"] == "get_subagents" {
			return map[string]any{"subagents": live}, ""
		}
		return nil, ""
	})
	live = []any{map[string]any{"id": "Late", "agent": "scout", "status": "running", "task": "seen only in the live list", "lastUpdate": 1}}
	s.lifecycle(t, "Alpha", "started")
	s.child.mu.Lock()
	quiet := time.Now().Add(-time.Hour)
	s.child.lastActivity = quiet
	s.child.mu.Unlock()
	saved := func() string {
		data, _ := os.ReadFile(filepath.Join(globalStore.dataDir, "sub_parent.json"))
		return string(data)
	}
	eventually(t, "the start to be saved", func() bool { return strings.Contains(saved(), "Alpha") })
	s.emit(t, map[string]any{"type": "subagent_progress", "payload": map[string]any{"agent": "task", "task": "long task", "progress": map[string]any{"id": "Alpha", "status": "running", "resolvedModel": "stub/slow"}}})
	eventually(t, "the progress", func() bool {
		s.job.mu.RLock()
		defer s.job.mu.RUnlock()
		return s.job.Subagents[0].Model == "stub/slow"
	})
	if strings.Contains(saved(), "stub/slow") {
		t.Error("a progress frame rewrote the job file")
	}
	s.child.mu.Lock()
	if !s.child.lastActivity.Equal(quiet) {
		t.Error("subagent frames counted as activity of the job")
	}
	s.child.mu.Unlock()

	payload, refused := callSubagents(t, map[string]any{})
	if refused != "" || payload["live"] != true || len(payload["subagents"].([]any)) != 2 {
		t.Fatalf("live list = %v %s", payload, refused)
	}
	s.lifecycle(t, "Alpha", "completed")
	eventually(t, "the end to be saved", func() bool { return strings.Contains(saved(), "completed") })
	if capture, _ := os.ReadFile(s.log); bytes.Contains(capture, []byte("subagent")) {
		t.Errorf("the job's capture holds subagent traffic: %s", capture)
	}

	reloaded, err := newJobStore(filepath.Dir(globalStore.dataDir))
	if err != nil {
		t.Fatal(err)
	}
	old := globalStore
	globalStore = reloaded
	defer func() { globalStore = old }()
	payload, refused = callSubagents(t, map[string]any{"action": "list"})
	if refused != "" || payload["live"] != false {
		t.Fatalf("list after a restart = %v %s", payload, refused)
	}
	first := payload["subagents"].([]any)[0].(map[string]any)
	if first["id"] != "Alpha" || first["status"] != "completed" || first["model"] != "stub/slow" || first["task"] != "long task" || first["ended_at"] == nil {
		t.Errorf("record after a restart = %v", first)
	}
	for _, args := range []map[string]any{{"action": "read"}, {"action": "steer", "text": "x"}, {"action": "cancel"}} {
		args["subagent_id"] = "Alpha"
		if _, refused := callSubagents(t, args); !strings.Contains(refused, "no longer running") {
			t.Errorf("%v on an ended job = %q", args, refused)
		}
	}
}

func TestSubagentRecordIsBounded(t *testing.T) {
	job := &Job{}
	now := time.Now()
	job.noteSubagentLocked(subagentPayload{ID: "running", Status: "started"}, true, now)
	for i := range maxSubagentRecords + 5 {
		id := fmt.Sprintf("done-%d", i)
		job.noteSubagentLocked(subagentPayload{ID: id, Status: "started", Description: strings.Repeat("é", 5000), Task: strings.Repeat("x", 5000)}, true, now)
		job.noteSubagentLocked(subagentPayload{ID: id, Status: "failed"}, true, now)
	}
	job.noteSubagentLocked(subagentPayload{ID: strings.Repeat("i", maxSubagentIDBytes+1), Status: "started"}, true, now)
	if len(job.Subagents) != maxSubagentRecords || job.SubagentsDropped != 6 {
		t.Errorf("kept %d, dropped %d", len(job.Subagents), job.SubagentsDropped)
	}
	if job.Subagents[0].ID != "running" {
		t.Error("a running subagent was dropped before finished ones")
	}
	if last := job.Subagents[len(job.Subagents)-1]; len(last.Description) > maxSubagentText || len(last.Task) > maxSubagentTask {
		t.Errorf("fields were not cut: %d %d", len(last.Description), len(last.Task))
	}
}

// ompRead mimics omp's get_subagent_messages: parsed entries from a byte on, malformed lines dropped.
func ompRead(file string) func(int64) (*subagentTranscript, error) {
	return func(from int64) (*subagentTranscript, error) {
		reset := from > int64(len(file))
		if reset {
			from = 0
		}
		rest := file[from:]
		rest = rest[:strings.LastIndex(rest, "\n")+1]
		t := &subagentTranscript{FromByte: from, NextByte: from + int64(len(rest)), Reset: reset}
		for _, line := range strings.Split(rest, "\n") {
			if line != "" && json.Valid([]byte(line)) {
				t.Entries = append(t.Entries, json.RawMessage(strings.ReplaceAll(line, "\u2028", `\u2028`)))
			}
		}
		return t, nil
	}
}

func TestSubagentPagesCoverEveryMessageOnce(t *testing.T) {
	message := func(i int, text string) string {
		return fmt.Sprintf(`{"type":"message","id":"%d","message":{"role":"user","content":[{"type":"text","text":"%d:%s"}]}}`+"\n", i, i, text)
	}
	clean, damaged := `{"type":"session","id":"s"}`+"\n", "{\"type\":\"session\"}\n\n{torn\n"
	for i := range 40 {
		line := message(i, strings.Repeat("é", i*7%50))
		clean += line + `{"type":"model_change"}` + "\n"
		damaged += line
		if i%9 == 4 {
			damaged += "{\"type\":\"message\",\"mess\n" + strings.Replace(line, `"id":"`, `"id":"u`+"\u2028", 1)
		}
	}
	for name, file := range map[string]string{"clean": clean, "damaged": damaged + `{"type":"message","unfinished`} {
		read := ompRead(file)
		whole, _ := read(0)
		var want, got []string
		for _, entry := range whole.Entries {
			if m, ok := subagentEntryMessage(entry); ok {
				want = append(want, m.Text)
			}
		}
		after, pages := int64(0), 0
		for more := true; more; pages++ {
			transcript, _ := read(after)
			page, err := pageSubagentTranscript(transcript, 400, read)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if page.Next <= after {
				t.Fatalf("%s: the cursor stayed at %d", name, after)
			}
			for _, m := range page.Messages {
				got = append(got, m.Text)
			}
			after, more = page.Next, page.More
		}
		if pages < 5 || strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("%s: %d pages gave %d messages, want %d", name, pages, len(got), len(want))
		}
		transcript, _ := read(after)
		if page, err := pageSubagentTranscript(transcript, 400, read); err != nil || len(page.Messages) != 0 || page.More || page.Next != after {
			t.Errorf("%s: reading past the end = %+v %v", name, page, err)
		}
	}

	long := message(0, strings.Repeat("x", 5000)) + message(1, "short")
	transcript, _ := ompRead(long)(0)
	page, err := pageSubagentTranscript(transcript, 100, ompRead(long))
	if err != nil || len(page.Messages) != 1 || !page.Messages[0].Truncated || len(page.Messages[0].Text) != 100 || !page.More || page.Next != int64(len(message(0, strings.Repeat("x", 5000)))) {
		t.Errorf("an oversized message = %+v %v", page, err)
	}
	if transcript, _ = ompRead(long)(1 << 30); !transcript.Reset {
		t.Error("a cursor past the file was not reported as a reset")
	}
}

func chunkLines(frame []byte, size int) []string {
	var lines []string
	count := (len(frame) + size - 1) / size
	for i := range count {
		part := frame[i*size : min(len(frame), (i+1)*size)]
		lines = append(lines, fmt.Sprintf(`{"type":"rpc_chunk","chunkId":"rpc-1","index":%d,"count":%d,"byteLength":%d,"data":"%s"}`, i, count, len(frame), base64.StdEncoding.EncodeToString(part)))
	}
	return lines
}

func TestLargeSubagentTranscriptArrivesInChunks(t *testing.T) {
	var s *scriptedChild
	ready := make(chan struct{})
	version := 1
	entry := `{"type":"message","message":{"role":"assistant","content":"` + strings.Repeat("y", 3<<20) + `"}}`
	s = startScriptedChild(t, func(cmd map[string]any) (any, string) {
		switch cmd["type"] {
		case "negotiate_protocol":
			version = 2
		case "get_subagent_messages":
			if version == 1 {
				return nil, "RPC response exceeded the transport limit"
			}
			<-ready
			frame := fmt.Sprintf(`{"type":"response","id":%q,"command":"get_subagent_messages","success":true,"data":{"fromByte":0,"nextByte":%d,"entries":[%s]}}`, cmd["id"], len(entry)+1, entry)
			for _, line := range chunkLines([]byte(frame), 256<<10) {
				io.WriteString(s.out, line+"\n")
			}
		}
		return nil, ""
	})
	close(ready)
	payload, refused := callSubagents(t, map[string]any{"action": "read", "subagent_id": "Alpha", "max_chars": 500})
	if refused != "" {
		t.Fatal(refused)
	}
	got := payload["messages"].([]any)[0].(map[string]any)
	if got["truncated"] != true || len(got["text"].(string)) != 500 || payload["next"] != float64(len(entry)+1) || payload["more"] != false {
		t.Errorf("large read = next %v more %v truncated %v", payload["next"], payload["more"], got["truncated"])
	}

	job := []byte(`{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"` + strings.Repeat("z", 2<<20) + `"}]}}`)
	for _, line := range chunkLines(job, 256<<10) {
		io.WriteString(s.out, line+"\n")
	}
	s.emit(t, map[string]any{"type": "turn_start"})
	eventually(t, "the job's own frames in the capture", func() bool {
		capture, _ := os.ReadFile(s.log)
		return bytes.Contains(capture, []byte("turn_start"))
	})
	capture, _ := os.ReadFile(s.log)
	if bytes.Contains(capture, []byte("rpc_chunk")) || bytes.Contains(capture, []byte("yyyy")) || !bytes.Contains(capture, []byte(`"type":"message_end"`)) || len(capture) > 1<<20 {
		t.Errorf("capture after chunked frames is %d bytes and must hold only the job's own, shortened frame", len(capture))
	}
}

func TestSubagentActionsAndRefusals(t *testing.T) {
	sent := make(chan map[string]any, 10)
	refuse := map[string]string{}
	startScriptedChild(t, func(cmd map[string]any) (any, string) {
		kind, _ := cmd["type"].(string)
		if refuse[kind] != "" {
			return nil, refuse[kind]
		}
		switch kind {
		case "steer_subagent":
			sent <- cmd
		case "cancel_subagent":
			return map[string]any{"cancelled": cmd["subagentId"] == "Alpha"}, ""
		}
		return nil, ""
	})
	steer := map[string]any{"action": "steer", "subagent_id": "Alpha", "text": "hurry", "source": map[string]any{"kind": "agent", "from": "agt_1"}}
	if payload, refused := callSubagents(t, steer); refused != "" || payload["delivered"] != true {
		t.Fatalf("steer = %v %s", payload, refused)
	}
	if cmd := <-sent; cmd["message"] != "agt_1: hurry" || cmd["subagentId"] != "Alpha" {
		t.Errorf("steer sent %v", cmd)
	}
	if payload, refused := callSubagents(t, map[string]any{"action": "cancel", "subagent_id": "Alpha"}); refused != "" || payload["cancelled"] != true {
		t.Errorf("cancel = %v %s", payload, refused)
	}
	if payload, refused := callSubagents(t, map[string]any{"action": "cancel", "subagent_id": "Gone"}); refused != "" || payload["cancelled"] != false || payload["note"] == nil {
		t.Errorf("cancel of a finished subagent = %v %s", payload, refused)
	}
	for _, action := range []string{"list", "read", "steer", "cancel"} {
		if _, refused := callSubagents(t, map[string]any{"action": action, "subagent_id": "Alpha", "text": "x", "caller_session_id": "stranger"}); !strings.Contains(refused, "not a parent") {
			t.Errorf("%s by a stranger = %q", action, refused)
		}
	}
	refuse["steer_subagent"] = "Subagent not running: Alpha"
	if _, refused := callSubagents(t, steer); !strings.Contains(refused, "Subagent not running: Alpha") || !strings.Contains(refused, "between two turns") {
		t.Errorf("refused steer = %q", refused)
	}
	refuse["get_subagents"] = "Unknown command: get_subagents"
	if _, refused := callSubagents(t, map[string]any{}); !strings.Contains(refused, "does not support subagents") {
		t.Errorf("list on an old omp = %q", refused)
	}
	for _, args := range []map[string]any{{"action": "kill"}, {"action": "read"}, {"action": "steer", "subagent_id": "Alpha"}, {"action": "read", "subagent_id": "Alpha", "after": -1.0}, {"action": "read", "subagent_id": "Alpha", "after": "5"}} {
		if _, refused := callSubagents(t, args); refused == "" {
			t.Errorf("%v was accepted", args)
		}
	}
	for _, job := range []*Job{{ID: "sub_cloud", Status: "running", Backend: "devin"}, {ID: "sub_print", Status: "running"}, {ID: "sub_old", Status: "done", Steerable: true}} {
		globalStore.add(job)
		if result, payload := callTool(t, handleSubagents, map[string]any{"job_id": job.ID}); !result.IsError {
			t.Errorf("list on %s = %v, want an error", job.ID, payload)
		}
	}
}

func TestSubagentIDNeverReachesTheWholeJob(t *testing.T) {
	newTestStores(t)
	t.Setenv("HOME", t.TempDir())
	job := &Job{ID: "sub_parent", PID: os.Getpid(), Status: "running", Steerable: true, StartTime: time.Now()}
	globalStore.add(job)
	ts := policyServer(t)
	for _, tool := range []string{"cancel", "steer", "message", "extend"} {
		for _, key := range []string{"subagent_id", "subagentId"} {
			refused := callAs(t, ts, "", tool, map[string]any{"job_id": job.ID, key: "Alpha", "text": "x", "add": "1h"})
			if !strings.Contains(errText(refused), "whole job") {
				t.Errorf("%s with %s = %v", tool, key, refused)
			}
		}
	}
	if job.Status != "running" {
		t.Errorf("the job was changed: %s", job.Status)
	}
}
