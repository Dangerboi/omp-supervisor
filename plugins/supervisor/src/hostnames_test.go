package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// served is a tool as the server answers it, middlewares and all.
func served(t *testing.T, name string, args map[string]any) (bool, string) {
	t.Helper()
	request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(newSupervisorMCPServer().HandleMessage(context.Background(), request))
	if err != nil {
		t.Fatal(err)
	}
	var response struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &response); err != nil || len(response.Result.Content) == 0 {
		t.Fatalf("%s: %s", name, raw)
	}
	return response.Result.IsError, response.Result.Content[0].Text
}

// jobFrom is a job as a record on disk holds it.
func jobFrom(t *testing.T, record string) *Job {
	t.Helper()
	job := &Job{}
	if err := json.Unmarshal([]byte(record), job); err != nil {
		t.Fatal(err)
	}
	globalStore.add(job)
	return job
}

// hiddenEnv is a hold env with one machine the anonymous caller may not use.
func hiddenEnv(t *testing.T, alias string) holdEnv {
	t.Helper()
	e := newHoldEnv(t)
	e.addHost(alias, map[string]any{"policy": hidden()})
	return e
}

// syncedRecord is a finished synced job whose every text from a host names a machine.
func syncedRecord(t *testing.T, id, name string) *Job {
	t.Helper()
	said := "ssh: connect to host " + name + " port 22: refused"
	note := func(text string) hostNote { return hostNote{Machine: "sync-host", Text: text} }
	record, err := json.Marshal(map[string]any{
		"id": id, "status": "error", "machine": "sync-host", "report": "setup said: " + said, "report_from": "sync-host",
		"sync": map[string]any{
			"base": "abc", "error": note("collect: " + said), "kept": note("kept: " + said), "warnings": []hostNote{note("warned: " + said)},
			"landing": map[string]any{"state": "waiting", "reason": note("landing: " + said)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return jobFrom(t, string(record))
}

func TestABrokenMachinesFileReplacesNoAnswer(t *testing.T) {
	e := newHoldEnv(t)
	jobFrom(t, `{"id":"sub_local","status":"done","machine":"hub-test","report":"all done"}`)
	running := jobFrom(t, `{"id":"sub_running","status":"running","machine":"hub-test"}`)
	synced := syncedRecord(t, "sub_synced", "jumpbox")
	if err := os.WriteFile(os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	for tool, args := range map[string]map[string]any{
		"status": {"job_id": "sub_local"}, "result": {"job_id": "sub_local"}, "jobs": {}, "cancel": {"job_id": running.ID},
	} {
		if refused, text := served(t, tool, args); refused {
			t.Errorf("%s: %s", tool, text)
		}
	}
	// What a host said is the one thing that cannot be shown.
	refused, text := served(t, "result", map[string]any{"job_id": synced.ID})
	if refused || strings.Contains(text, "jumpbox") || !strings.Contains(text, "withheld") || !strings.Contains(text, `"status":"error"`) {
		t.Errorf("result of the synced job: %v %s", refused, text)
	}
	if notice := completionAgentText(globalStore.get("sub_local"), "event"); !strings.Contains(notice, "all done") {
		t.Errorf("notice: %s", notice)
	}
	_ = e
}

func TestCleaningTouchesOnlyWhatAHostSaid(t *testing.T) {
	// Hidden machines can be named like any word of an answer.
	for _, name := range []string{"done", "test"} {
		t.Run(name, func(t *testing.T) {
			hiddenEnv(t, name)
			jobFrom(t, `{"id":"sub_agent","status":"done","machine":"sync-host","title":"test","report":"go test ./... is done"}`)
			for _, tool := range []string{"status", "result"} {
				_, text := served(t, tool, map[string]any{"job_id": "sub_agent"})
				if strings.Contains(text, "another host") || !strings.Contains(text, `"status":"done"`) {
					t.Errorf("%s: %s", tool, text)
				}
			}
		})
	}
}

func TestEveryTextFromAHostIsCleanedOnItsWayOut(t *testing.T) {
	e := hiddenEnv(t, "jumpbox")
	job := syncedRecord(t, "sub_synced", "jumpbox")
	reconnecting := jobFrom(t, `{"id":"sub_again","status":"running","machine":"sync-host","sync":{"base":"abc","phase":"reconnecting","last_error":{"machine":"sync-host","text":"ssh: jumpbox refused"}}}`)
	said := func(what, text string) {
		t.Helper()
		if strings.Contains(text, "jumpbox") || !strings.Contains(text, "another host") {
			t.Errorf("%s: %s", what, text)
		}
	}
	for _, tool := range []string{"status", "result"} {
		_, text := served(t, tool, map[string]any{"job_id": job.ID})
		said(tool, text)
	}
	_, text := served(t, "status", map[string]any{"job_id": reconnecting.ID})
	said("status while reconnecting", text)
	_, text = served(t, "jobs", map[string]any{})
	said("jobs", text)
	payload, err := json.Marshal(buildCompletionPayload(job))
	if err != nil {
		t.Fatal(err)
	}
	said("webhook", string(payload))
	said("agent notice", completionAgentText(job, "event"))

	e.write(filepath.Join(e.bin, "broke"), "echo 'ssh: connect to host jumpbox port 22: refused' >&2\nexit 255\n")
	e.setMachine("broke", t.TempDir(), nil)
	// The models of a host are asked over ssh here, not made up.
	keepHubGlobals(t)
	loadMachineModels = fetchMachineModels
	for what, call := range map[string]struct {
		tool string
		args map[string]any
	}{
		"a refused launch":   {"run", map[string]any{"machine": "broke", "cwd": e.repo, "prompt": "x", "sync": map[string]any{}}},
		"a host's models":    {"models", map[string]any{"machine": "broke"}},
		"a host's session":   {"session", map[string]any{"machine": "broke", "session_id": "0199aaaa-bbbb"}},
		"a host's checkouts": {"checkouts", map[string]any{}},
	} {
		_, text := served(t, call.tool, call.args)
		said(what, text)
	}
}

func TestACronAndAScheduleKeepHiddenHostsToThemselves(t *testing.T) {
	hiddenEnv(t, "jumpbox")
	var run CronRun
	if err := json.Unmarshal([]byte(`{"job_id":"sub_c","status":"start_failed","trigger":"schedule","error":"ssh: jumpbox refused","error_from":"sync-host","report":"ssh: jumpbox refused","report_from":"sync-host"}`), &run); err != nil {
		t.Fatal(err)
	}
	crons, err := newCronStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	keepHubGlobals(t)
	globalCrons = crons
	crons.mu.Lock()
	cronJob := &Cron{ID: "crn_1", Name: "nightly", History: []CronRun{run}}
	crons.items[cronJob.ID] = cronJob
	crons.mu.Unlock()
	if _, text := served(t, "cron", map[string]any{"action": "history", "cronId": "crn_1", "cron_id": "crn_1"}); strings.Contains(text, "jumpbox") || !strings.Contains(text, "another host") {
		t.Errorf("history: %s", text)
	}
	if message := newCronMessage(cronJob, run).text(); strings.Contains(message, "jumpbox") || !strings.Contains(message, "another host") {
		t.Errorf("delivery: %s", message)
	}
}

func TestAnswersAskSSHNothingWhereNothingIsHidden(t *testing.T) {
	e := newHoldEnv(t)
	e.addHost("jumpbox", nil)
	fake := filepath.Join(filepath.SplitList(os.Getenv("PATH"))[0], "ssh")
	data, err := os.ReadFile(fake)
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(e.bin, "asked")
	e.write(fake, `[ "$1" = -G ] && echo x >> `+shellQuote(log)+`
`+strings.TrimPrefix(string(data), "#!/bin/sh\n"))
	sshResolutions.Clear()
	job := syncedRecord(t, "sub_synced", "jumpbox")
	for _, tool := range []string{"status", "result"} {
		if _, text := served(t, tool, map[string]any{"job_id": job.ID}); !strings.Contains(text, "jumpbox") {
			t.Errorf("%s changed: %s", tool, text)
		}
	}
	if asked, _ := os.ReadFile(log); len(asked) != 0 {
		t.Errorf("ssh was asked about a host %d times", strings.Count(string(asked), "x"))
	}
}

func TestJumpHostsOfAHiddenMachineAreHiddenAndSSHIsAskedOnce(t *testing.T) {
	e := hiddenEnv(t, "jumpbox")
	log := filepath.Join(e.bin, "asked")
	// ssh says the hidden machine goes through "gate", and fails for another one.
	data, err := os.ReadFile(filepath.Join(filepath.SplitList(os.Getenv("PATH"))[0], "ssh"))
	if err != nil {
		t.Fatal(err)
	}
	e.write(filepath.Join(filepath.SplitList(os.Getenv("PATH"))[0], "ssh"), `[ "$1" = -G ] && { case "$*" in
*" jumpbox "*) echo 'proxyjump me@gate:22'; exit 0 ;;
*" unresolved "*) echo x >> `+shellQuote(log)+`; exit 1 ;;
*) exit 0 ;;
esac; }
`+strings.TrimPrefix(string(data), "#!/bin/sh\n"))
	e.addHost("unresolved", map[string]any{"policy": hidden()})
	sshResolutions.Clear()
	job := syncedRecord(t, "sub_synced", "gate")
	for range 3 {
		if _, text := served(t, "result", map[string]any{"job_id": job.ID}); strings.Contains(text, "gate") {
			t.Fatalf("result: %s", text)
		}
	}
	if asked, _ := os.ReadFile(log); strings.Count(string(asked), "x") != 1 {
		t.Errorf("ssh was asked %d times", strings.Count(string(asked), "x"))
	}
}

func TestALateFailureOfAHeldJobIsNotBlamedOnTheLaunchLimit(t *testing.T) {
	e := newHoldEnv(t)
	e.intercept(filepath.Join(e.host.Dir, "ssh.real"), "sync_receive", `sleep 3; echo '{"type":"error","op":"sync_receive","code":"host_error","message":"disk full"}'; exit 1`)
	e.down()
	job, _ := e.launchHeld(e.host.Alias, nil)
	syncLaunchLimit = 2 * time.Second
	e.up()
	report, _ := e.final(job)["report"].(string)
	if !strings.Contains(report, "disk full") || strings.Contains(report, "did not finish within") {
		t.Fatalf("report: %s", report)
	}
}

func TestAHeldJobWaitsOutAGatewayThatCannotStart(t *testing.T) {
	e := newHoldEnv(t)
	newAccessEnv(t, e.syncEnv, map[string]string{}, accessModel)
	globalModelGateway.locate = func() (string, error) { return "", errors.New("no omp on the hub") }
	logged := captureLog(t)
	e.down()
	job, _ := e.launchHeld(e.host.Alias, map[string]any{"model": accessTask})
	e.up()
	e.stillWaiting(job, logged, "gateway down")
}

func TestAHeldJobWaitsOutAGitLock(t *testing.T) {
	if !waitsOn(&gitError{command: "update-ref", err: errors.New("exit status 128"), stderr: "fatal: Unable to create '/repo/.git/refs/x.lock': File exists."}) {
		t.Error("a git lock ends a held job")
	}
}

func TestAQuotaEndKeepsTheMachineOfWhatItQuotes(t *testing.T) {
	hiddenEnv(t, "secretbox")
	job := jobFrom(t, `{"id":"sub_quota","status":"running","machine":"secretbox"}`)
	job.mu.Lock()
	globalStore.endAfterQuotaLocked(job, "failed to launch: ssh: connect to host secretbox port 22: refused")
	// The job's own machine is the field of that name; only the quoted text has to hide it.
	_, text := served(t, "result", map[string]any{"job_id": job.ID})
	var result map[string]any
	if err := json.Unmarshal([]byte(text), &result); err != nil {
		t.Fatal(err)
	}
	if report, _ := result["report"].(string); strings.Contains(report, "secretbox") || !strings.Contains(report, "another host") {
		t.Fatalf("result: %s", text)
	}
}
