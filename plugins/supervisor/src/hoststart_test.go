package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// startCommand sets a start command on the env's own host, which logs each run before script.
func (e holdEnv) startCommand(script string, extra map[string]any) (runs func() int) {
	e.t.Helper()
	log := filepath.Join(e.bin, "starts")
	command := filepath.Join(e.bin, "start-host")
	e.write(command, "echo x >> "+shellQuote(log)+"\n"+script+"\n")
	entry := map[string]any{"start": []string{command, "now"}}
	for key, value := range extra {
		entry[key] = value
	}
	e.setMachine(e.host.Alias, e.host.Home, entry)
	return func() int {
		data, _ := os.ReadFile(log)
		return strings.Count(string(data), "x")
	}
}

// brings is a start command that lets the host answer again.
func (e holdEnv) brings() string {
	return "rm -f " + shellQuote(filepath.Join(e.host.Dir, "cut-hello")) + " " + shellQuote(filepath.Join(e.host.Dir, "cut-host_load"))
}

func fastHostStart(t *testing.T) {
	limit, probe := hostStartLimit, hostStartProbe
	hostStartLimit, hostStartProbe = 20*time.Second, 20*time.Millisecond
	t.Cleanup(func() { hostStartLimit, hostStartProbe = limit, probe })
}

func TestAHostThatIsOffIsStartedForAJob(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand("[ \"$1\" = now ] && "+e.brings(), nil)
	e.down()
	// Also for a caller that cannot answer a question.
	for _, mode := range []string{"ask", "skip", ""} {
		e.down()
		delete(globalStore.placing().starts, e.host.Alias)
		before := runs()
		refused, receipt := e.ask(e.host.Alias, mode, "s1", "[write a"+mode+".txt]", nil)
		if refused || receipt["host_down"] != nil {
			t.Fatalf("%q: %v", mode, receipt)
		}
		result := e.final(e.job(receipt))
		if result["status"] != "done" || runs() != before+1 {
			t.Fatalf("%q: %d runs, %v", mode, runs()-before, result)
		}
		if warnings, _ := json.Marshal(syncOf(t, result)["warnings"]); !strings.Contains(string(warnings), "its start command was run") {
			t.Fatalf("%q: warnings %s", mode, warnings)
		}
	}
	// A host that is up is left alone.
	before := runs()
	job, _ := e.launched("x", nil)
	if e.final(job); runs() != before {
		t.Fatal("started a host that answers")
	}
}

func TestAContinuedJobStartsItsHost(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand(e.brings(), nil)
	first, _ := e.launched("[write first.txt]", nil)
	e.final(first)
	e.down()
	second := e.job(e.steer(first, "[write second.txt]"))
	if result := e.final(second); result["status"] != "done" || runs() != 1 || e.branchFile(second, "second.txt") != "second.txt" {
		t.Fatalf("%d runs, %v", runs(), result)
	}

	e.startCommand("exit 4", nil)
	delete(globalStore.placing().starts, e.host.Alias)
	e.down()
	failed := e.final(e.job(e.steer(second, "x")))
	if report, _ := failed["report"].(string); failed["status"] != "error" || !strings.Contains(report, "Its start command failed (exit status 4)") {
		t.Fatalf("a failed start: %v", failed)
	}
	e.up()
	if result := e.final(e.job(e.steer(second, "[write third.txt]"))); result["status"] != "done" {
		t.Fatalf("continued once the host is back: %v", result)
	}
}

func TestAFailedStartLeavesTheJobHeldAndIsNotRepeatedAtEveryTry(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand("echo the-secret-detail; exit 3", nil)
	e.down()
	job, receipt := e.launchHeld(e.host.Alias, nil)
	reason := downOf(t, receipt)[e.host.Alias]["reason"].(string)
	if !strings.Contains(reason, "Connection refused") || !strings.Contains(reason, "Its start command failed (exit status 3)") || strings.Contains(reason, "the-secret-detail") {
		t.Fatalf("reason: %q", reason)
	}
	e.triedWhileDown()
	if runs() != 1 {
		t.Fatalf("%d runs for one failure", runs())
	}
	// The user's Retry runs it again, and now it works.
	e.startCommand(e.brings(), nil)
	e.hosts("retry", e.host.Alias, "s1")
	if result := e.final(job); result["status"] != "done" || runs() != 2 {
		t.Fatalf("after Retry: %d runs, %v", runs(), result)
	}
}

func TestAFailedStartIsTriedAgainLater(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	again := hostStartAgain
	hostStartAgain = 0
	t.Cleanup(func() { hostStartAgain = again })
	// The host in between is off at first, so the first run cannot work.
	runs := e.startCommand("[ $(wc -l < "+shellQuote(filepath.Join(e.bin, "starts"))+") -gt 1 ] || exit 1\n"+e.brings(), nil)
	e.down()
	job, _ := e.launchHeld(e.host.Alias, nil)
	if result := e.final(job); result["status"] != "done" || runs() != 2 {
		t.Fatalf("%d runs, %v", runs(), result)
	}
}

func TestAStartCommandHasATimeLimit(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	hostStartLimit = 500 * time.Millisecond
	for name, tc := range map[string]struct{ script, want string }{
		"hangs":   {"sleep 300", "did not finish within 500ms"},
		"no host": {"true", "still did not answer within 500ms"},
	} {
		delete(globalStore.placing().starts, e.host.Alias)
		e.startCommand(tc.script, nil)
		e.down()
		began := time.Now()
		refused, out := e.ask(e.host.Alias, "", "", "x", nil)
		if text, _ := out["__error_text"].(string); !refused || !strings.Contains(text, tc.want) {
			t.Errorf("%s: %v", name, out)
		}
		if took := time.Since(began); took > 10*time.Second {
			t.Errorf("%s: took %s", name, took)
		}
	}
}

func TestTwoJobsShareOneStart(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	gate := filepath.Join(e.bin, "gate")
	runs := e.startCommand("while [ ! -e "+shellQuote(gate)+" ]; do sleep 0.02; done; "+e.brings(), nil)
	e.down()
	done := make(chan map[string]any, 2)
	for _, prompt := range []string{"[write one.txt]", "[write two.txt]"} {
		args := e.args(prompt)
		args["machine"] = e.host.Alias
		go func() {
			_, out := callTool(t, handleRun, args)
			done <- out
		}()
	}
	e.until("both jobs to have asked the host", func() bool { return e.refused("hello") >= 2 && runs() == 1 })
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if result := e.final(e.job(<-done)); result["status"] != "done" {
			t.Fatalf("result: %v", result)
		}
	}
	if runs() != 1 {
		t.Fatalf("%d runs", runs())
	}
}

func TestASkippedHostAndOneThatRefusesAreNotStarted(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand(e.brings(), nil)
	e.hosts("skip", e.host.Alias, "s1")
	e.down()
	for _, machine := range []string{e.host.Alias, "auto"} {
		if refused, out := e.ask(machine, "ask", "s1", "x", nil); !refused || runs() != 0 {
			t.Fatalf("%s, skipped: %d runs, %v", machine, runs(), out)
		}
	}
	e.setMachine("broken", t.TempDir(), nil)
	e.write(filepath.Join(e.bin, "broken"), "echo '{\"type\":\"error\",\"code\":\"host_error\",\"message\":\"broken\"}'\n")
	e.machines["broken"]["start"] = e.machines[e.host.Alias]["start"]
	e.save()
	if refused, out := e.ask("broken", "ask", "s2", "x", nil); !refused || runs() != 0 {
		t.Fatalf("a host that answers with an error: %d runs, %v", runs(), out)
	}
}

func TestAutoStartsAHostOnlyWhenNoOtherCanTakeTheJob(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand(e.brings(), map[string]any{"tags": []string{"gpu"}, "platform": "linux"})
	e.addHost("plain", nil)
	e.down()
	if refused, receipt := e.ask("auto", "ask", "s1", "x", nil); refused || receipt["machine"] != "plain" || runs() != 0 {
		t.Fatalf("another host could: %d runs, %v", runs(), receipt)
	}
	// Starting it would not help.
	e.ask("auto", "", "", "x", map[string]any{"sync": map[string]any{"needs": []any{"gpu", "darwin"}}})
	if runs() != 0 {
		t.Fatal("started a host that lacks a need")
	}
	refused, receipt := e.ask("auto", "ask", "s1", "[write g.txt]", map[string]any{"sync": map[string]any{"needs": []any{"gpu"}}})
	if refused || receipt["machine"] != e.host.Alias || runs() != 1 {
		t.Fatalf("only this host could: %d runs, %v", runs(), receipt)
	}
	if result := e.final(e.job(receipt)); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}

	e.startCommand("exit 1", map[string]any{"tags": []string{"gpu"}})
	delete(globalStore.placing().starts, e.host.Alias)
	e.down()
	if refused, out := e.ask("auto", "", "", "x", map[string]any{"sync": map[string]any{"needs": []any{"gpu"}}}); !refused || !strings.Contains(out["__error_text"].(string), "Its start command failed (exit status 1)") {
		t.Fatalf("a failed start: %v", out)
	}
}

func TestAStartCommandIsAList(t *testing.T) {
	for raw, ok := range map[string]bool{`["a"]`: true, `["a","b c"]`: true, `[]`: false, `[""]`: false, `"a b"`: false, `null`: false, `[1]`: false, `["a","\u0000"]`: false} {
		command, err := parseStart(json.RawMessage(raw), "machines.json: \"x\"")
		if (err == nil) != ok || ok && len(command) == 0 || err != nil && !strings.Contains(err.Error(), `machines.json: "x": "start" `) {
			t.Errorf("%s: %q, %v", raw, command, err)
		}
	}
	e := newHoldEnv(t)
	e.down()
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"start": "wsl-up"})
	if refused, out := e.ask(e.host.Alias, "ask", "s1", "x", nil); !refused || !strings.Contains(out["__error_text"].(string), `"start" must be a list`) {
		t.Fatalf("a start that is no list: %v", out)
	}
}

func TestAHostWithTooLittleDiskSpaceTakesNoNewJob(t *testing.T) {
	now := time.Now()
	megabytes := func(n int) *int { return &n }
	for name, tc := range map[string]struct {
		disk hostDisk
		want string
	}{
		"enough":       {hostDisk{megabytes(10240), "/srv"}, ""},
		"too little":   {hostDisk{megabytes(10239), "/mnt/c"}, "too little disk space: 10239 MB free on the drive of /mnt/c, under the minimum of 10240 MB"},
		"none left":    {hostDisk{megabytes(0), "/srv"}, "too little disk space: 0 MB free on the drive of /srv, under the minimum of 10240 MB"},
		"old launcher": {hostDisk{}, ""},
	} {
		c := hostCandidate{Machine: "box", Limits: defaultHostLimits, History: loadHistory{{now, hostLoad{MemAvailableMB: 1 << 20, hostDisk: tc.disk}}}}
		if got, kind := c.leftOut(placementRequest{}, nil, agentGroups{}, now); got != tc.want || kind != leftOther {
			t.Errorf("%s: %q", name, got)
		}
	}

	e := newHoldEnv(t)
	e.addHost("plain", nil)
	low := map[string]any{"limits": map[string]any{"min_free_disk_mb": 1 << 40}}
	first, _ := e.launched("[write first.txt]", nil)
	e.final(first)
	e.setMachine(e.host.Alias, e.host.Home, low)
	sent := e.ops("sync_receive")
	refused, out := e.ask(e.host.Alias, "ask", "s1", "x", nil)
	if text, _ := out["__error_text"].(string); !refused || !strings.Contains(text, "too little disk space") || !strings.Contains(text, "min_free_disk_mb") || e.ops("sync_receive") != sent {
		t.Fatalf("a named host: %v", out)
	}
	// Work that has its checkout there goes on.
	if result := e.final(e.job(e.steer(first, "[write more.txt]"))); result["status"] != "done" {
		t.Fatalf("a continued job: %v", result)
	}
	_, receipt := e.ask("auto", "ask", "s1", "x", nil)
	if chosen, left := leftOutOf(t, receipt); chosen != "plain" || !strings.Contains(left[e.host.Alias], "too little disk space") {
		t.Fatalf("auto: %v", receipt)
	}

	// A held job finds out when its host answers, and does not wait for a disk.
	e.down()
	job, _ := e.launchHeld(e.host.Alias, nil)
	e.up()
	if result := e.final(job); result["status"] != "error" || !strings.Contains(result["report"].(string), "too little disk space") {
		t.Fatalf("held: %v", result)
	}
}
