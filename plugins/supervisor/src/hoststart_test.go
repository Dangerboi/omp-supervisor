package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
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
	result := e.final(second)
	if result["status"] != "done" || runs() != 1 || e.branchFile(second, "second.txt") != "second.txt" {
		t.Fatalf("%d runs, %v", runs(), result)
	}
	if warnings, _ := json.Marshal(syncOf(t, result)["warnings"]); !strings.Contains(string(warnings), "its start command was run") {
		t.Fatalf("warnings: %s", warnings)
	}

	e.startCommand("exit 4", nil)
	delete(globalStore.placing().starts, e.host.Alias)
	e.down()
	// Only the question is cut off: the host is back when omp is launched, as after a slow boot.
	third := e.final(e.job(e.steer(second, "[write third.txt]")))
	if warnings, _ := json.Marshal(syncOf(t, third)["warnings"]); third["status"] != "done" || !strings.Contains(string(warnings), "Its start command failed (exit status 4)") {
		t.Fatalf("after a failed start: %v", third)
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
	hostStartLimit = 2 * time.Second
	for name, tc := range map[string]struct{ script, want string }{
		"hangs":   {"sleep 300", "did not finish within 2s"},
		"no host": {"true", "still did not answer within 2s"},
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

func TestAutoGoesOnToTheNextHostThatIsOff(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand(e.brings(), map[string]any{"limits": map[string]any{"min_free_disk_mb": 1 << 40}})
	start := e.machines[e.host.Alias]["start"]
	for _, alias := range []string{"a-dead", "z-good"} {
		e.addHost(alias, nil)
	}
	up := filepath.Join(e.bin, "z-up")
	script, err := os.ReadFile(filepath.Join(e.bin, "z-good"))
	if err != nil {
		t.Fatal(err)
	}
	e.write(filepath.Join(e.bin, "z-good"), "[ -e "+shellQuote(up)+" ] || { echo 'z-good: refused' >&2; exit 255; }\n"+string(script))
	e.write(filepath.Join(e.bin, "a-dead"), "echo 'a-dead: refused' >&2\nexit 255\n")
	e.write(filepath.Join(e.bin, "fail"), "exit 7\n")
	e.write(filepath.Join(e.bin, "z-start"), ": > "+shellQuote(up)+"\n")
	e.machines["a-dead"]["start"] = []string{filepath.Join(e.bin, "fail")}
	e.machines["z-good"]["start"] = []string{filepath.Join(e.bin, "z-start")}
	e.machines[e.host.Alias]["start"] = start
	e.save()
	e.down()
	refused, receipt := e.ask("auto", "skip", "s1", "[write z.txt]", nil)
	if refused || receipt["machine"] != "z-good" || runs() != 1 {
		t.Fatalf("%d runs, %v", runs(), receipt)
	}
	if listed := receipt["placement"].(map[string]any)["left_out"].([]any); len(listed) != 2 {
		t.Fatalf("left out: %v", listed)
	}
	_, left := leftOutOf(t, receipt)
	if !strings.Contains(left["a-dead"], "Its start command failed (exit status 7)") || !strings.Contains(left[e.host.Alias], "too little disk space") {
		t.Fatalf("left out: %v", left)
	}
	result := e.final(e.job(receipt))
	if warnings, _ := json.Marshal(syncOf(t, result)["warnings"]); result["status"] != "done" || !strings.Contains(string(warnings), "z-good did not answer, so its start command was run") {
		t.Fatalf("result: %v", result)
	}
}

func TestAfterAStartAutoTakesNoHostItTurnedDownBefore(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	gate := filepath.Join(e.bin, "gate")
	runs := e.startCommand("while [ ! -e "+shellQuote(gate)+" ]; do sleep 0.02; done; exit 1", nil)
	e.addHost("plain", map[string]any{"limits": map[string]any{"agents": 1}})
	args := e.args("[hold]")
	args["machine"] = "plain"
	_, receipt := callTool(t, handleRun, args)
	busy := e.job(receipt)
	e.down()
	done := make(chan map[string]any, 1)
	go func() {
		// A caller that can wait, too, is refused: the full host may have room sooner than the other comes back.
		_, out := e.ask("auto", "ask", "s1", "x", nil)
		done <- out
	}()
	e.until("the start", func() bool { return runs() == 1 })
	callTool(t, handleCancel, map[string]any{"job_id": busy.ID})
	e.final(busy)
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	text, _ := (<-done)["__error_text"].(string)
	if !strings.Contains(text, "plain: full: agent limit reached (1 of 1 in use)") || !strings.Contains(text, "Its start command failed (exit status 1)") {
		t.Fatalf("auto: %q", text)
	}
}

func TestAutoNeitherAsksAboutNorSkipsAHostItWouldStart(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand(e.brings(), nil)
	e.addHost("plain", nil)
	e.down()
	for _, mode := range []string{"ask", "skip"} {
		if refused, receipt := e.ask("auto", mode, "s1", "x", nil); refused || receipt["machine"] != "plain" || receipt["host_down"] != nil || runs() != 0 {
			t.Fatalf("%s: %d runs, %v", mode, runs(), receipt)
		}
	}
	refused, receipt := e.ask(e.host.Alias, "skip", "s1", "[write n.txt]", nil)
	if refused || runs() != 1 {
		t.Fatalf("the same session names it: %d runs, %v", runs(), receipt)
	}
}

func TestAutoDoesNotSkipAHostThatIsStillBeingStarted(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	hostStartLimit = 4 * time.Second
	gate := filepath.Join(e.bin, "gate")
	e.startCommand("while [ ! -e "+shellQuote(gate)+" ]; do sleep 0.02; done; "+e.brings(), nil)
	e.addHost("a-dead", nil)
	e.write(filepath.Join(e.bin, "a-dead"), "echo 'a-dead: refused' >&2\nexit 255\n")
	e.write(filepath.Join(e.bin, "slow-fail"), "sleep 2\nexit 7\n")
	e.machines["a-dead"]["start"] = []string{filepath.Join(e.bin, "slow-fail")}
	e.save()
	e.down()
	refused, out := e.ask("auto", "skip", "s1", "x", nil)
	text, _ := out["__error_text"].(string)
	if !refused || !strings.Contains(text, "Its start command failed (exit status 7)") || !strings.Contains(text, startUnfinished) || strings.Contains(text, "from now on: a-dead, "+e.host.Alias) {
		t.Fatalf("auto: %v", out)
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if refused, out := e.ask(e.host.Alias, "skip", "s1", "x", nil); refused {
		t.Fatalf("the same session, once it is up: %v", out)
	}
}

func TestASkipDuringALaunchKeepsItsHostOff(t *testing.T) {
	e := newHoldEnv(t)
	runs := e.startCommand("exit 1", nil)
	if refused, out := e.hosts("skip", e.host.Alias, "s1"); refused {
		t.Fatal(out)
	}
	target := remoteMachine{Start: json.RawMessage(`["` + filepath.Join(e.bin, "start-host") + `"]`)}
	// Also for a caller that says nothing about hosts that are down.
	answers, why, err := globalStore.wakeHost(context.Background(), jobSpec{RootSessionID: "s1", Sync: &syncSpec{}}, e.host.Alias, &target, time.Now())
	globalStore.placing().wg.Wait()
	if answers || why != "" || err != nil || runs() != 0 {
		t.Fatalf("%v %q %v, %d runs", answers, why, err, runs())
	}
}

func TestAStartThatWorkedCountsForAQuestionAskedBefore(t *testing.T) {
	ended := time.Now()
	run := &hostStart{of: "box", done: make(chan struct{}), ended: ended}
	if !run.answersFor("changed", ended) {
		t.Fatal("a second run beside one that is under way")
	}
	close(run.done)
	if !run.answersFor("box", ended.Add(-time.Minute)) || run.answersFor("box", ended.Add(time.Second)) || run.answersFor("changed", ended.Add(-time.Minute)) {
		t.Fatal("a start that worked counts for the jobs that asked before it ended, and only for the same entry")
	}
}

func TestACanceledJobStartsNoHost(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	runs := e.startCommand("exit 1", nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	target := remoteMachine{SSHHost: e.host.Alias, Command: "x", Home: e.host.Home, Start: json.RawMessage(`["` + filepath.Join(e.bin, "start-host") + `"]`)}
	spec := jobSpec{Sync: &syncSpec{}}
	if answers, why, err := globalStore.wakeHost(ctx, spec, e.host.Alias, &target, time.Now()); answers || why != "" || err != nil {
		t.Fatalf("canceled: %v %q %v", answers, why, err)
	}
	spec.Sync.Slot = "slot"
	if answers, why, err := globalStore.wakeHost(context.Background(), spec, e.host.Alias, &target, time.Now()); answers || why != "" || err != nil {
		t.Fatalf("a moved subagent: %v %q %v", answers, why, err)
	}
	globalStore.placing().wg.Wait()
	if runs() != 0 {
		t.Fatalf("%d runs", runs())
	}
}

func TestACorrectedStartCommandRunsAtOnce(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	e.startCommand("exit 1", nil)
	e.down()
	if refused, out := e.ask(e.host.Alias, "", "", "x", nil); !refused {
		t.Fatalf("a failing start: %v", out)
	}
	fixed := filepath.Join(e.bin, "fixed")
	e.write(fixed, e.brings()+"\n")
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"start": []string{fixed}})
	if refused, out := e.ask(e.host.Alias, "", "", "x", nil); refused {
		t.Fatalf("after the correction: %v", out)
	}
}

func TestRetryDuringAStartThatFailsRunsItAgain(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	gate := filepath.Join(e.bin, "gate")
	// The first run waits for the gate and fails; a second one works.
	runs := e.startCommand("[ $(wc -l < "+shellQuote(filepath.Join(e.bin, "starts"))+") -gt 1 ] && { "+e.brings()+"; exit 0; }\nwhile [ ! -e "+shellQuote(gate)+" ]; do sleep 0.02; done; exit 1", nil)
	e.down()
	done := make(chan map[string]any, 1)
	args := e.args("[write r.txt]")
	args["machine"], args["host_down"], args["root_session_id"] = e.host.Alias, "ask", "s1"
	go func() {
		_, out := callTool(t, handleRun, args)
		done <- out
	}()
	e.until("the first run", func() bool { return runs() == 1 })
	e.hosts("retry", e.host.Alias, "s1")
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if result := e.final(e.job(<-done)); result["status"] != "done" || runs() != 2 {
		t.Fatalf("%d runs, %v", runs(), result)
	}
}

func TestWhatAStartCommandLeavesRunningGoesOn(t *testing.T) {
	e := newHoldEnv(t)
	fastHostStart(t)
	alive, gate := filepath.Join(e.bin, "alive"), filepath.Join(e.bin, "gate")
	e.startCommand("(while [ ! -e "+shellQuote(gate)+" ]; do sleep 0.02; done; echo still here; echo on stderr >&2; : > "+shellQuote(alive)+") &\n"+e.brings(), nil)
	e.down()
	if refused, out := e.ask(e.host.Alias, "", "", "x", nil); refused {
		t.Fatalf("run: %v", out)
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	e.until("the background process to print and go on", func() bool { _, err := os.Stat(alive); return err == nil })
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
		"enough":       {hostDisk{DiskFreeMB: megabytes(10240), Disk: "/srv"}, ""},
		"too little":   {hostDisk{DiskFreeMB: megabytes(10239), Disk: "/mnt/c"}, "too little disk space: 10239 MB free on the drive of /mnt/c, under the minimum of 10240 MB"},
		"none left":    {hostDisk{DiskFreeMB: megabytes(0), Disk: "/srv"}, "too little disk space: 0 MB free on the drive of /srv, under the minimum of 10240 MB"},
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

func TestADriveThatHangsIsNotAskedAboutAgainForAWhile(t *testing.T) {
	e := newHoldEnv(t)
	t.Cleanup(func() { hungDisks.until = map[string]map[string]time.Time{} })
	hello := func(target *remoteMachine) error {
		_, err := probeHost(context.Background(), "x", target)
		return err
	}
	load := func(target *remoteMachine) error {
		_, err := hostLoadOf(context.Background(), target)
		return err
	}
	for name, first := range map[string]func(*remoteMachine) error{"hello": hello, "host_load": load} {
		alias := "slow-" + name
		log := filepath.Join(e.bin, alias+".log")
		e.addHost(alias, nil)
		// The launcher stays, as one with a stuck question does.
		e.write(filepath.Join(e.bin, alias), `read -r line
echo "$line" >> `+shellQuote(log)+`
case $line in *skip_disks*) hangs= ;; *) hangs=',"disk_hangs":["/mnt/c"]' ;; esac
case $line in
*host_load*) echo '{"type":"host_load","mem_available_mb":9000,"mem_total_mb":9000,"cpu_percent":1'"$hangs"'}' ;;
*) echo '{"type":"hello","protocol":`+strconv.Itoa(hostProtocol)+`,"platform":"linux"'"$hangs"'}' ;;
esac
[ -z "$hangs" ] || exec sleep 2
`)
		target, err := resolveRemoteMachine(alias)
		if err != nil {
			t.Fatal(err)
		}
		asked := make(chan error, 1)
		go func() { asked <- first(target) }()
		e.until("the drive to be known while the first launcher still runs", func() bool {
			return len(hungDisks.of(diskHost(target), time.Now())) == 1 && len(asked) == 0
		})
		for _, ask := range []func(*remoteMachine) error{hello, load} {
			if err := ask(target); err != nil {
				t.Fatal(err)
			}
		}
		if err := <-asked; err != nil {
			t.Fatal(err)
		}
		data, _ := os.ReadFile(log)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) != 3 || strings.Contains(lines[0], "skip_disks") || !strings.Contains(lines[1], `"skip_disks":["/mnt/c"]`) || !strings.Contains(lines[2], `"skip_disks":["/mnt/c"]`) {
			t.Fatalf("%s: asked %q", name, lines)
		}
		other := *target
		other.SSHOptions = []string{"Port=2223"}
		if skip := hungDisks.of(diskHost(&other), time.Now()); len(skip) != 0 {
			t.Fatalf("another host behind the same address: %q", skip)
		}
		if left := hungDisks.of(diskHost(target), time.Now().Add(hungDiskRest+time.Minute)); len(left) != 0 {
			t.Fatalf("never asked about again: %q", left)
		}
	}
}
