package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type holdEnv struct{ *placeEnv }

func newHoldEnv(t *testing.T) holdEnv {
	t.Helper()
	e := holdEnv{newPlaceEnv(t)}
	oldDelay, oldMax := holdRetryDelay, holdRetryDelayMax
	t.Cleanup(func() { holdRetryDelay, holdRetryDelayMax = oldDelay, oldMax })
	holdRetryDelay, holdRetryDelayMax = 30*time.Millisecond, 100*time.Millisecond
	return e
}

// down cuts the env's own host off from every question a choice asks first.
func (e holdEnv) down() {
	for _, op := range []string{"hello", "host_load"} {
		e.cut(op, "ssh: connect to host sync-host port 22: Connection refused")
	}
}

func (e holdEnv) up() {
	e.uncut("hello")
	e.uncut("host_load")
}

// ask is a launch of a session with a user, or "skip" for one without.
func (e holdEnv) ask(machine, mode, session, prompt string, extra map[string]any) (bool, map[string]any) {
	e.t.Helper()
	args := e.args(prompt)
	args["machine"], args["host_down"], args["root_session_id"] = machine, mode, session
	for key, value := range extra {
		args[key] = value
	}
	res, out := callTool(e.t, handleRun, args)
	return res.IsError, out
}

func (e holdEnv) held(machine string, extra map[string]any) (*Job, map[string]any) {
	e.t.Helper()
	refused, receipt := e.ask(machine, "ask", "s1", "[write held.txt]", extra)
	if refused {
		e.t.Fatalf("run: %v", receipt["__error_text"])
	}
	job := e.job(receipt)
	if status, phase := syncState(job); status != "running" || phase != "waiting for host" {
		e.t.Fatalf("not held: %s %q, %v", status, phase, receipt)
	}
	return job, receipt
}

func (e holdEnv) hosts(action, machine, session string) (bool, map[string]any) {
	e.t.Helper()
	res, out := callTool(e.t, handleHosts, map[string]any{"action": action, "machine": machine, "caller_root_session_id": session})
	return res.IsError, out
}

func downOf(t *testing.T, receipt map[string]any) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	list, _ := receipt["host_down"].([]any)
	for _, item := range list {
		host := item.(map[string]any)
		out[host["machine"].(string)] = host
	}
	return out
}

func TestAJobForADownHostIsHeldAndStartsWhenItAnswers(t *testing.T) {
	e := newHoldEnv(t)
	e.limit(1)
	if err := os.WriteFile(filepath.Join(e.bin, "config"), []byte("hostname x\nproxyjump admin@jump-a:2222,jump-b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e.down()
	job, receipt := e.held(e.host.Alias, nil)
	host := downOf(t, receipt)[e.host.Alias]
	if !strings.Contains(host["reason"].(string), "Connection refused") || !slices.Equal(host["via"].([]any), []any{"jump-a", "jump-b"}) {
		t.Fatalf("host_down: %v", receipt["host_down"])
	}
	if view := syncOf(t, receipt); !slices.Equal(view["waiting_for"].([]any), []any{e.host.Alias}) {
		t.Fatalf("sync: %v", view)
	}
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "x"})
	if !res.IsError || !strings.Contains(out["__error_text"].(string), "waiting for its host") {
		t.Fatalf("steer: %v", out)
	}
	// It takes no place, and other work goes on meanwhile.
	_, table := callTool(t, handleMachines, nil)
	for _, item := range table["machines"].([]any) {
		if view := item.(map[string]any); view["id"] == e.host.Alias && view["placement"].(map[string]any)["agents"] != 0.0 {
			t.Fatalf("a held job takes a place: %v", view)
		}
	}
	e.addHost("other", nil)
	other, _ := e.started("[write other.txt]", nil)
	e.final(other)
	time.Sleep(3 * holdRetryDelayMax)
	if status, phase := syncState(job); status != "running" || phase != "waiting for host" || e.ops("sync_receive") != 0 {
		t.Fatalf("while down: %s %q", status, phase)
	}

	e.up()
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "held.txt") != "held.txt" || result["machine"] != e.host.Alias {
		t.Fatalf("result: %v", result)
	}
}

func TestAHeldJobEndsWhenItsHostIsSkippedCanceledOrOutOfTime(t *testing.T) {
	e := newHoldEnv(t)
	holdRetryDelay, holdRetryDelayMax = time.Hour, time.Hour
	e.down()

	skipped, _ := e.held(e.host.Alias, nil)
	// Another session's answer is not this one's.
	if refused, out := e.hosts("skip", e.host.Alias, "s2"); refused {
		t.Fatalf("skip: %v", out)
	}
	time.Sleep(200 * time.Millisecond)
	if status, _ := syncState(skipped); status != "running" {
		t.Fatalf("ended by another session: %s", status)
	}
	if refused, out := e.hosts("skip", e.host.Alias, "s1"); refused {
		t.Fatalf("skip: %v", out)
	}
	result := e.final(skipped)
	if result["status"] != "error" || !strings.Contains(result["report"].(string), e.host.Alias+" was skipped for this session") {
		t.Fatalf("skipped: %v", result)
	}

	e.hosts("retry", e.host.Alias, "s1")
	canceled, _ := e.held(e.host.Alias, nil)
	start := time.Now()
	callTool(t, handleCancel, map[string]any{"job_id": canceled.ID})
	if result := e.final(canceled); result["status"] != "canceled" {
		t.Fatalf("canceled: %v", result)
	}
	late, _ := e.held(e.host.Alias, map[string]any{"max_time": "1s"})
	if result := e.final(late); result["status"] != "error" || result["exit_code"] != 124.0 {
		t.Fatalf("deadline: %v", result)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("waited %s", elapsed)
	}
	// None of them sent anything, or keeps a snapshot; nobody asks the host to remove what it never got.
	e.awaitTasks()
	if refs := e.refs("refs/omp-supervisor"); refs != "" || e.ops("sync_remove") != 0 {
		t.Fatalf("left: %q, %d removals", refs, e.ops("sync_remove"))
	}
}

func TestRetryTriesAHeldJobsHostAtOnce(t *testing.T) {
	e := newHoldEnv(t)
	holdRetryDelay, holdRetryDelayMax = time.Hour, time.Hour
	e.down()
	job, _ := e.held(e.host.Alias, nil)
	// The first try has failed; the next one is an hour off.
	e.until("the first try", func() bool { return e.ops("hello") >= 2 })
	time.Sleep(200 * time.Millisecond)
	e.up()
	if refused, out := e.hosts("retry", e.host.Alias, "s1"); refused {
		t.Fatalf("retry: %v", out)
	}
	if result := e.final(job); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
}

func TestAHubRestartKeepsAHeldJob(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	job, _ := e.held(e.host.Alias, nil)
	reloaded := e.restart(job)
	if status, phase := syncState(reloaded); status != "running" || phase != "waiting for host" {
		t.Fatalf("after a restart: %s %q", status, phase)
	}
	e.up()
	result := e.final(reloaded)
	if result["status"] != "done" || e.branchFile(reloaded, "held.txt") != "held.txt" {
		t.Fatalf("result: %v", result)
	}
}

func TestACallerThatCannotAskGetsThePlainRefusal(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	refused, out := callTool(t, handleRun, map[string]any{"machine": e.host.Alias, "cwd": e.repo, "prompt": "x", "sync": map[string]any{}, "root_session_id": "s1"})
	if !refused.IsError || !strings.Contains(out["__error_text"].(string), "no answer from the host to hello") || strings.Contains(out["__error_text"].(string), "skipped") {
		t.Fatalf("an old plugin: %v", out)
	}
	// Without a session there is nothing to skip for.
	if refused, out := e.ask(e.host.Alias, "ask", "", "x", nil); !refused {
		t.Fatalf("held without a session: %v", out)
	}
	if refs := e.refs("refs/omp-supervisor"); refs != "" {
		t.Fatalf("left: %s", refs)
	}
}

func TestASessionWithoutAUserSkipsTheHostAndSaysSoOnce(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	refused, first := e.ask(e.host.Alias, "skip", "s1", "x", nil)
	if !refused || !strings.Contains(first["__error_text"].(string), "Connection refused") || !strings.Contains(first["__error_text"].(string), "is skipped for this session from now on") {
		t.Fatalf("first: %v", first)
	}
	asked := e.ops("hello")
	e.up()
	// The skip lasts, also once the host is back and after a restart of the hub.
	refused, again := e.ask(e.host.Alias, "skip", "s1", "x", nil)
	if !refused || !strings.Contains(again["__error_text"].(string), "since it did not answer earlier") || e.ops("hello") != asked {
		t.Fatalf("again: %v", again)
	}
	globalStore.skipped = nil
	globalStore.skipsOnce = sync.Once{}
	if refused, out := e.ask(e.host.Alias, "ask", "s1", "x", nil); !refused {
		t.Fatalf("after a reload: %v", out)
	}
	if refused, out := e.ask(e.host.Alias, "skip", "s2", "[write two.txt]", nil); refused {
		t.Fatalf("another session: %v", out)
	} else {
		e.final(e.job(out))
	}
}

func TestAutoWithAHostDownGoesElsewhereAndAsksAboutIt(t *testing.T) {
	e := newHoldEnv(t)
	e.addHost("jump", map[string]any{"policy": hidden()})
	e.addHost("broke", map[string]any{"via": "jump"})
	e.write(filepath.Join(e.bin, "broke"), "echo x >> "+shellQuote(filepath.Join(e.bin, "broke.log"))+"\necho 'ssh: connect to host jump port 22: refused' >&2\nexit 255\n")
	connections := func() int {
		data, _ := os.ReadFile(filepath.Join(e.bin, "broke.log"))
		return strings.Count(string(data), "x")
	}

	e.addHost("far", map[string]any{"via": "bastion"})
	e.write(filepath.Join(e.bin, "far"), "exit 255\n")
	refused, receipt := e.ask("auto", "ask", "s1", "[write a.txt]", nil)
	if refused {
		t.Fatalf("run: %v", receipt)
	}
	host := downOf(t, receipt)["broke"]
	if receipt["machine"] != e.host.Alias || host == nil || host["skipped"] != nil {
		t.Fatalf("receipt: %v", receipt)
	}
	if far := downOf(t, receipt)["far"]; far == nil || !slices.Equal(far["via"].([]any), []any{"bastion"}) {
		t.Fatalf("via: %v", receipt["host_down"])
	}
	// The host in between is one this caller may not know of, also when ssh names it.
	if said, _ := json.Marshal(receipt); host["via"] != nil || strings.Contains(string(said), "jump") {
		t.Fatalf("via: %s", said)
	}
	e.final(e.job(receipt))
	// A named launch's answer is held to the same.
	refused, held := e.ask("broke", "ask", "s9", "x", nil)
	if said, _ := json.Marshal(held); refused || downOf(t, held)["broke"] == nil || strings.Contains(string(said), "jump") {
		t.Fatalf("held: %s", said)
	}
	callTool(t, handleCancel, map[string]any{"job_id": e.job(held).ID})

	e.hosts("skip", "far", "s1")
	if refused, out := e.hosts("skip", "broke", "s1"); refused {
		t.Fatalf("skip: %v", out)
	}
	before := connections()
	_, next := e.ask("auto", "ask", "s1", "[write b.txt]", nil)
	if _, out := leftOutOf(t, next); out["broke"] != "skipped for this session" || connections() != before || next["host_down"] != nil {
		t.Fatalf("after the skip: %v, %d new connections", next, connections()-before)
	}
	e.final(e.job(next))

	// A caller without a user skips it at the first failure.
	_, unattended := e.ask("auto", "skip", "s3", "[write c.txt]", nil)
	if host := downOf(t, unattended)["broke"]; host == nil || host["skipped"] != true {
		t.Fatalf("unattended: %v", unattended)
	}
	e.final(e.job(unattended))
	_, after := e.ask("auto", "skip", "s3", "[write d.txt]", nil)
	if _, out := leftOutOf(t, after); out["broke"] != "skipped for this session" || after["host_down"] != nil {
		t.Fatalf("reported twice: %v", after)
	}
	e.final(e.job(after))
}

func TestAutoHoldsAJobOnlyADownHostCouldTake(t *testing.T) {
	e := newHoldEnv(t)
	e.configure(e.host.Alias, e.host.Home, map[string]any{"tags": []string{"gpu"}})
	e.addHost("plain", nil)
	needs := map[string]any{"sync": map[string]any{"needs": []any{"gpu"}}}
	e.down()

	job, receipt := e.held("auto", needs)
	if waiting := syncOf(t, receipt)["waiting_for"].([]any); !slices.Equal(waiting, []any{e.host.Alias}) || receipt["placement"] != nil {
		t.Fatalf("receipt: %v", receipt)
	}
	e.up()
	result := e.final(job)
	if result["status"] != "done" || result["machine"] != e.host.Alias || e.branchFile(job, "held.txt") != "held.txt" {
		t.Fatalf("result: %v", result)
	}
	if chosen, out := leftOutOf(t, result); chosen != e.host.Alias || len(out) != 0 {
		t.Fatalf("placement: %v", result["placement"])
	}

	// Nothing to wait for: its platform rules the host out, or another one only has no room.
	e.down()
	e.configure(e.host.Alias, e.host.Home, map[string]any{"platform": "win32"})
	if refused, out := e.ask("auto", "ask", "s4", "x", map[string]any{"sync": map[string]any{"needs": []any{"darwin"}}}); !refused {
		t.Fatalf("held for a host of another system: %v", out)
	}
	e.configure("plain", t.TempDir(), map[string]any{"limits": map[string]any{"min_free_mb": 1 << 30}})
	if refused, out := e.ask("auto", "ask", "s5", "x", nil); !refused || !strings.Contains(out["__error_text"].(string), "plain: full: ") {
		t.Fatalf("held while another host is only full: %v", out)
	}
}

func TestAHeldAutoJobFailsWhenNoHostThatAnswersCanTakeIt(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	job, _ := e.held("auto", map[string]any{"sync": map[string]any{"needs": []any{"no-such-tool"}}})
	e.up()
	result := e.final(job)
	if result["status"] != "error" || !strings.Contains(result["report"].(string), "lacks the needs: no-such-tool") {
		t.Fatalf("result: %v", result)
	}
}

func TestOnlyTheCallersHostsCanBeAnsweredFor(t *testing.T) {
	e := newHoldEnv(t)
	e.addHost("secret-host", map[string]any{"policy": hidden()})
	for _, args := range [][3]string{{"skip", "secret-host", "s1"}, {"skip", e.host.Alias, ""}, {"drop", e.host.Alias, "s1"}} {
		if refused, out := e.hosts(args[0], args[1], args[2]); !refused {
			t.Errorf("%v: %v", args, out)
		}
	}
	rule := &callerRule{Ops: []string{"spawn"}}
	if !rule.allowsOp("hosts", nil) || (&callerRule{Ops: []string{"status"}}).allowsOp("hosts", nil) {
		t.Error("answering for a host goes with launching")
	}
}
