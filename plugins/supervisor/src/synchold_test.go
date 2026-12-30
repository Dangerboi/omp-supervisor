package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/server"
)

type holdEnv struct{ *placeEnv }

func newHoldEnv(t *testing.T) holdEnv {
	t.Helper()
	e := holdEnv{newPlaceEnv(t)}
	holdRetryDelay, holdRetryDelayMax = 30*time.Millisecond, 100*time.Millisecond
	return e
}

// refused is how often the host has refused op.
func (e holdEnv) refused(op string) int {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "refused"))
	return strings.Count(string(data), op+"\n")
}

// triedWhileDown returns once a try of a held job that began after the call is over: the host that
// is down has refused two more of them.
func (e holdEnv) triedWhileDown() {
	e.t.Helper()
	seen := e.refused("hello")
	e.until("two more tries", func() bool { return e.refused("hello") >= seen+2 })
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

func (e holdEnv) launchHeld(machine string, extra map[string]any) (*Job, map[string]any) {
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
	job, receipt := e.launchHeld(e.host.Alias, nil)
	host := downOf(t, receipt)[e.host.Alias]
	if !strings.Contains(host["reason"].(string), "Connection refused") || !slices.Equal(host["via"].([]any), []any{"jump-a", "jump-b"}) {
		t.Fatalf("host_down: %v", receipt["host_down"])
	}
	if view := syncOf(t, receipt); !slices.Equal(view["waiting_for"].([]any), []any{e.host.Alias}) {
		t.Fatalf("sync: %v", view)
	}
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "x"})
	if res.IsError || out["kept"] != true || !strings.Contains(out["note"].(string), "waiting for host") {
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
	other, _ := e.launched("[write other.txt]", nil)
	e.final(other)
	e.triedWhileDown()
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

	skipped, _ := e.launchHeld(e.host.Alias, nil)
	// The launch's own question and the first try.
	e.until("the first try", func() bool { return e.refused("hello") >= 2 })
	// Another session's answer is not this one's.
	if refused, out := e.hosts("skip", e.host.Alias, "s2"); refused {
		t.Fatalf("skip: %v", out)
	}
	// The answer wakes the job, and the try it makes then has read it.
	e.until("the job to be tried again", func() bool { return e.refused("hello") >= 3 })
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
	canceled, _ := e.launchHeld(e.host.Alias, nil)
	start := time.Now()
	callTool(t, handleCancel, map[string]any{"job_id": canceled.ID})
	if result := e.final(canceled); result["status"] != "canceled" {
		t.Fatalf("canceled: %v", result)
	}
	late, _ := e.launchHeld(e.host.Alias, map[string]any{"max_time": "1s"})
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
	job, _ := e.launchHeld(e.host.Alias, nil)
	// The first try has failed; the next one is an hour off.
	e.until("the first try", func() bool { return e.refused("hello") >= 2 })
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
	job, _ := e.launchHeld(e.host.Alias, nil)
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
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"tags": []string{"gpu"}})
	e.addHost("plain", nil)
	needs := map[string]any{"sync": map[string]any{"needs": []any{"gpu"}}}
	e.down()

	job, receipt := e.launchHeld("auto", needs)
	if waiting := syncOf(t, receipt)["waiting_for"].([]any); !slices.Equal(waiting, []any{e.host.Alias}) || receipt["placement"] != nil {
		t.Fatalf("receipt: %v", receipt)
	}
	e.up()
	result := e.final(job)
	if result["status"] != "done" || result["machine"] != e.host.Alias || e.branchFile(job, "held.txt") != "held.txt" {
		t.Fatalf("result: %v", result)
	}
	if chosen, out := leftOutOf(t, result); chosen != e.host.Alias || out["plain"] != "lacks the needs: gpu" {
		t.Fatalf("placement: %v", result["placement"])
	}

	// Nothing to wait for: its platform rules the host out, or another one only has no room.
	e.down()
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"platform": "win32"})
	if refused, out := e.ask("auto", "ask", "s4", "x", map[string]any{"sync": map[string]any{"needs": []any{"darwin"}}}); !refused {
		t.Fatalf("held for a host of another system: %v", out)
	}
	e.setMachine("plain", t.TempDir(), map[string]any{"limits": map[string]any{"min_free_mb": 1 << 30}})
	if refused, out := e.ask("auto", "ask", "s5", "x", nil); !refused || !strings.Contains(out["__error_text"].(string), "plain: full: ") {
		t.Fatalf("held while another host is only full: %v", out)
	}
}

func TestAHeldAutoJobFailsWhenNoHostThatAnswersCanTakeIt(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	job, _ := e.launchHeld("auto", map[string]any{"sync": map[string]any{"needs": []any{"no-such-tool"}}})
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

// savedRecord is the job as a restart finds it, with its id written as JOB.
func savedRecord(t *testing.T, job *Job) map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(globalStore.dataDir, job.ID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(bytes.ReplaceAll(data, []byte(job.ID), []byte("JOB")), &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func TestAHeldJobKeepsTheRecordOfANormalLaunch(t *testing.T) {
	e := newHoldEnv(t)
	e.private[e.repo] = map[string]any{"enabled": true, "secret_scan": false, "land": "branch",
		"setup": map[string]any{"linux": "true", "darwin": "true"}, "check": map[string]any{"default": "true"},
		"env_file": "env", "host_copies": map[string]any{e.host.Alias: "/nowhere"}}
	e.save()
	if err := os.WriteFile(filepath.Join(e.host.Home, "env"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	normal := e.run("[write a.txt]")
	e.final(normal)
	e.down()
	held, _ := e.launchHeld(e.host.Alias, nil)
	e.up()
	if result := e.final(held); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	e.awaitTasks()
	// Everything else the records hold has to be the same, fields added later included.
	want, got := savedRecord(t, normal), savedRecord(t, held)
	for _, record := range []map[string]any{want, got} {
		for _, key := range []string{"deadline", "end_time", "start_time", "prompt", "title", "root_session_id"} {
			delete(record, key)
		}
		for _, key := range []string{"held", "launch_id", "result"} {
			delete(record["sync"].(map[string]any), key)
		}
	}
	if !reflect.DeepEqual(want, got) {
		t.Errorf("after a wait: %v\nwithout: %v", got, want)
	}
}

func TestAHostThatAnswersWithAnErrorIsNotDown(t *testing.T) {
	refuse := func(op, message string) string {
		return `echo '{"type":"error","op":"` + op + `","code":"host_error","message":"` + message + `"}'; exit 1`
	}
	needs := []any{}
	for i := range 70 {
		needs = append(needs, fmt.Sprintf("tool%d", i))
	}
	for name, c := range map[string]struct {
		op, action string
		extra      map[string]any
		want       string
	}{
		"load unreadable":  {"host_load", refuse("host_load", "memory cannot be read"), nil, "memory cannot be read"},
		"omp is broken":    {"model_access", refuse("model_access", "omp failed"), map[string]any{"model": placeModel}, "omp failed"},
		"a slow model ask": {"model_access", "exec sleep 20", map[string]any{"model": placeModel}, ""},
		"too many tools":   {"", "", map[string]any{"sync": map[string]any{"needs": needs}}, "Invalid tools"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newHoldEnv(t)
			if c.op != "" {
				e.intercept(filepath.Join(e.host.Dir, "ssh.real"), c.op, c.action)
			}
			placementProbeLimit = 3 * time.Second
			for _, mode := range []string{"ask", "skip"} {
				refused, out := e.ask("auto", mode, "s1", "x", c.extra)
				if !refused {
					t.Fatalf("%s: a job was started or held: %v", mode, out)
				}
				text := out["__error_text"].(string)
				if !strings.Contains(text, c.want) || strings.Contains(text, "unreachable") || strings.Contains(text, "Skipped for this session") {
					t.Fatalf("%s: %s", mode, text)
				}
			}
			if globalStore.skips().has(sessionKey(callerIdentity{}, "s1"), e.host.Alias) {
				t.Fatal("skipped a host that is up")
			}
		})
	}
}

func TestAHeldJobTakesThePolicyOfTheHostItRunsOn(t *testing.T) {
	for name, c := range map[string]struct {
		cap  []string
		want []string
	}{"a narrower cap": {[]string{"read"}, []string{"read"}}, "no cap": {nil, nil}} {
		t.Run(name, func(t *testing.T) {
			e := newHoldEnv(t)
			e.addHost("aaa", map[string]any{"policy": map[string]any{"tools": []string{"read", "bash"}}})
			e.write(filepath.Join(e.bin, "aaa"), "exit 255\n")
			if c.cap != nil {
				e.setMachine(e.host.Alias, e.host.Home, map[string]any{"policy": map[string]any{"tools": c.cap}})
			}
			e.down()
			job, _ := e.launchHeld("auto", nil)
			e.up()
			result := e.final(job)
			if result["status"] != "done" || result["machine"] != e.host.Alias {
				t.Fatalf("result: %v", result)
			}
			var tools []string
			saved, _ := savedRecord(t, job)["tools"].([]any)
			for _, tool := range saved {
				tools = append(tools, tool.(string))
			}
			if !slices.Equal(tools, c.want) {
				t.Fatalf("tools %v, want %v", tools, c.want)
			}
		})
	}
}

// stillWaiting fails unless the job is still held after two more tries that each gave the hub's log
// a reason to wait.
func (e holdEnv) stillWaiting(job *Job, logged *lockedLog, what string) {
	e.t.Helper()
	line := "job " + job.ID + ": waiting for its host"
	seen := logged.count(line)
	e.until(what+": two more tries", func() bool {
		status, _ := syncState(job)
		return status != "running" || logged.count(line) >= seen+2
	})
	if status, phase := syncState(job); status != "running" || phase != "waiting for host" {
		e.t.Fatalf("%s: %s %q, %v", what, status, phase, e.final(job)["report"])
	}
}

func TestAHeldJobWaitsOutAConfigFileThatCannotBeRead(t *testing.T) {
	e := newHoldEnv(t)
	writePolicy(t, "{}")
	policy := os.Getenv("SUPERVISOR_POLICY_FILE")
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, machine := range []string{e.host.Alias, "auto"} {
		for _, file := range []string{policy, os.Getenv("SUPERVISOR_REPOS_FILE"), os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE")} {
			logged := captureLog(t)
			e.down()
			job, _ := e.launchHeld(machine, nil)
			good, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			write(file, `{"half`)
			// A try that had read the file before is over once two more have ended, on the host that is
			// down or on the file.
			line := "job " + job.ID + ": waiting for its host"
			failed, refused := logged.count(line), e.refused("hello")
			e.until("two more tries", func() bool { return logged.count(line) >= failed+2 || e.refused("hello") >= refused+2 })
			e.up()
			e.stillWaiting(job, logged, machine+": "+filepath.Base(file))
			write(file, string(good))
			if result := e.final(job); result["status"] != "done" {
				t.Fatalf("%s, %s: %v", machine, filepath.Base(file), result["report"])
			}
		}
	}
}

func TestAHeldJobIsNotSentOnceItMayNotRun(t *testing.T) {
	for name, c := range map[string]struct {
		change func(t *testing.T, e holdEnv, policy string)
		want   string
	}{
		"sync turned off": {func(t *testing.T, e holdEnv, _ string) {
			e.private[e.repo] = map[string]any{"enabled": false}
			e.save()
		}, "sync is not turned on"},
		"the hub's machine taken away": {func(t *testing.T, e holdEnv, policy string) {
			os.WriteFile(policy, []byte(`{"anonymous":{"machines":["sync-*"]}}`), 0600)
		}, "may not launch on machine hub-test"},
		"run taken away": {func(t *testing.T, e holdEnv, policy string) {
			os.WriteFile(policy, []byte(`{"anonymous":{"ops":["status"]}}`), 0600)
		}, "may not use run"},
	} {
		for _, machine := range []string{"sync-host", "auto"} {
			t.Run(name+" "+machine, func(t *testing.T) {
				e := newHoldEnv(t)
				writePolicy(t, "{}")
				policy := os.Getenv("SUPERVISOR_POLICY_FILE")
				e.down()
				job, _ := e.launchHeld(machine, nil)
				c.change(t, e, policy)
				// A try that had read the file before the change is over by then.
				seen := e.refused("hello")
				e.until("two more tries", func() bool {
					status, _ := syncState(job)
					return status != "running" || e.refused("hello") >= seen+2
				})
				e.up()
				e.until("the job to end", func() bool { status, _ := syncState(job); return status != "running" })
				job.mu.RLock()
				report := job.Report
				job.mu.RUnlock()
				if !strings.Contains(report, c.want) || e.ops("sync_receive") != 0 {
					t.Fatalf("report %q, %d files sent", report, e.ops("sync_receive"))
				}
			})
		}
	}
}

func TestAHeldJobWaitsAgainWhenItsHostIsLostBeforeOmpRan(t *testing.T) {
	for _, op := range []string{"sync_have", "sync_receive", "model_access", "exec"} {
		t.Run(op, func(t *testing.T) {
			e := newHoldEnv(t)
			e.private[e.repo] = map[string]any{"enabled": true, "secret_scan": false, "land": "branch", "setup": "true"}
			e.save()
			e.down()
			job, _ := e.launchHeld(e.host.Alias, map[string]any{"model": "anthropic/claude-haiku-5-5"})
			e.cut(op, "ssh: connect to host sync-host port 22: Connection refused")
			e.up()
			e.until("the host to be asked "+op, func() bool { return e.ops(op) >= 1 })
			e.until("the job to wait again", func() bool {
				status, phase := syncState(job)
				if status != "running" {
					t.Fatalf("ended: %v", e.final(job)["report"])
				}
				return phase == "waiting for host"
			})
			e.uncut(op)
			if result := e.final(job); result["status"] != "done" || e.branchFile(job, "held.txt") != "held.txt" {
				t.Fatalf("result: %v", result)
			}
		})
	}
}

func TestAHubRestartWhileAHeldJobStartsKeepsItHeld(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	job, _ := e.launchHeld(e.host.Alias, nil)
	e.cut("sync_receive", "hang")
	e.up()
	e.until("the transfer", func() bool { return e.ops("sync_receive") == 1 })
	e.uncut("sync_receive")
	reloaded := e.restart(job)
	if result := e.final(reloaded); result["status"] != "done" || e.branchFile(reloaded, "held.txt") != "held.txt" {
		t.Fatalf("result: %v", result)
	}
}

func TestASkipGivenWhileAHeldJobStartsStopsIt(t *testing.T) {
	e := newHoldEnv(t)
	e.intercept(filepath.Join(e.host.Dir, "ssh.real"), "model_access", "sleep 1")
	e.down()
	job, _ := e.launchHeld(e.host.Alias, map[string]any{"model": "anthropic/claude-haiku-5-5"})
	e.up()
	e.until("the model to be asked about", func() bool { return e.ops("model_access") >= 1 })
	e.hosts("skip", e.host.Alias, "s1")
	result := e.final(job)
	if result["status"] != "error" || e.ops("sync_receive") != 0 || !strings.Contains(result["report"].(string), "skipped") {
		t.Fatalf("%d transfers, %v", e.ops("sync_receive"), result)
	}
}

func TestASkipForAJobThatAlreadyRunsIsIgnored(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	job, _ := e.launchHeld(e.host.Alias, nil)
	e.up()
	e.final(job)
	// The question was still open when the host came back.
	res, out := callTool(t, handleHosts, map[string]any{"action": "skip", "machine": e.host.Alias, "caller_root_session_id": "s1", "job_id": job.ID})
	if res.IsError || out["action"] != "ignored" {
		t.Fatalf("skip: %v", out)
	}
	if refused, out := e.ask(e.host.Alias, "ask", "s1", "[write b.txt]", nil); refused {
		t.Fatalf("the host was skipped: %v", out)
	} else {
		e.final(e.job(out))
	}
}

func TestNoAnswerNamesAHiddenHost(t *testing.T) {
	e := newHoldEnv(t)
	// The hidden machine is a jump host under an alias, a user@host and the name ssh resolves it to.
	e.addHost("jumpbox", map[string]any{"policy": hidden()})
	e.setMachine("jumpbox", t.TempDir(), map[string]any{"policy": hidden(), "sshHost": "me@bastion"})
	if err := os.WriteFile(filepath.Join(e.bin, "config-me@bastion"), []byte("hostname gate.internal\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e.addHost("broke", nil)
	e.write(filepath.Join(e.bin, "broke"), "echo 'ssh: connect to host gate.internal port 22 via bastion (jumpbox): refused' >&2\nexit 255\n")
	if err := os.WriteFile(filepath.Join(e.bin, "config-broke"), []byte("proxyjump me@bastion:22\n"), 0600); err != nil {
		t.Fatal(err)
	}
	quiet := func(what string, tool server.ToolHandlerFunc, args map[string]any) map[string]any {
		t.Helper()
		_, out := callTool(t, tool, args)
		data, _ := json.Marshal(out)
		for _, name := range []string{"jumpbox", "bastion", "gate.internal"} {
			if strings.Contains(string(data), name) {
				t.Errorf("%s names %s: %s", what, name, data)
			}
		}
		return out
	}
	args := e.args("x")
	args["machine"], args["host_down"], args["root_session_id"] = "broke", "skip", "s0"
	quiet("a named launch that skips", handleRun, args)

	// A held job that starts elsewhere keeps what was said of the host that stayed away.
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"tags": []string{"gpu"}})
	e.setMachine("broke", t.TempDir(), map[string]any{"tags": []string{"gpu"}})
	e.down()
	args = e.args("[write c.txt]")
	args["machine"], args["host_down"], args["root_session_id"] = "auto", "ask", "s1"
	args["sync"] = map[string]any{"needs": []any{"gpu"}}
	receipt := quiet("the held receipt", handleRun, args)
	job := e.job(receipt)
	e.up()
	e.final(job)
	quiet("status", handleStatus, map[string]any{"job_id": job.ID})
	quiet("result", handleResult, map[string]any{"job_id": job.ID})
	quiet("jobs", handleJobs, map[string]any{})
}

func TestOnlyJobsThatAreAliveTakeAPlace(t *testing.T) {
	e := newHoldEnv(t)
	e.limit(1)
	// A plain job of an earlier hub whose ssh has since ended.
	globalStore.add(&Job{ID: "sub_gone", Machine: e.host.Alias, Status: "running", PID: 0})
	e.launched("[hold]", nil)
}

func TestAutoIsNoMachineName(t *testing.T) {
	e := newHoldEnv(t)
	e.addHost("auto", nil)
	e.setMachine("auto", t.TempDir(), map[string]any{"default": true})
	res, out := callTool(t, handleMachines, nil)
	if res.IsError {
		t.Fatalf("machines: %v", out)
	}
	rows := map[string]string{}
	for _, item := range out["machines"].([]any) {
		row := item.(map[string]any)
		said, _ := row["error"].(string)
		rows[row["id"].(string)] = said
	}
	if !strings.Contains(rows["auto"], "reserved") || rows[e.host.Alias] != "" || len(rows) < 2 {
		t.Fatalf("machines: %v", rows)
	}
	// An entry nobody may name cannot be the default either.
	if machine, err := defaultLaunchMachine(); err != nil || machine != "" {
		t.Fatalf("default machine %q, %v", machine, err)
	}
}

func TestPlacingSettingsOnABackendAreRefused(t *testing.T) {
	e := newHoldEnv(t)
	e.private["groups"] = map[string]any{"rack": map[string]any{"agents": 2}}
	e.machines["cloud"] = map[string]any{"kind": "devin", "group": "rack"}
	e.save()
	refused, out := e.ask("auto", "ask", "s1", "x", nil)
	if !refused || !strings.Contains(out["__error_text"].(string), `"cloud"`) {
		t.Fatalf("run: %v", out)
	}
}

func TestAHeldJobReadWhileItWaitedIsNotAppliedAfterItsSessionEnded(t *testing.T) {
	e := newHoldEnv(t)
	e.private[e.repo] = map[string]any{"enabled": true, "secret_scan": false}
	e.save()
	e.down()
	job, _ := e.launchHeld(e.host.Alias, map[string]any{"sync": map[string]any{"land": "apply"}, "parent_session_id": "s1"})
	for _, gone := range []bool{false, true} {
		callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "s1", "watcher_gone": gone})
	}
	e.up()
	e.syncEnv.waits(job, "session", "ended")
	if e.read("held.txt") != "missing" || e.branchFile(job, "held.txt") != "held.txt" {
		t.Fatalf("held.txt %q: the folder changed, or the work is not on its branch", e.read("held.txt"))
	}
}
