package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// syncFakeOmp is the omp on the host. Words in brackets in a prompt say what that turn does.
const syncFakeOmp = `#!/usr/bin/env node
const fs = require("fs"), os = require("os"), path = require("path");
const argv = process.argv.slice(2);
if (argv.includes("--version")) {
  console.log(argv.includes("--parent-session-id") ? "--parent-session-id requires a value" : "omp/0.0.0");
  process.exit(0);
}
if (argv[0] === "models") {
  console.log(JSON.stringify({ models: [{ selector: "anthropic/claude-haiku-5-5" }] }));
  process.exit(0);
}
if (!argv.includes("--mode=rpc")) process.exit(1);
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
const say = (text, stopReason = "stop", errorMessage) =>
  send({ type: "message_end", message: { role: "assistant", stopReason, errorMessage, content: [{ type: "text", text }] } });
const end = () => send({ type: "agent_end", messages: [] });
let streaming = false;
// What omp sends when its cost limit refuses a request; it keeps running.
const refuse = id => send({ type: "prompt_result", id, agentInvoked: true, status: "error", sessionSettled: true,
  error: { message: "Cost limit reached: $5.00 spent of $5.00", retryable: false, code: "cost_cap" } });
function act(text, id) {
  fs.appendFileSync(path.join(os.homedir(), "prompts.jsonl"), JSON.stringify({ cwd: process.cwd(), text }) + "\n");
  send({ type: "message_start", message: { role: "user", content: [{ type: "text", text }] } });
  send({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
  send({ type: "agent_start" });
  streaming = true;
  for (const match of text.matchAll(/\[write ([\w.-]+)\]/g)) fs.writeFileSync(match[1], match[1] + "\n");
  if (text.includes("[reset]")) require("child_process").execSync("git reset -q --hard HEAD~1");
  if (text.includes("[side]")) require("child_process").execSync("git checkout -q -b side && git commit -q --allow-empty -m side-work && git checkout -q -");
  if (text.includes("[env]")) {
    // Not NAME=value, which the hub would mask by a rule of its own.
    const env = Object.entries(process.env).map(([key, value]) => key + " is " + value).join("\n");
    send({ type: "tool_execution_start", toolCallId: "1", toolName: "bash" });
    send({ type: "tool_execution_end", toolCallId: "1", toolName: "bash", result: { content: [{ type: "text", text: env }] } });
    process.stderr.write(env + "\n");
    streaming = false;
    say(env);
    return end();
  }
  if (text.includes("[hold]")) return;
  if (text.includes("[vanish]")) process.exit(0);
  if (text.includes("[cost]")) {
    streaming = false;
    end();
    return refuse(id);
  }
  if (text.includes("[exit7]")) process.exit(7);
  streaming = false;
  if (text.includes("[fail]")) say("broke", "error", "the model broke");
  else if (text.includes("[quota]")) {
    say("", "error", "429 usage limit");
    send({ type: "auto_retry_end", success: false, quotaResetAtMs: Date.now() + 3600000 });
  } else say("finished");
  end();
}
send({ type: "ready", supportsAgentPromptSourceAndAside: true });
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  const command = JSON.parse(line);
  const response = { type: "response", id: command.id, command: command.type, success: true };
  // A job without sync starts in the home folder and is another session than a synced one.
  const resumed = argv.indexOf("-r") < 0 ? "" : argv[argv.indexOf("-r") + 1];
  const session = resumed || (process.cwd() === os.homedir() ? "fake-session-plain" : "fake-session-1");
  if (command.type === "get_state") response.data = { sessionId: session, isStreaming: streaming, queuedMessageCount: 0 };
  send(response);
  if (["prompt", "steer", "follow_up"].includes(command.type)) act(command.message, command.id);
}).on("close", () => process.exit(0));
`

// syncCutSSH records each op and can drop or freeze the connection for one of them.
const syncCutSSH = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const dir = DIR;
let buffered = Buffer.alloc(0);
process.stdin.on("data", function first(chunk) {
  buffered = Buffer.concat([buffered, chunk]);
  const at = buffered.indexOf(10);
  if (at < 0) return;
  process.stdin.off("data", first);
  process.stdin.pause();
  const op = JSON.parse(buffered.subarray(0, at)).op || "launch";
  fs.appendFileSync(path.join(dir, "ops"), op + "\n");
  const line = buffered.subarray(0, at).toString();
  fs.appendFileSync(path.join(dir, "req-" + op), line + "\n");
  if (op === "launch") fs.writeFileSync(path.join(dir, "launch_id"), JSON.parse(line).launch_id || "");
  let said = "";
  try { said = fs.readFileSync(path.join(dir, "say-" + op), "utf8"); } catch {}
  if (said) {
    let id = "";
    try { id = fs.readFileSync(path.join(dir, "launch_id"), "utf8"); } catch {}
    process.stdout.write(said.replace("LAUNCH", id) + "\n");
    process.exitCode = !said.includes('"type":"error"') ? 0 : op === "launch" ? 75 : 1;
    return process.stdin.destroy();
  }
  let rule = "";
  try { rule = fs.readFileSync(path.join(dir, "cut-" + op), "utf8"); } catch {}
  if (rule === "hang") {
    fs.writeFileSync(path.join(dir, "hung-" + op), String(process.pid));
    return setInterval(() => {}, 1000);
  }
  // The host does the op and the hub never hears its answer.
  if (rule === "lose") {
    const child = cp.spawn(path.join(dir, "ssh.real"), [], { stdio: ["pipe", "ignore", "inherit"] });
    child.stdin.on("error", () => {});
    child.stdin.write(buffered);
    process.stdin.pipe(child.stdin);
    return child.on("exit", () => {
      fs.writeFileSync(path.join(dir, "hung-" + op), String(process.pid));
      setInterval(() => {}, 1000);
    });
  }
  // A rule that is a JSON line is the host's refusal.
  if (rule.startsWith("{")) {
    process.stdout.write(rule + "\n");
    process.exit(1);
  }
  if (rule) {
    process.stderr.write(rule + "\n");
    process.exit(255);
  }
  const child = cp.spawn(path.join(dir, "ssh.real"), [], { stdio: ["pipe", "inherit", "inherit"] });
  child.stdin.on("error", () => {});
  child.stdin.write(buffered);
  process.stdin.pipe(child.stdin);
  child.on("exit", code => process.exit(code ?? 1));
});
`

type syncEnv struct {
	t      *testing.T
	host   *syncTestHost
	repo   string
	stores []*JobStore
}

func newSyncEnv(t *testing.T) *syncEnv {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("SUPERVISOR_DATA_DIR", "")
	t.Setenv("SUPERVISOR_POLICY_FILE", "")
	t.Setenv("SUPERVISOR_MACHINE", "hub-test")
	repo := newTestRepo(t)
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, syncFakeOmp)
	host := newSyncTestHost(t, omp)
	repos := filepath.Join(host.Dir, "repos.json")
	// Work waits on its branch here, so a test of the way there sees the repository as it was.
	enabled, _ := json.Marshal(map[string]any{repo: map[string]any{"enabled": true, "secret_scan": false, "land": "branch"}})
	if err := os.WriteFile(repos, enabled, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_REPOS_FILE", repos)
	if err := os.Rename(filepath.Join(host.Dir, "ssh"), filepath.Join(host.Dir, "ssh.real")); err != nil {
		t.Fatal(err)
	}
	dir, _ := json.Marshal(host.Dir)
	writeFake(t, filepath.Join(host.Dir, "ssh"), strings.Replace(syncCutSSH, "DIR", string(dir), 1))

	base := t.TempDir()
	store, err := newJobStore(base)
	if err != nil {
		t.Fatal(err)
	}
	schedules, err := newScheduleStore(base)
	if err != nil {
		t.Fatal(err)
	}
	idempotency, err := newIdempotencyStore(base, supervisorIdempotencyLookup)
	if err != nil {
		t.Fatal(err)
	}
	oldStore, oldSchedules, oldIdempotency := globalStore, globalSchedules, globalIdempotency
	oldRetry, oldLimit, oldReconnect := syncRetryDelay, syncCollectLimit, syncReconnectDelay
	globalStore, globalSchedules, globalIdempotency = store, schedules, idempotency
	syncRetryDelay, syncReconnectDelay = 20*time.Millisecond, 20*time.Millisecond
	e := &syncEnv{t: t, host: host, repo: repo, stores: []*JobStore{store}}
	t.Cleanup(func() {
		e.drain()
		e.awaitTasks()
		globalStore, globalSchedules, globalIdempotency = oldStore, oldSchedules, oldIdempotency
		syncRetryDelay, syncCollectLimit, syncReconnectDelay = oldRetry, oldLimit, oldReconnect
	})
	return e
}

// hung returns the pid of the fake ssh that froze on op, or 0.
func (e *syncEnv) hung(op string) int {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "hung-"+op))
	pid, _ := strconv.Atoi(string(data))
	return pid
}

// awaitTasks fails the test by name when a background task outlives it, and ends the frozen
// connections that could be holding one.
func (e *syncEnv) awaitTasks() {
	done := make(chan struct{})
	go func() {
		syncTasks.Wait()
		close(done)
	}()
	select {
	case <-done:
		return
	case <-time.After(10 * time.Second):
		e.t.Errorf("%s: a synced job's background task is still running 10s after its jobs were canceled", e.t.Name())
	}
	for _, op := range []string{"sync_have", "sync_receive", "sync_collect"} {
		if pid := e.hung(op); pid > 0 && isProcessAlive(pid) {
			killProcessGroup(pid)
		}
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}

// drain stops every job so that nothing writes into the test's folders after it ends.
func (e *syncEnv) drain() {
	for _, op := range []string{"sync_have", "sync_receive", "sync_collect"} {
		e.uncut(op)
	}
	for _, store := range e.stores {
		store.mu.RLock()
		var jobs []*Job
		for _, job := range store.jobs {
			jobs = append(jobs, job)
		}
		store.mu.RUnlock()
		for _, job := range jobs {
			if job.Sync != nil {
				store.cancelSyncJob(job)
				store.cancelSyncJob(job)
			}
			job.mu.RLock()
			cancel, monitor := job.cancelFn, job.monitorDone
			job.mu.RUnlock()
			if monitor == nil {
				continue
			}
			select {
			case <-monitor:
			case <-time.After(10 * time.Second):
				cancel()
				e.t.Errorf("job %s monitor still running at test cleanup", job.ID)
			}
		}
	}
}

func (e *syncEnv) cut(op, rule string) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Dir, "cut-"+op), []byte(rule), 0600); err != nil {
		e.t.Fatal(err)
	}
}

func (e *syncEnv) uncut(op string) {
	_ = os.Remove(filepath.Join(e.host.Dir, "cut-"+op))
}

func (e *syncEnv) ops(op string) int {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "ops"))
	count := 0
	for _, line := range strings.Split(string(data), "\n") {
		if line == op {
			count++
		}
	}
	return count
}

func (e *syncEnv) prompts() []map[string]string {
	e.t.Helper()
	data, _ := os.ReadFile(filepath.Join(e.host.Home, "prompts.jsonl"))
	var out []map[string]string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var entry map[string]string
		if json.Unmarshal([]byte(line), &entry) == nil {
			out = append(out, entry)
		}
	}
	return out
}

func (e *syncEnv) until(what string, ready func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *syncEnv) args(prompt string) map[string]any {
	return map[string]any{"machine": e.host.Alias, "cwd": e.repo, "prompt": prompt, "sync": map[string]any{}}
}

func (e *syncEnv) run(prompt string) *Job {
	e.t.Helper()
	res, receipt := callTool(e.t, handleRun, e.args(prompt))
	if res.IsError {
		e.t.Fatalf("run: %v", receipt)
	}
	return e.job(receipt)
}

func (e *syncEnv) job(receipt map[string]any) *Job {
	e.t.Helper()
	id, _ := receipt["job_id"].(string)
	job := globalStore.get(id)
	if job == nil {
		e.t.Fatalf("no job for %v", receipt)
	}
	return job
}

func syncState(job *Job) (status, phase string) {
	job.mu.RLock()
	defer job.mu.RUnlock()
	return job.Status, job.phaseLocked()
}

// held waits until the agent of a [hold] job has done its writes and waits for a message.
func (e *syncEnv) held(job *Job, turns int) {
	e.t.Helper()
	e.until("the agent to take its turn", func() bool {
		job.mu.RLock()
		ready := job.SessionID != "" && job.rpc != nil
		job.mu.RUnlock()
		return ready && len(e.prompts()) >= turns
	})
}

func (e *syncEnv) final(job *Job) map[string]any {
	e.t.Helper()
	e.until("job "+job.ID+" to end", func() bool {
		status, _ := syncState(job)
		return status != "running"
	})
	_, result := callTool(e.t, handleResult, map[string]any{"job_id": job.ID})
	return result
}

func syncOf(t *testing.T, result map[string]any) map[string]any {
	t.Helper()
	view, ok := result["sync"].(map[string]any)
	if !ok {
		t.Fatalf("no sync in %v", result)
	}
	return view
}

func (e *syncEnv) refs(pattern string) string {
	e.t.Helper()
	return syncRepoGit(e.t, e.repo, "for-each-ref", "--format=%(refname)", pattern)
}

func (e *syncEnv) branchFile(job *Job, name string) string {
	e.t.Helper()
	return syncRepoGit(e.t, e.repo, "show", "supervisor/"+job.ID+":"+name)
}

func TestSyncedJobCollectsBeforeItIsReportedFinished(t *testing.T) {
	e := newSyncEnv(t)
	writeRepoFile(t, e.repo, "dirty.txt", "not committed\n")
	before := repoState(t, e.repo)

	var target atomic.Value
	var branchless atomic.Bool
	target.Store("")
	oldHook := persistJobHook
	t.Cleanup(func() { persistJobHook = oldHook })
	persistJobHook = func(j *Job) error {
		id := target.Load().(string)
		if id == "" {
			return nil
		}
		// The follow-up's record and the job's own final record come after the branch.
		j.mu.RLock()
		final := j.ID != id || j.Status != "running"
		j.mu.RUnlock()
		if final && e.refs("refs/heads/supervisor/"+id) == "" {
			branchless.Store(true)
		}
		return nil
	}

	res, receipt := callTool(t, handleRun, e.args("[write new.txt] [hold]"))
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	view := syncOf(t, receipt)
	if receipt["pid"] != float64(0) || view["phase"] != "preparing" || view["host"] != e.host.Alias || view["base"] == "" {
		t.Fatalf("receipt: %v", receipt)
	}
	job := e.job(receipt)
	e.held(job, 1)
	first := e.prompts()[0]
	if !strings.HasPrefix(first["cwd"], filepath.Join(e.host.Home, ".omp", "supervisor-host", "checkouts", job.ID)) {
		t.Fatalf("omp ran in %s", first["cwd"])
	}
	if !strings.HasPrefix(first["text"], syncPromptPrefix) || !strings.Contains(first["text"], "[write new.txt]") || job.Prompt != "[write new.txt] [hold]" {
		t.Fatalf("prompt sent %q, recorded %q", first["text"], job.Prompt)
	}
	job.mu.Lock()
	job.CompletionNotify = newCompletionNotification(true, "parent")
	job.mu.Unlock()
	followUp := &Schedule{ID: "sch_after_sync", TargetJobID: job.ID, Prompt: "after [write after.txt]", Model: defaultModelSelector, Status: "pending", CreatedAt: time.Now()}
	globalSchedules.add(followUp)
	target.Store(job.ID)

	e.cut("sync_collect", "connection reset")
	if res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "go on", "mode": "follow_up"}); res.IsError {
		t.Fatalf("steer: %v", out)
	}
	e.until("a second attempt to collect", func() bool { return e.ops("sync_collect") >= 2 })

	status, phase := syncState(job)
	job.mu.RLock()
	notice, endTime := job.CompletionNotify.Status, job.EndTime
	job.mu.RUnlock()
	if status != "running" || phase != "collecting" || notice != completionWaiting || endTime.IsZero() {
		t.Fatalf("while collecting: status=%s phase=%s notice=%s end=%v", status, phase, notice, endTime)
	}
	if got := globalSchedules.get(followUp.ID).Status; got != "pending" {
		t.Fatalf("follow-up fired before the work was back: %s", got)
	}
	if res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "more"}); !res.IsError || !strings.Contains(out["__error_text"].(string), "being collected") {
		t.Fatalf("steer while collecting: %v", out)
	}
	if res, out := callTool(t, handleExtend, map[string]any{"job_id": job.ID, "add": "1m"}); !res.IsError {
		t.Fatalf("extend while collecting: %v", out)
	}

	e.uncut("sync_collect")
	result := e.final(job)
	view = syncOf(t, result)
	if result["status"] != "done" || view["branch"] != "supervisor/"+job.ID || view["changed"] != true || view["phase"] != nil || view["error"] != nil {
		t.Fatalf("result: %v", result)
	}
	if e.branchFile(job, "new.txt") != "new.txt" || e.branchFile(job, "dirty.txt") != "not committed" {
		t.Fatal("the branch lacks the agent's or the caller's file")
	}
	if repoState(t, e.repo) != before {
		t.Fatal("the caller's index, status or branches changed beyond the result branch")
	}
	e.until("the follow-up", func() bool { return globalSchedules.get(followUp.ID).Status == "started" })
	e.final(globalStore.get(globalSchedules.get(followUp.ID).ChildJobID))
	job.mu.RLock()
	notice = job.CompletionNotify.Status
	job.mu.RUnlock()
	if notice == completionWaiting || branchless.Load() {
		t.Fatalf("notice=%s, something was published before the branch existed: %v", notice, branchless.Load())
	}
}

func TestSyncedJobBringsPartialWorkBackHoweverItEnds(t *testing.T) {
	for _, c := range []struct {
		name, prompt, status, report string
		reason                       string
		exit                         int
		stop                         func(e *syncEnv, job *Job)
	}{
		{name: "model error", prompt: "[fail]", status: "error", exit: 1, report: "the model broke"},
		{name: "cost limit", prompt: "[cost]", status: "error", exit: 3, reason: "cost_cap", report: "Cost limit reached"},
		{name: "omp exits with a code", prompt: "[exit7]", status: "error", exit: 7},
		{name: "connection closes without a finished turn", prompt: "[vanish]", status: "error", exit: -1, report: "closed before the agent finished"},
		{name: "deadline", prompt: "[hold]", status: "error", exit: deadlineExpired, report: "deadline exceeded", stop: func(e *syncEnv, job *Job) {
			job.mu.Lock()
			job.Deadline = time.Now()
			job.mu.Unlock()
			globalStore.expireDeadline(job)
		}},
		{name: "cancel", prompt: "[hold]", status: "canceled", exit: -1, stop: func(e *syncEnv, job *Job) {
			res, out := callTool(e.t, handleCancel, map[string]any{"job_id": job.ID})
			if res.IsError || out["canceled"] != true || out["status"] != "running" || out["phase"] != "collecting" {
				e.t.Fatalf("cancel: %v", out)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newSyncEnv(t)
			job := e.run("[write partial.txt] " + c.prompt)
			if c.stop != nil {
				e.held(job, 1)
				c.stop(e, job)
			}
			result := e.final(job)
			if result["status"] != c.status || result["exit_code"] != float64(c.exit) || c.reason != "" && result["termination_reason"] != c.reason || !strings.Contains(result["report"].(string), c.report) {
				t.Fatalf("result: %v", result)
			}
			if syncOf(t, result)["branch"] != "supervisor/"+job.ID || e.branchFile(job, "partial.txt") != "partial.txt" {
				t.Fatalf("partial work did not come back: %v", result)
			}
		})
	}
}

func TestSyncedJobThatChangedNothingHasNoBranch(t *testing.T) {
	e := newSyncEnv(t)
	job := e.run("look around")
	result := e.final(job)
	view := syncOf(t, result)
	if result["status"] != "done" || view["changed"] != false || view["branch"] != nil || view["error"] != nil {
		t.Fatalf("result: %v", result)
	}
	if got := e.refs("refs/heads/supervisor/"); got != "" {
		t.Fatalf("branches: %s", got)
	}
}

func TestCancelReplacesAnEndThatIsNotFinalYet(t *testing.T) {
	for name, prompt := range map[string]string{"done": "[write kept.txt]", "error": "[write kept.txt] [fail]"} {
		t.Run(name, func(t *testing.T) {
			e := newSyncEnv(t)
			e.cut("sync_collect", "connection reset")
			job := e.run(prompt)
			e.until("an attempt to collect", func() bool { return e.ops("sync_collect") >= 1 })
			_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
			if out["canceled"] != true || out["status"] != "running" || out["phase"] != "collecting" {
				t.Fatalf("cancel: %v", out)
			}
			e.uncut("sync_collect")
			result := e.final(job)
			if result["status"] != "canceled" || result["exit_code"] != float64(-1) {
				t.Fatalf("the cancel did not replace the pending end: %v", result)
			}
			if e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("the work did not come back: %v", result)
			}
		})
	}
}

func TestDeadlinePassingWhileCollectingChangesNothing(t *testing.T) {
	e := newSyncEnv(t)
	// A canceled turn leaves no report, so a deadline that got through would write its own.
	job := e.run("[write kept.txt] [hold]")
	e.held(job, 1)
	e.cut("sync_collect", "connection reset")
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.until("an attempt to collect", func() bool { return e.ops("sync_collect") >= 1 })
	job.mu.Lock()
	job.Deadline = time.Now()
	job.mu.Unlock()
	globalStore.expireDeadline(job)
	e.uncut("sync_collect")

	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "canceled" || strings.Contains(report, "deadline") {
		t.Fatalf("the deadline changed a job that had already ended: %v", result)
	}
	view := syncOf(t, result)
	if view["error"] != nil || view["branch"] != "supervisor/"+job.ID || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("the deadline cut the collection short: %v", result)
	}
}

func TestSyncedJobBringsBackACommitItsResultDoesNotReach(t *testing.T) {
	e := newSyncEnv(t)
	job := e.run("[side]")
	result := e.final(job)
	view := syncOf(t, result)
	if result["status"] != "done" || view["changed"] != false || view["branch"] != nil || view["error"] != nil {
		t.Fatalf("result: %v", result)
	}
	if got := e.refs("refs/heads/supervisor/"); got != "" {
		t.Fatalf("branches: %s", got)
	}
	ref := "refs/omp-supervisor/" + job.ID + "/extra/1"
	if got := e.refs("refs/omp-supervisor/" + job.ID + "/extra/"); got != ref {
		t.Fatalf("extra refs: %q", got)
	}
	if got := syncRepoGit(t, e.repo, "log", "-1", "--format=%s", ref); got != "side-work" {
		t.Fatalf("extra/1 is %q", got)
	}
	warnings, _ := json.Marshal(view["warnings"])
	if view["extras"] != float64(1) || !strings.Contains(string(warnings), "side-work") {
		t.Fatalf("extras %v and warnings %s do not tell of the commit", view["extras"], warnings)
	}
}

func TestSecondCancelGivesUpTheCollection(t *testing.T) {
	e := newSyncEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.held(job, 1)
	e.cut("sync_collect", "hang")
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.until("the collection to hang", func() bool { return e.hung("sync_collect") > 0 })
	ssh := e.hung("sync_collect")

	res, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	if res.IsError || out["canceled"] != true || out["status"] != "canceled" || out["phase"] != nil {
		t.Fatalf("second cancel: %v", out)
	}
	_, result := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	view := syncOf(t, result)
	if message, _ := view["error"].(string); !strings.Contains(message, "still on "+e.host.Alias) || view["branch"] != nil {
		t.Fatalf("result: %v", result)
	}
	for deadline := time.Now().Add(10 * time.Second); isProcessAlive(ssh); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the second cancel left the hung ssh process %d running", ssh)
		}
	}
}

func TestSyncedJobEndsWithAnErrorWhenItsWorkCannotBeCollected(t *testing.T) {
	e := newSyncEnv(t)
	syncCollectLimit = 500 * time.Millisecond
	e.cut("sync_collect", "connection refused")
	job := e.run("[write kept.txt]")
	result := e.final(job)
	view := syncOf(t, result)
	message, _ := view["error"].(string)
	if result["status"] != "done" || !strings.Contains(message, "still on "+e.host.Alias) || view["branch"] != nil {
		t.Fatalf("result: %v", result)
	}
	checkout, _ := view["checkout"].(string)
	if _, err := os.Stat(filepath.Join(checkout, "kept.txt")); err != nil {
		t.Fatalf("the checkout was not kept: %v", err)
	}
}

func TestSyncedJobThatCannotBePreparedRanNothing(t *testing.T) {
	for name, cancel := range map[string]bool{"transfer fails": false, "canceled during the transfer": true} {
		t.Run(name, func(t *testing.T) {
			e := newSyncEnv(t)
			if cancel {
				e.cut("sync_have", "hang")
			} else {
				e.cut("sync_have", "connection reset")
			}
			job := e.run("[write never.txt]")
			status := "error"
			if cancel {
				status = "canceled"
				if res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "x"}); res.IsError || out["kept"] != true || !strings.Contains(out["note"].(string), "preparing") {
					t.Fatalf("steer while preparing: %v", out)
				}
				_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
				if out["status"] != "canceled" || out["canceled"] != true {
					t.Fatalf("cancel: %v", out)
				}
			}
			result := e.final(job)
			if result["status"] != status {
				t.Fatalf("result: %v", result)
			}
			e.until("the snapshot to be removed", func() bool {
				job.mu.RLock()
				defer job.mu.RUnlock()
				return !job.Sync.Discard
			})
			if got := e.refs("refs/omp-supervisor/"); got != "" || e.ops("launch") != 0 || e.ops("sync_collect") != 0 {
				t.Fatalf("refs %q, launches %d, collections %d", got, e.ops("launch"), e.ops("sync_collect"))
			}
		})
	}
}

// restart loads a new store from the job's record as it is now, as a hub does after it was killed.
// The old job is cut off first so that only the new store acts on it.
func (e *syncEnv) restart(job *Job) *Job {
	e.t.Helper()
	old := globalStore
	next := e.t.TempDir()
	if err := os.MkdirAll(filepath.Join(next, "jobs"), 0755); err != nil {
		e.t.Fatal(err)
	}
	for _, name := range []string{"hub-id", filepath.Join("jobs", job.ID+".json")} {
		data, err := os.ReadFile(filepath.Join(filepath.Dir(old.dataDir), name))
		if err != nil {
			e.t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(next, name), data, 0600); err != nil {
			e.t.Fatal(err)
		}
	}
	// An apply's index is under the data folder, where the git of a killed hub may still write it.
	applies := filepath.Join(filepath.Dir(old.dataDir), "apply")
	if _, err := os.Stat(applies); err == nil {
		if err := os.Symlink(applies, filepath.Join(next, "apply")); err != nil {
			e.t.Fatal(err)
		}
	}
	job.mu.Lock()
	job.Status = "canceled"
	cancel, pid, monitor := job.Sync.cancel, job.PID, job.monitorDone
	job.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if monitor != nil {
		// A reaped worker leaves pid 0, which would signal the test's own group.
		if pid > 0 {
			killProcessGroup(pid)
		}
		<-monitor
	}
	store, err := newJobStore(next)
	if err != nil {
		e.t.Fatal(err)
	}
	e.stores = append(e.stores, store)
	globalStore = store
	store.resumeSyncJobs()
	return store.get(job.ID)
}

func TestHubRestartDuringASyncedJob(t *testing.T) {
	t.Run("preparing", func(t *testing.T) {
		e := newSyncEnv(t)
		e.cut("sync_have", "hang")
		job := e.run("[write never.txt]")
		e.until("the transfer to start", func() bool { return e.ops("sync_have") == 1 })
		reloaded := e.restart(job)
		result := e.final(reloaded)
		if result["status"] != "error" || !strings.Contains(result["report"].(string), "nothing ran") {
			t.Fatalf("result: %v", result)
		}
		e.until("the snapshot to be removed", func() bool { return e.refs("refs/omp-supervisor/") == "" })
	})
	t.Run("collecting", func(t *testing.T) {
		e := newSyncEnv(t)
		e.cut("sync_collect", "connection reset")
		job := e.run("[write kept.txt]")
		e.until("an attempt to collect", func() bool { return e.ops("sync_collect") >= 1 })
		reloaded := e.restart(job)
		e.uncut("sync_collect")
		result := e.final(reloaded)
		if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
			t.Fatalf("result: %v", result)
		}
	})
}

func TestContinuingASyncedJobReusesItsCheckout(t *testing.T) {
	e := newSyncEnv(t)
	first := e.run("[write first.txt]")
	e.final(first)
	tip := syncRepoGit(t, e.repo, "rev-parse", "supervisor/"+first.ID)

	res, out := callTool(t, handleSchedule, map[string]any{"job_id": first.ID, "prompt": "later"})
	if !res.IsError || !strings.Contains(out["__error_text"].(string), "synced job") {
		t.Fatalf("schedule after a synced job: %v", out)
	}
	res, out = callTool(t, handleRun, map[string]any{"machine": e.host.Alias, "prompt": "x", "session_id": "fake-session-1", "resume_job_id": first.ID, "sync": map[string]any{}})
	if !res.IsError || !strings.Contains(out["__error_text"].(string), "drop sync") {
		t.Fatalf("continuation with its own sync: %v", out)
	}

	res, out = callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write second.txt]"})
	if res.IsError || out["continued"] != true {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	result := e.final(next)
	prompts := e.prompts()
	if len(prompts) != 2 || prompts[0]["cwd"] != prompts[1]["cwd"] || e.ops("sync_receive") != 1 {
		t.Fatalf("not the same checkout: %v", prompts)
	}
	if got := syncRepoGit(t, e.repo, "rev-parse", "supervisor/"+first.ID); got != tip {
		t.Fatalf("the first result moved from %s to %s", tip, got)
	}
	if result["status"] != "done" || syncOf(t, result)["branch"] != "supervisor/"+next.ID {
		t.Fatalf("result: %v", result)
	}
	if e.branchFile(next, "first.txt") != "first.txt" || e.branchFile(next, "second.txt") != "second.txt" {
		t.Fatal("the continuation's result is not cumulative")
	}
}

func TestQuotaPauseKeepsTheSyncedCheckout(t *testing.T) {
	e := newSyncEnv(t)
	job := e.run("[write kept.txt] [quota]")
	e.until("the quota pause", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.quotaPausedLocked() && job.monitorDone == nil
	})
	if status, phase := syncState(job); status != "running" || phase != "working" || e.ops("sync_collect") != 0 {
		t.Fatalf("paused job: status=%s phase=%s collections=%d", status, phase, e.ops("sync_collect"))
	}
	globalStore.resumeAfterQuota(job)
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	prompts := e.prompts()
	if len(prompts) != 2 || prompts[0]["cwd"] != prompts[1]["cwd"] || e.ops("sync_receive") != 1 {
		t.Fatalf("not resumed in its checkout: %v", prompts)
	}
}

func TestSameKeyTakesOneSnapshot(t *testing.T) {
	e := newSyncEnv(t)
	args := e.args("[write new.txt]")
	args["idempotency_key"] = "once"
	_, first := callTool(t, handleRun, args)
	res, again := callTool(t, handleRun, args)
	if res.IsError || again["job_id"] != first["job_id"] || again["idempotent_replay"] != true {
		t.Fatalf("replay: %v then %v", first, again)
	}
	e.final(e.job(first))
	if got := strings.Fields(e.refs("refs/omp-supervisor/*/base")); len(got) != 1 {
		t.Fatalf("snapshots: %v", got)
	}
	args["sync"] = map[string]any{"from": "commit"}
	if res, out := callTool(t, handleRun, args); !res.IsError {
		t.Fatalf("the same key with another sync launched: %v", out)
	}
}

func TestSyncIsRefusedBeforeAnythingIsTouched(t *testing.T) {
	e := newSyncEnv(t)
	setup := backendFactories["fake"]
	backendFactories["fake"] = func(string, map[string]any) (agentBackend, error) { return &fakeBackend{status: "running"}, nil }
	t.Cleanup(func() {
		if setup == nil {
			delete(backendFactories, "fake")
		} else {
			backendFactories["fake"] = setup
		}
		backendCacheMu.Lock()
		backendCache = map[string]agentBackend{}
		backendCacheMu.Unlock()
	})
	config := os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE")
	machines, err := json.Marshal(map[string]remoteMachine{e.host.Alias: {SSHHost: e.host.Alias, Command: "omp-rpc-host", Home: e.host.Home}, "cloud": {Kind: "fake"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, machines, 0600); err != nil {
		t.Fatal(err)
	}

	for name, c := range map[string]struct {
		change map[string]any
		want   string
	}{
		"Supervisor host": {map[string]any{"machine": "hub-test"}, "SSH host"},
		"agent backend":   {map[string]any{"machine": "cloud"}, "SSH host"},
		"unknown key":     {map[string]any{"sync": map[string]any{"push": true}}, `no option "push"`},
		"unknown from":    {map[string]any{"sync": map[string]any{"from": "stash"}}, "sync.from"},
		"continue":        {map[string]any{"continue": true}, "drop continue"},
		"no cwd":          {map[string]any{"cwd": ""}, "needs cwd"},
		"missing cwd":     {map[string]any{"cwd": filepath.Join(e.repo, "absent")}, "does not exist"},
		"not a repo":      {map[string]any{"cwd": t.TempDir()}, "must be inside a git repository"},
	} {
		args := e.args("x")
		for key, value := range c.change {
			args[key] = value
		}
		res, out := callTool(t, handleRun, args)
		if message, _ := out["__error_text"].(string); !res.IsError || !strings.Contains(message, c.want) {
			t.Errorf("%s: %v", name, out)
		}
	}

	e.cut("hello", "Remote launch rejected: Invalid cwd")
	res, out := callTool(t, handleRun, e.args("x"))
	if message, _ := out["__error_text"].(string); !res.IsError || !strings.Contains(message, "target add") {
		t.Errorf("old launcher: %v", out)
	}
	e.uncut("hello")

	policy := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(policy, []byte(`{"anonymous":{"machines":["`+e.host.Alias+`"]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_POLICY_FILE", policy)
	res, out = callTool(t, handleRun, e.args("x"))
	if message, _ := out["__error_text"].(string); !res.IsError || !strings.Contains(message, "Supervisor host") {
		t.Errorf("caller without the hub's machine: %v", out)
	}

	if got := e.refs("refs/omp-supervisor/"); got != "" || len(globalStore.jobs) != 0 || e.ops("sync_receive") != 0 {
		t.Fatalf("a refused launch left refs %q or %d jobs", got, len(globalStore.jobs))
	}
}

func TestScheduleAndCronRefuseSync(t *testing.T) {
	newTestStores(t)
	res, out := callTool(t, handleSchedule, map[string]any{"job_id": "sub_x", "prompt": "x", "sync": map[string]any{}})
	if message, _ := out["__error_text"].(string); !res.IsError || !strings.Contains(message, "does not support sync") {
		t.Fatalf("schedule: %v", out)
	}
	err := applyCronArgs(&Cron{}, map[string]any{"prompt": "x", "schedule": "every 1h", "sync": map[string]any{}}, time.Now(), true)
	if err == nil || !strings.Contains(err.Error(), "sync") {
		t.Fatalf("cron: %v", err)
	}
}

func TestHubIDIsCreatedOnce(t *testing.T) {
	old := globalStore
	globalStore = nil
	t.Cleanup(func() { globalStore = old })
	base := t.TempDir()
	// A file that can be read half written is only caught when a reader lands in that window,
	// so the race runs in many fresh folders.
	for round := range 200 {
		dir := filepath.Join(base, strconv.Itoa(round))
		t.Setenv("SUPERVISOR_DATA_DIR", dir)
		start := make(chan struct{})
		ids := make(chan string, 16)
		for range cap(ids) {
			go func() {
				<-start
				id, err := hubID()
				if err != nil {
					id = err.Error()
				}
				ids <- id
			}()
		}
		close(start)
		first := <-ids
		differs := ""
		for range cap(ids) - 1 {
			if got := <-ids; got != first {
				differs = got
			}
		}
		if differs != "" {
			t.Fatalf("round %d: hub ids differ: %q and %q", round, first, differs)
		}
		info, err := os.Stat(filepath.Join(dir, "hub-id"))
		if err != nil || info.Mode().Perm() != 0600 || !hubIDPattern.MatchString(first) {
			t.Fatalf("id %q, file %v %v", first, info, err)
		}
	}
}

func TestCapabilitiesReportSyncOnRunOnly(t *testing.T) {
	newTestStores(t)
	res, out := callTool(t, handleCapabilities, nil)
	operations, _ := out["operations"].(map[string]any)
	run, _ := operations["run"].(map[string]any)
	schedule, _ := operations["schedule"].(map[string]any)
	if res.IsError || run["sync"] != true || schedule["sync"] != nil {
		t.Fatalf("capabilities: %v", out)
	}
}

// The host's own copy of the private entry reaches the launcher, which here finds no such folder: the job
// runs in a git checkout and both the kind and the reason are reported.
func TestSyncedJobNamesTheHostsOwnCopyToTheHost(t *testing.T) {
	bin := t.TempDir()
	fake := "#!/bin/sh\n[ \"$1\" = version ] && echo 'ovnfs v0.13.6' && exit 0\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "ovnfs"), []byte(fake), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	e := newSyncEnv(t)
	missing := filepath.Join(e.host.Home, "no-copy")
	e.configure(map[string]any{"host_copies": map[string]string{e.host.Alias: missing, "elsewhere": "/elsewhere"}})

	view := syncOf(t, e.final(e.run("hello")))
	warnings := fmt.Sprint(view["warnings"])
	if view["kind"] != "git" || !strings.Contains(warnings, "ovnfs was not used") || !strings.Contains(warnings, missing) {
		t.Fatalf("sync: %v", view)
	}
}
