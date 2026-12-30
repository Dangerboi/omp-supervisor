package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// reconnectFakeOmp is syncFakeOmp with a session it can be resumed on, a record of every process and
// of any other one alive on its session, and turns that files in its home steer.
const reconnectFakeOmp = `#!/usr/bin/env node
const fs = require("fs"), os = require("os"), path = require("path");
const argv = process.argv.slice(2);
const home = os.homedir(), flag = name => fs.existsSync(path.join(home, name));
if (argv.includes("--version")) {
  console.log(argv.includes("--parent-session-id") ? "--parent-session-id requires a value" : flag("old-omp") ? "omp/19.4.1" : "omp/19.9.0");
  process.exit(0);
}
if (argv[0] === "models") {
  console.log(JSON.stringify({ models: [{ selector: "anthropic/claude-haiku-5-5" }] }));
  process.exit(0);
}
if (argv[0] === "session" && argv[1] === "lease") {
  console.log(JSON.stringify({ held: flag("held") ? [argv.at(-1)] : [], unknown: [] }));
  process.exit(0);
}
if (!argv.includes("--mode=rpc")) process.exit(1);
const value = name => (argv.includes(name) ? argv[argv.indexOf(name) + 1] : "");
const sessions = path.join(home, ".omp", "agent", "sessions", "fake");
const saved = id => fs.existsSync(path.join(sessions, "2000_" + id + ".jsonl"));
// --session-id opens a saved session like -r does.
const chosen = value("--session-id"), asked = value("-r") || (chosen && saved(chosen) ? chosen : "");
if (asked && !saved(asked)) {
  process.stderr.write("Session not found\n");
  process.exit(1);
}
let session = asked || chosen || "fake-session-1";
if (asked && flag("fork") || flag("fork-first")) session = "fake-session-forked";
const log = (name, entry) => fs.appendFileSync(path.join(home, name), JSON.stringify(entry) + "\n");
const alive = pid => {
  try { process.kill(pid, 0); } catch { return false; }
  try { return !fs.readFileSync("/proc/" + pid + "/stat", "utf8").includes(") Z "); } catch { return true; }
};
let earlier = [];
try { earlier = fs.readFileSync(path.join(home, "omps.jsonl"), "utf8").trim().split("\n").map(JSON.parse); } catch {}
log("omps.jsonl", { pid: process.pid, session, asked, args: argv, token: process.env.RECONNECT_TOKEN || "",
  overlap: earlier.filter(other => other.session === session && alive(other.pid)).map(other => other.pid) });
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
const say = (text, stopReason = "stop", errorMessage) =>
  send({ type: "message_end", message: { role: "assistant", stopReason, errorMessage, content: [{ type: "text", text }] } });
const end = () => send({ type: "agent_end", messages: [] });
let streaming = false;
// What omp sends when its cost limit refuses a request; it keeps running.
const refuse = id => {
  streaming = false;
  send({ type: "prompt_result", id, agentInvoked: true, status: "error", sessionSettled: true,
    error: { message: "Cost limit reached: $5.00 spent of $5.00", retryable: false, code: "cost_cap" } });
};
const moved = () => send({ type: "notice", level: "warning", source: "session-persistence",
  message: "Session is open for writing in another omp process, so this session now saves elsewhere." });
function act(text, id) {
  log("prompts.jsonl", { cwd: process.cwd(), text });
  if (!flag("unsaved")) {
    fs.mkdirSync(sessions, { recursive: true });
    fs.writeFileSync(path.join(sessions, "2000_" + session + ".jsonl"), "");
  }
  if (asked && flag("broke")) return refuse(id);
  send({ type: "message_start", message: { role: "user", content: [{ type: "text", text }] } });
  send({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
  send({ type: "agent_start" });
  streaming = true;
  for (const match of text.matchAll(/\[write ([\w.-]+)\]/g)) fs.writeFileSync(match[1], match[1] + "\n");
  if (text.includes("[cost-away]")) {
    const timer = setInterval(() => {
      if (!flag("broke")) return;
      clearInterval(timer);
      end();
      refuse(id);
    }, 20);
    return;
  }
  if (text.includes("[notice]")) return moved();
  if (text.includes("[notice-away]")) {
    const timer = setInterval(() => {
      if (!flag("go")) return;
      clearInterval(timer);
      moved();
      streaming = false;
      say("finished elsewhere");
      end();
    }, 20);
    return;
  }
  if (text.includes("[drift]")) session = "fake-session-other";
  if (text.includes("[mark]")) say("said before the loss");
  if (flag("steps")) {
    send({ type: "tool_execution_start", toolCallId: "1", toolName: "bash" });
    send({ type: "tool_execution_end", toolCallId: "1", toolName: "bash" });
  }
  if (flag("hold-all") || text.includes("[hold]") && !flag("release")) return;
  if (text.includes("[quota-wait]")) {
    say("", "error", "429 usage limit");
    send({ type: "auto_retry_end", success: false, quotaResetAtMs: Date.now() + 3600000 });
    return;
  }
  if (text.includes("[later]")) {
    const timer = setInterval(() => {
      if (!flag("go")) return;
      clearInterval(timer);
      streaming = false;
      say("finished later");
      // The two frames reach the launcher apart, so a broken output shows before the turn ends.
      setTimeout(end, 500);
    }, 20);
    return;
  }
  streaming = false;
  say("finished");
  end();
}
process.on("SIGTERM", () => process.exit(143));
if (!flag("no-ready")) send({ type: "ready", supportsAgentPromptSourceAndAside: true });
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  const command = JSON.parse(line);
  if (command.type === "get_state" && flag("mute-state")) return;
  const response = { type: "response", id: command.id, command: command.type, success: true };
  if (command.type === "get_state") response.data = { sessionId: session, isStreaming: streaming, queuedMessageCount: 0 };
  send(response);
  if (["prompt", "steer", "follow_up"].includes(command.type)) act(command.message, command.id);
}).on("close", () => process.exit(0));
`

// reconnectSSH relays through a process of its own, so that the hub's end can go while the host's
// stays. SIGUSR2 ends the hub's end with 255; the freeze file says what the host then sees: "" its
// input closes, "hold" nothing at all, "break" its output breaks.
const reconnectSSH = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const dir = DIR;
const read = name => { try { return fs.readFileSync(path.join(dir, name), "utf8"); } catch { return ""; } };
if (process.argv[2] === "relay") {
  fs.appendFileSync(path.join(dir, "relays"), process.pid + "\n");
  const host = cp.spawn(path.join(dir, "ssh.real"), [], { stdio: ["pipe", "pipe", "inherit"] });
  let lost;
  host.stdin.on("error", () => {});
  process.stdout.on("error", () => {});
  process.stdin.on("data", chunk => host.stdin.write(chunk));
  process.stdin.on("end", () => {
    const file = "mode-" + process.pid;
    lost = fs.existsSync(path.join(dir, file)) ? read(file) : undefined;
    if (!lost) host.stdin.end();
    if (lost === "break") host.stdout.destroy();
  });
  host.stdout.on("data", chunk => { if (lost === undefined) process.stdout.write(chunk); });
  host.on("exit", code => process.exit(code ?? 1));
} else {
  let buffered = Buffer.alloc(0);
  process.stdin.on("data", function first(chunk) {
    buffered = Buffer.concat([buffered, chunk]);
    const at = buffered.indexOf(10);
    if (at < 0) return;
    process.stdin.off("data", first);
    process.stdin.pause();
    const op = JSON.parse(buffered.subarray(0, at)).op || "launch";
    fs.appendFileSync(path.join(dir, "ops"), op + "\n");
    fs.appendFileSync(path.join(dir, "times-" + op), Date.now() + "\n");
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
    const rule = read("cut-" + op);
    if (rule) {
      process.stderr.write(rule + "\n");
      process.exit(255);
    }
    const errors = fs.openSync(path.join(dir, "relay.log"), "a");
    const relay = cp.spawn(process.execPath, [__filename, "relay"], { detached: true, stdio: ["pipe", "pipe", errors] });
    process.on("SIGUSR2", () => {
      fs.writeFileSync(path.join(dir, "mode-" + relay.pid), read("freeze"));
      process.stderr.write("Timeout, server sync-host not responding.\n");
      process.exit(255);
    });
    if (op === "launch") fs.appendFileSync(path.join(dir, "fronts"), process.pid + "\n");
    relay.stdin.on("error", () => {});
    relay.stdin.write(buffered);
    process.stdin.pipe(relay.stdin);
    relay.stdout.pipe(process.stdout);
    relay.on("close", code => { process.exitCode = code ?? 1; process.stdin.destroy(); });
  });
}
`

type fakeOmpRun struct {
	PID     int      `json:"pid"`
	Session string   `json:"session"`
	Asked   string   `json:"asked"`
	Args    []string `json:"args"`
	Token   string   `json:"token"`
	Overlap []int    `json:"overlap"`
}

type reconnectEnv struct{ *syncEnv }

func newReconnectEnv(t *testing.T) reconnectEnv {
	t.Helper()
	oldDelay, oldMax, oldLimit := syncReconnectDelay, syncReconnectDelayMax, syncReconnectLimit
	// Registered first, so it runs after every task that reads these is gone.
	t.Cleanup(func() { syncReconnectDelay, syncReconnectDelayMax, syncReconnectLimit = oldDelay, oldMax, oldLimit })
	syncReconnectDelay, syncReconnectDelayMax = 20*time.Millisecond, 100*time.Millisecond
	t.Setenv("SUPERVISOR_SYNC_RECONNECT_MINUTES", "")
	return relayed(t, newSyncEnv(t), reconnectFakeOmp)
}

// lateAnswer makes a fake omp answer a prompt only once the flag file is gone, and then do nothing
// with it, so that its turn is still open. With the unstored flag omp is as when it is cut off between
// its answer and storing the prompt.
const lateAnswer = `const late = path.join(os.homedir(), "late-answer");
  if (command.type === "prompt" && !command.streamingBehavior && fs.existsSync(late)) {
    fs.writeFileSync(late + "-waiting", "");
    const wait = setInterval(() => {
      if (fs.existsSync(late)) return;
      clearInterval(wait);
      const unstored = fs.existsSync(path.join(os.homedir(), "unstored"));
      if (!unstored) fs.appendFileSync(path.join(os.homedir(), "prompts.jsonl"), JSON.stringify({ cwd: process.cwd(), text: command.message }) + "\n");
      const id = (argv.includes("-r") ? argv[argv.indexOf("-r") + 1] : argv.includes("--session-id") ? argv[argv.indexOf("--session-id") + 1] : "fake-session-1");
      const dir = path.join(os.homedir(), ".omp", "agent", "sessions", "fake");
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, "2000_" + id + ".jsonl"), "");
      send(response);
      send({ type: "agent_start" });
      if (!unstored) {
        const message = { role: "user", content: [{ type: "text", text: command.message }] };
        send({ type: "message_start", message });
        send({ type: "message_end", message });
      }
    }, 5);
    return;
  }
  send(response);
  if (["prompt", "steer", "follow_up"].includes(command.type)) act(command.message, command.id);`

// relayed puts the host behind a connection that can go while the host's end of it stays.
func relayed(t *testing.T, env *syncEnv, fake string) reconnectEnv {
	t.Helper()
	e := reconnectEnv{env}
	const answer = `send(response);
  if (["prompt", "steer", "follow_up"].includes(command.type)) act(command.message, command.id);`
	if !strings.Contains(fake, answer) {
		t.Fatal("the fake omp answers its prompts otherwise")
	}
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, strings.Replace(fake, answer, lateAnswer, 1))
	host := filepath.Join(e.host.Dir, "ssh.real")
	script, err := os.ReadFile(host)
	if err != nil {
		t.Fatal(err)
	}
	script = regexp.MustCompile(`'OMP_BIN=[^']*'`).ReplaceAllLiteral(script, []byte(shellQuote("OMP_BIN="+omp)))
	if err := os.WriteFile(host, script, 0700); err != nil {
		t.Fatal(err)
	}
	dir, _ := json.Marshal(e.host.Dir)
	writeFake(t, filepath.Join(e.host.Dir, "ssh"), strings.Replace(reconnectSSH, "DIR", string(dir), 1))
	t.Cleanup(func() {
		for _, op := range []string{"launch", "job_state", "job_stop"} {
			e.uncut(op)
		}
		e.drain()
		e.awaitTasks()
		// Only processes these fakes recorded: each leads a group of its own.
		pids := e.pids("relays")
		for _, run := range e.omps() {
			pids = append(pids, run.PID)
		}
		for _, pid := range pids {
			if isProcessAlive(pid) {
				killProcessGroup(pid)
			}
		}
	})
	return e
}

func (e reconnectEnv) pids(name string) []int {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, name))
	var out []int
	for _, field := range strings.Fields(string(data)) {
		if pid, err := strconv.Atoi(field); err == nil {
			out = append(out, pid)
		}
	}
	return out
}

func (e reconnectEnv) omps() []fakeOmpRun {
	data, _ := os.ReadFile(filepath.Join(e.host.Home, "omps.jsonl"))
	var out []fakeOmpRun
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var run fakeOmpRun
		if json.Unmarshal([]byte(line), &run) == nil {
			out = append(out, run)
		}
	}
	return out
}

func (e reconnectEnv) flag(name string) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Home, name), nil, 0600); err != nil {
		e.t.Fatal(err)
	}
}

// ready waits until the hub has seen the nth launch's session and its prompt acknowledged.
func (e reconnectEnv) ready(job *Job, n int) {
	e.t.Helper()
	e.until(fmt.Sprintf("launch %d to take its prompt", n), func() bool {
		job.mu.RLock()
		ready := job.SessionID != "" && job.rpc != nil && job.Sync.Unsent == ""
		job.mu.RUnlock()
		return ready && len(e.pids("fronts")) >= n && len(e.prompts()) >= n
	})
}

// lose ends the hub's end of the latest launch connection.
func (e reconnectEnv) lose(mode string) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte(mode), 0600); err != nil {
		e.t.Fatal(err)
	}
	fronts := e.pids("fronts")
	if err := exec.Command("kill", "-USR2", strconv.Itoa(fronts[len(fronts)-1])).Run(); err != nil {
		e.t.Fatal(err)
	}
}

func (e reconnectEnv) reconnecting(job *Job) {
	e.t.Helper()
	e.until("a failed attempt to reconnect", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.Sync.Phase == syncReconnecting && job.Sync.Attempts >= 2
	})
}

func (e reconnectEnv) opOrder() []string {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "ops"))
	return strings.Fields(string(data))
}

func (e reconnectEnv) stopsBefore(op string, nth int) {
	e.t.Helper()
	order := e.opOrder()
	stop, seen := slices.Index(order, "job_stop"), 0
	for i, got := range order {
		if got == op {
			if seen++; seen == nth {
				if stop < 0 || stop > i {
					e.t.Fatalf("no job_stop before %s %d: %v", op, nth, order)
				}
				return
			}
		}
	}
	e.t.Fatalf("no %s %d: %v", op, nth, order)
}

func (e reconnectEnv) noOverlap() {
	e.t.Helper()
	for _, run := range e.omps() {
		if len(run.Overlap) > 0 {
			e.t.Fatalf("omp %d started while %v were alive on session %s", run.PID, run.Overlap, run.Session)
		}
	}
}

func (e reconnectEnv) allGone() {
	e.t.Helper()
	e.until("every omp to end", func() bool {
		return !slices.ContainsFunc(e.omps(), func(run fakeOmpRun) bool { return isProcessAlive(run.PID) })
	})
}

func TestLostConnectionResumesTheSession(t *testing.T) {
	e := newReconnectEnv(t)
	// Long enough to read the job between the loss and the first attempt.
	syncReconnectDelay = time.Second
	e.configure(map[string]any{"env_file": e.hostFile("job.env", "RECONNECT_TOKEN=from-the-env-file\n")})
	args := e.args("[write kept.txt] [mark] [hold]")
	args["max_cost"] = "5"
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	e.ready(job, 1)
	job.mu.Lock()
	job.CompletionNotify = newCompletionNotification(true, "parent")
	job.mu.Unlock()
	followUp := &Schedule{ID: "sch_after_reconnect", TargetJobID: job.ID, Prompt: "after", Model: defaultModelSelector, Status: "pending", CreatedAt: time.Now()}
	globalSchedules.add(followUp)

	e.lose("")
	e.until("the loss", func() bool {
		_, phase := syncState(job)
		return phase == syncReconnecting
	})
	_, away := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	if got := syncOf(t, away)["last_error"]; got != "the connection to sync-host was lost: Timeout, server sync-host not responding." {
		t.Fatalf("last_error: %v", got)
	}
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	prompts := e.prompts()
	if !strings.Contains(prompts[1]["text"], syncResumePrompt) || strings.Contains(prompts[1]["text"], "[hold]") || prompts[1]["cwd"] != prompts[0]["cwd"] {
		t.Fatalf("resumed with %v", prompts[1])
	}
	first, resumed := e.omps()[0], e.omps()[1]
	id, _ := result["session_id"].(string)
	if len(id) != 36 || !slices.Contains(first.Args, "--session-id") || !slices.Contains(first.Args, id) {
		t.Fatalf("session %q, first omp: %v", id, first.Args)
	}
	if resumed.Asked != id || !slices.Contains(resumed.Args, "--max-cost=5") {
		t.Fatalf("resumed omp: %v", resumed.Args)
	}
	if resumed.Token != "from-the-env-file" {
		t.Fatalf("resumed omp has RECONNECT_TOKEN=%q from the env file", resumed.Token)
	}
	capture, err := openCapture(job.LogPath)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	reader, err := capture.ReaderFrom(0)
	if err != nil {
		t.Fatal(err)
	}
	log, err := io.ReadAll(reader)
	if err != nil || !strings.Contains(string(log), "said before the loss") {
		t.Fatalf("the log lost the first launch's frames (%v):\n%s", err, log)
	}
	e.noOverlap()
	e.until("the follow-up", func() bool { return globalSchedules.get(followUp.ID).Status == "started" })
	e.final(globalStore.get(globalSchedules.get(followUp.ID).ChildJobID))
	job.mu.RLock()
	notice, generation := job.CompletionNotify.Status, job.CompletionNotify.Generation
	job.mu.RUnlock()
	if notice == completionWaiting || generation != 1 || e.ops("launch") != 3 {
		t.Fatalf("notice=%s generation=%d, launches=%d", notice, generation, e.ops("launch"))
	}
}

func TestReconnectAttemptsBackOff(t *testing.T) {
	e := newReconnectEnv(t)
	syncReconnectDelay, syncReconnectDelayMax = 200*time.Millisecond, 10*time.Second
	job := e.run("[hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("")
	var at []int
	e.until("four attempts", func() bool {
		at = e.pids("times-job_state")
		return len(at) >= 4
	})
	for i := 1; i < 4; i++ {
		// A gap is the wait plus the time ssh took, so it is never shorter than the wait.
		if gap, wait := time.Duration(at[i]-at[i-1])*time.Millisecond, syncReconnectDelay<<i; gap < wait {
			t.Fatalf("attempt %d came %s after the one before it, not at least %s", i+1, gap, wait)
		}
	}
}

func TestAnEarlierTurnsFinishDoesNotEndAResumedJob(t *testing.T) {
	e := newReconnectEnv(t)
	// Long enough to change the host's record between the cut resume and the next attempt.
	syncReconnectDelay, syncReconnectDelayMax = 500*time.Millisecond, 500*time.Millisecond
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("launch", "connection reset")
	e.lose("")
	e.until("the resume to be cut", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return e.ops("launch") == 2 && job.Sync.Phase == syncReconnecting && job.Sync.Attempts == 0
	})
	e.cut("job_state", "connection refused")
	path := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	record["finished"], record["report"] = true, "an earlier turn"
	if data, err = json.Marshal(record); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	e.uncut("launch")
	e.uncut("job_state")

	result := e.final(job)
	prompts := e.prompts()
	if result["status"] != "done" || result["report"] != "finished" || len(prompts) != 2 || !strings.Contains(prompts[1]["text"], syncResumePrompt) {
		t.Fatalf("the resume prompt was not sent again: %d prompts, result: %v", len(prompts), result)
	}
}

func TestCostLimitReachedWhileDisconnectedEndsTheJobAsWhenConnected(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write partial.txt] [cost-away]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("break")
	e.reconnecting(job)
	e.flag("broke")
	record := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	e.until("the host to record the refusal", func() bool {
		data, _ := os.ReadFile(record)
		return strings.Contains(string(data), `"code":"cost_cap"`)
	})
	e.uncut("job_state")

	result := e.final(job)
	if result["status"] != "error" || result["exit_code"] != float64(3) || result["termination_reason"] != "cost_cap" || e.ops("launch") != 1 {
		t.Fatalf("launches=%d result: %v", e.ops("launch"), result)
	}
	if syncOf(t, result)["branch"] != "supervisor/"+job.ID || e.branchFile(job, "partial.txt") != "partial.txt" {
		t.Fatalf("partial work did not come back: %v", result)
	}
	e.allGone()
}

func TestCostLimitFirstShownAfterAResumeEndsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write partial.txt] [hold]")
	e.ready(job, 1)
	e.flag("broke")
	e.lose("")
	result := e.final(job)
	if result["status"] != "error" || result["exit_code"] != float64(3) || result["termination_reason"] != "cost_cap" || e.ops("launch") != 2 {
		t.Fatalf("launches=%d result: %v", e.ops("launch"), result)
	}
	if e.branchFile(job, "partial.txt") != "partial.txt" {
		t.Fatalf("partial work did not come back: %v", result)
	}
	e.allGone()
}

func TestForkNoticeStopsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [notice]")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || !strings.Contains(report, "another omp process") {
		t.Fatalf("result: %v", result)
	}
	if e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	e.allGone()
}

func TestForkWhileDisconnectedIsNotReportedAsDone(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [notice-away]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("break")
	e.reconnecting(job)
	e.flag("go")
	record := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	e.until("the host to record the finished turn", func() bool {
		data, _ := os.ReadFile(record)
		return strings.Contains(string(data), `"finished":true`)
	})
	e.uncut("job_state")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || e.ops("launch") != 1 {
		t.Fatalf("result: %v", result)
	}
}

func TestOtherSessionIDInALaterStateStopsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	// The state the hub reads after a message names another session.
	callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[drift] [hold]"})
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || result["session_id"] != e.omps()[0].Session {
		t.Fatalf("result: %v", result)
	}
}

func TestFirstStateMustNameThePickedSession(t *testing.T) {
	e := newReconnectEnv(t)
	e.flag("fork-first")
	job := e.run("[write never.txt]")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || len(e.prompts()) != 0 {
		t.Fatalf("%d prompts, result: %v", len(e.prompts()), result)
	}
}

func TestHeldSessionIsNotResumed(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("held")
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "holds the session") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || len(e.omps()) != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("ops: %v", e.opOrder())
	}
}

func TestConnectionLostBeforeTheFirstStateIsResumed(t *testing.T) {
	e := newReconnectEnv(t)
	e.cut("launch", "connection reset")
	e.cut("job_state", "connection refused")
	job := e.run("[write kept.txt]")
	e.reconnecting(job)
	e.uncut("launch")
	e.uncut("job_state")
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	runs, prompts := e.omps(), e.prompts()
	if len(runs) != 1 || !slices.Contains(runs[0].Args, "--session-id") || runs[0].Session != result["session_id"] || strings.Contains(prompts[0]["text"], syncResumePrompt) {
		t.Fatalf("omps: %v, prompts: %v", runs, prompts)
	}
}

func TestResumeOfAnUnsavedSessionRepeatsTheTask(t *testing.T) {
	e := newReconnectEnv(t)
	e.flag("unsaved")
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("release")
	e.lose("")
	result := e.final(job)
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	resumed, prompt := e.omps()[1], e.prompts()[1]["text"]
	if resumed.Asked != "" || !slices.Contains(resumed.Args, "--session-id") || resumed.Session != e.omps()[0].Session {
		t.Fatalf("resumed omp: %v", resumed.Args)
	}
	if !strings.Contains(prompt, syncResumePrompt) || !strings.Contains(prompt, "[write kept.txt] [hold]") {
		t.Fatalf("resumed with %q", prompt)
	}
}

func TestFrozenConnectionStopsTheOldOmpBeforeResuming(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	job.mu.Lock()
	job.CompletionNotify = newCompletionNotification(true, "parent")
	job.mu.Unlock()
	e.cut("job_state", "connection refused")
	e.lose("hold")
	e.reconnecting(job)

	_, result := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	view := syncOf(t, result)
	if last, _ := view["last_error"].(string); result["status"] != "running" || view["phase"] != "reconnecting" || view["attempts"].(float64) < 1 || !strings.Contains(last, "connection refused") {
		t.Fatalf("while away: %v", result)
	}
	job.mu.RLock()
	notice := job.CompletionNotify.Status
	job.mu.RUnlock()
	if notice != completionWaiting || !isProcessAlive(e.omps()[0].PID) {
		t.Fatalf("notice=%s, old omp alive=%v", notice, isProcessAlive(e.omps()[0].PID))
	}
	if res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "more"}); res.IsError || out["kept"] != true || !strings.Contains(out["note"].(string), "reconnecting") {
		t.Fatalf("steer while reconnecting: %v", out)
	}

	e.uncut("job_state")
	if result := e.final(job); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	e.stopsBefore("launch", 2)
	e.noOverlap()
	e.allGone()
	for _, stop := range e.requests("job_stop") {
		if stop["launch_id"] != nil {
			t.Errorf("the reconnect names a launch: %v", stop)
		}
	}
}

func TestWorkFinishedWhileAwayIsNotRunAgain(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [later]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("break")
	e.reconnecting(job)
	e.flag("go")
	record := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	e.until("the host to record the finished turn", func() bool {
		data, _ := os.ReadFile(record)
		var run struct{ Finished bool }
		return json.Unmarshal(data, &run) == nil && run.Finished
	})
	e.uncut("job_state")

	result := e.final(job)
	if result["status"] != "done" || result["report"] != "finished later" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || len(e.prompts()) != 1 {
		t.Fatalf("run again: %v", e.opOrder())
	}
	// The finished omp is still there; its work is taken only once it is gone.
	e.stopsBefore("sync_collect", 1)
	e.allGone()
}

func TestForkedSessionStopsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("fork")
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || result["session_id"] != e.omps()[0].Session {
		t.Fatalf("result: %v", result)
	}
	if len(e.prompts()) != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("the forked session got a prompt: %v", e.prompts())
	}
	e.allGone()
}

func TestResumesWithoutAFinishedStepAreBounded(t *testing.T) {
	for name, steps := range map[string]bool{"no step": false, "a step each time": true} {
		t.Run(name, func(t *testing.T) {
			e := newReconnectEnv(t)
			e.flag("hold-all")
			if steps {
				e.flag("steps")
			}
			job := e.run("work")
			for launch := 1; launch <= maxSyncResumes+1; launch++ {
				e.ready(job, launch)
				if steps && launch > 1 {
					e.until("the step", func() bool {
						job.mu.RLock()
						defer job.mu.RUnlock()
						return job.Sync.Resumes == 0
					})
				}
				e.lose("")
			}
			if steps {
				e.ready(job, maxSyncResumes+2)
				if status, phase := syncState(job); status != "running" || phase != syncWorking {
					t.Fatalf("status=%s phase=%s", status, phase)
				}
				return
			}
			result := e.final(job)
			if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "3 resumes in a row") || e.ops("launch") != maxSyncResumes+1 {
				t.Fatalf("launches=%d result: %v", e.ops("launch"), result)
			}
		})
	}
}

func TestConnectionLostBeforeAnySessionIsSeenEndsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	// An omp that picks its own id, lost before the hub heard it.
	e.flag("old-omp")
	e.flag("mute-state")
	job := e.run("[write kept.txt] [hold]")
	e.until("the prompt", func() bool { return len(e.prompts()) == 1 && len(e.pids("fronts")) == 1 })
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "no OMP session was ever seen") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("ops: %v", e.opOrder())
	}
}

func TestHubRestartWhileWorkingResumes(t *testing.T) {
	for name, forget := range map[string]bool{"session saved": false, "session only on the host": true} {
		t.Run(name, func(t *testing.T) {
			e := newReconnectEnv(t)
			job := e.run("[write kept.txt] [hold]")
			e.ready(job, 1)
			if forget {
				job.mu.Lock()
				job.SessionID = ""
				job.mu.Unlock()
				if err := globalStore.save(job); err != nil {
					t.Fatal(err)
				}
			}
			reloaded := e.restart(job)
			result := e.final(reloaded)
			if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("result: %v", result)
			}
			if runs := e.omps(); len(runs) != 2 || runs[1].Asked != runs[0].Session {
				t.Fatalf("omps: %v", runs)
			}
			e.noOverlap()
		})
	}
}

func TestCancelAndDeadlineWhileReconnectingStopTheHostsOmp(t *testing.T) {
	for _, c := range []struct {
		name, status string
		exit         int
		stop         func(e reconnectEnv, job *Job)
	}{
		{"cancel", "canceled", -1, func(e reconnectEnv, job *Job) {
			callTool(e.t, handleCancel, map[string]any{"job_id": job.ID})
		}},
		{"deadline", "error", deadlineExpired, func(e reconnectEnv, job *Job) {
			job.mu.Lock()
			job.Deadline = time.Now()
			job.mu.Unlock()
			globalStore.expireDeadline(job)
		}},
		// As after a sleep: the job is past its deadline and its timer has not fired.
		{"deadline nobody saw pass", "error", deadlineExpired, func(e reconnectEnv, job *Job) {
			job.mu.Lock()
			job.Deadline = time.Now()
			job.mu.Unlock()
			if err := os.Remove(filepath.Join(e.host.Dir, "cut-job_state")); err != nil {
				e.t.Error(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newReconnectEnv(t)
			job := e.run("[write kept.txt] [hold]")
			e.ready(job, 1)
			e.cut("job_state", "connection refused")
			e.lose("hold")
			e.reconnecting(job)
			c.stop(e, job)
			result := e.final(job)
			if result["status"] != c.status || result["exit_code"] != float64(c.exit) || e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("result: %v", result)
			}
			if e.ops("launch") != 1 {
				t.Fatalf("ops: %v", e.opOrder())
			}
			e.stopsBefore("sync_collect", 1)
			e.allGone()
		})
	}
}

func TestReconnectingGivesUp(t *testing.T) {
	e := newReconnectEnv(t)
	syncReconnectLimit = 300 * time.Millisecond
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "did not come back") || !strings.Contains(report, "connection refused") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("ops: %v", e.opOrder())
	}
}

func TestQuotaPauseWinsOverReconnecting(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [quota-wait]")
	e.ready(job, 1)
	e.until("the hub to see the quota error", func() bool {
		job.mu.RLock()
		child := job.rpc
		job.mu.RUnlock()
		reset, _ := child.quotaWait()
		return !reset.IsZero()
	})
	e.lose("hold")
	e.until("the quota pause", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.quotaPausedLocked() && job.monitorDone == nil
	})
	if _, phase := syncState(job); phase != syncWorking || e.ops("job_state") != 0 {
		t.Fatalf("phase=%s ops=%v", phase, e.opOrder())
	}
	globalStore.resumeAfterQuota(job)
	if result := e.final(job); result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	e.noOverlap()
}

// The extension arrives after the reconnect saw the deadline passed and before it ends the job.
func TestAnExtensionWhileAReconnectEndsTheJobKeepsItTried(t *testing.T) {
	step := landStep
	t.Cleanup(func() { landStep = step })
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("hold")
	e.reconnecting(job)
	var once sync.Once
	landStep = func(at string) {
		if at == "past deadline" {
			once.Do(func() {
				job.mu.Lock()
				job.Deadline = time.Now().Add(time.Hour)
				job.mu.Unlock()
			})
		}
	}
	job.mu.Lock()
	job.Deadline = time.Now()
	job.mu.Unlock()
	if err := os.Remove(filepath.Join(e.host.Dir, "cut-job_state")); err != nil {
		t.Fatal(err)
	}
	e.until("the job to be resumed", func() bool { return e.ops("launch") == 2 })
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
}
