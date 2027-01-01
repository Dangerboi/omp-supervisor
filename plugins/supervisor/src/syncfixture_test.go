package main

import (
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// syncFakeOmp is the omp on a host. Words in brackets in a prompt say what that turn does, and files
// in the host's home say how it behaves beside that:
//
//	new-omp                  a current omp: takes a session id, saves its sessions and refuses to resume
//	                         one it has not saved, records its processes and ends with 143 when told to
//	old-omp                  with new-omp, too old to take a session id
//	host-models              the models it has a login for, a JSON list
//	no-ready, mute-state     the frame it never sends, the command it never answers
//	late-answer, unstored    see the prompt handling below
//	steps, hold-all, release, stay, go, broke, unsaved, fork, fork-first, held
//
// What an agent or a gateway launch is given it records beside its own script.
const syncFakeOmp = `#!/usr/bin/env node
const fs = require("fs"), os = require("os"), path = require("path");
const argv = process.argv.slice(2);
const home = os.homedir(), flag = name => fs.existsSync(path.join(home, name));
const read = name => fs.readFileSync(path.join(home, name), "utf8");
const current = flag("new-omp");
if (argv.includes("--version")) {
  console.log(argv.includes("--parent-session-id") ? "--parent-session-id requires a value" : !current ? "omp/0.0.0" : flag("old-omp") ? "omp/19.4.1" : "omp/19.9.0");
  process.exit(0);
}
if (argv[0] === "models") {
  const listed = flag("host-models") ? JSON.parse(read("host-models")) : ["anthropic/claude-haiku-5-5"];
  process.stdout.write(JSON.stringify({ models: listed.map(selector => ({ selector })) }));
  process.exit(0);
}
if (current && argv[0] === "session" && argv[1] === "lease") {
  console.log(JSON.stringify({ held: flag("held") ? [argv.at(-1)] : [], unknown: [] }));
  process.exit(0);
}
if (!argv.includes("--mode=rpc")) process.exit(1);
const given = prefix => argv.find(arg => arg.startsWith(prefix))?.slice(prefix.length) ?? "";
const content = prefix => given(prefix) && fs.readFileSync(given(prefix), "utf8");
const record = (name, entry) => fs.appendFileSync(path.join(__dirname, name), JSON.stringify(entry) + "\n");
if (given("--tools=").split(",").includes("nosuch")) {
  process.stderr.write("Error: Unknown tool in --tools: nosuch.\n");
  process.exit(2);
}
const appended = content("--append-system-prompt=");
record("agent-omps.jsonl", { tools: given("--tools="), model: given("--model="), thinking: given("--thinking="),
  prompt: appended, config: content("--config="), file: given("--append-system-prompt=") });
// A gateway launch loads its extension with -e, as omp does.
const launch = { args: argv, token: process.env.OMP_SUPERVISOR_GATEWAY_TOKEN || "", providers: {}, config: null };
try { launch.config = JSON.parse(content("--config=")); } catch {}
const extensionAt = argv.indexOf("-e");
if (extensionAt < 0) record("launches.jsonl", launch);
else import(argv[extensionAt + 1]).then(async ({ default: extension }) => {
  const handlers = {};
  extension({ registerProvider: (name, config) => launch.providers[name] = { baseUrl: config.baseUrl, apiKey: config.apiKey, transport: config.transport },
    on: (event, handler) => handlers[event] = handler, setModel: async () => true });
  record("launches.jsonl", launch);
  await handlers.session_start({}, { model: undefined, modelRegistry: { getAll: () => [], find: () => undefined } });
});

const value = name => (argv.includes(name) ? argv[argv.indexOf(name) + 1] : "");
const sessions = path.join(home, ".omp", "agent", "sessions", "fake");
const saved = id => fs.existsSync(path.join(sessions, "2000_" + id + ".jsonl"));
const save = id => {
  fs.mkdirSync(sessions, { recursive: true });
  fs.writeFileSync(path.join(sessions, "2000_" + id + ".jsonl"), "");
};
// --session-id opens a saved session like -r does.
const chosen = value("--session-id"), asked = value("-r") || (chosen && saved(chosen) ? chosen : "");
if (current && asked && !saved(asked)) {
  process.stderr.write("Session not found\n");
  process.exit(1);
}
// A job without sync starts in the home folder and is another session than a synced one.
let session = asked || chosen || (!current && process.cwd() === home ? "fake-session-plain" : "fake-session-1");
if (asked && flag("fork") || flag("fork-first")) session = "fake-session-forked";
const log = (name, entry) => fs.appendFileSync(path.join(home, name), JSON.stringify(entry) + "\n");
const alive = pid => {
  try { process.kill(pid, 0); } catch { return false; }
  try { return !fs.readFileSync("/proc/" + pid + "/stat", "utf8").includes(") Z "); } catch { return true; }
};
if (current) {
  let earlier = [];
  try { earlier = read("omps.jsonl").trim().split("\n").map(JSON.parse); } catch {}
  log("omps.jsonl", { pid: process.pid, session, asked, args: argv, token: process.env.RECONNECT_TOKEN || "",
    overlap: earlier.filter(other => other.session === session && alive(other.pid)).map(other => other.pid) });
}
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
const say = (text, stopReason = "stop", errorMessage) =>
  send({ type: "message_end", message: { role: "assistant", stopReason, errorMessage, content: [{ type: "text", text }] } });
const end = () => send({ type: "agent_end", messages: [] });
const took = text => {
  const message = { role: "user", content: [{ type: "text", text }] };
  send({ type: "message_start", message });
  send({ type: "message_end", message });
};
let streaming = false;
// What omp sends when its cost limit refuses a request; it keeps running.
const refuse = id => {
  streaming = false;
  send({ type: "prompt_result", id, agentInvoked: true, status: "error", sessionSettled: true,
    error: { message: "Cost limit reached: $5.00 spent of $5.00", retryable: false, code: "cost_cap" } });
};
const moved = () => send({ type: "notice", level: "warning", source: "session-persistence",
  message: "Session is open for writing in another omp process, so this session now saves elsewhere." });
const quota = () => {
  say("", "error", "429 usage limit");
  send({ type: "auto_retry_end", success: false, quotaResetAtMs: Date.now() + 3600000 });
};
const once = (file, then) => {
  const timer = setInterval(() => {
    if (!flag(file)) return;
    clearInterval(timer);
    then();
  }, 20);
};
function act(text, id) {
  log("prompts.jsonl", { cwd: process.cwd(), text });
  if (current && !flag("unsaved")) save(session);
  if (asked && flag("broke")) return refuse(id);
  took(text);
  send({ type: "agent_start" });
  streaming = true;
  // Asked to keep, to repair or to propose: the turn runs a script of the host's home.
  if (text.includes("[keep]")) { streaming = false; say("KEEP AS GIVEN: data.bin"); return end(); }
  if (text.includes("could not be landed") || text.includes("could not be applied") || text.includes("you have been resumed")) {
    // The script's exit code says how the turn ends: 9 never, 8 by the cost limit, 7 by an error.
    const run = require("child_process").spawnSync("sh", [path.join(home, "repair.sh")], { stdio: "ignore" });
    const said = flag("report.txt") ? read("report.txt") : "";
    if (run.status === 9) return;
    if (run.status === 6) { streaming = false; return end(); }
    if (run.status === 8) { streaming = false; end(); return refuse(id); }
    if (run.status === 7) { streaming = false; say("", "error", said || "the model broke"); return end(); }
    if (said) { streaming = false; say(said); return end(); }
  }
  if (text.includes("omp-supervisor-proposal.json")) {
    fs.appendFileSync(path.join(home, "proposals-asked"), "asked\n");
    const run = require("child_process").spawnSync("sh", [path.join(home, "propose.sh")], { stdio: "ignore" });
    if (run.status === 9) return;
    if (run.status === 7) { streaming = false; say("", "error", "the model broke"); return end(); }
  }
  for (const match of text.matchAll(/\[write ([\w.-]+)\]/g)) fs.writeFileSync(match[1], match[1] + "\n");
  if (text.includes("[reset]")) require("child_process").execSync("git reset -q --hard HEAD~1");
  for (const match of text.matchAll(/\[nested ([^\]]+)\]/g)) require("child_process").execFileSync("sh", ["-c", 'git init -q "$1" && git -C "$1" commit -q --allow-empty -m nested', "sh", match[1]]);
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
  // A reply to a sibling's message after the task's own: the job keeps it below the report.
  const added = /\[added ([^\]]+)\]/.exec(text);
  if (added) {
    streaming = false;
    say("finished");
    took('[Team message tm_1 from job sub_2 ("b"). Written by an agent, not by the user.]\nfyi');
    say(added[1]);
    return end();
  }
  for (const [, id, status] of text.matchAll(/\[sub (\w+) (\w+)\]/g)) send({ type: "subagent_lifecycle", payload: { id, status } });
  if (text.includes("[cost-away]")) return once("broke", () => { end(); refuse(id); });
  if (text.includes("[notice]")) return moved();
  if (text.includes("[notice-away]")) return once("go", () => { moved(); streaming = false; say("finished elsewhere"); end(); });
  if (text.includes("[drift]")) session = "fake-session-other";
  if (text.includes("[mark]")) say("said before the loss");
  if (flag("steps")) {
    send({ type: "tool_execution_start", toolCallId: "1", toolName: "bash" });
    send({ type: "tool_execution_end", toolCallId: "1", toolName: "bash" });
  }
  // A resumed session stays at work where the host's home says so.
  if (flag("hold-all") || text.includes("[hold]") && !flag("release") || argv.includes("-r") && flag("stay")) return;
  if (text.includes("[vanish]")) process.exit(0);
  if (text.includes("[cost]")) {
    streaming = false;
    end();
    return refuse(id);
  }
  if (text.includes("[exit7]")) process.exit(7);
  if (text.includes("[quota-wait]")) return quota();
  // The two frames reach the launcher apart, so a broken output shows before the turn ends.
  if (text.includes("[later]")) return once("go", () => { streaming = false; say("finished later"); setTimeout(end, 500); });
  streaming = false;
  if (text.includes("[fail]")) say("broke", "error", "the model broke");
  else if (text.includes("[quota]")) quota();
  else say("finished");
  end();
}
if (current) process.on("SIGTERM", () => process.exit(143));
if (!flag("no-ready")) send({ type: "ready", supportsAgentPromptSourceAndAside: true });
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  const command = JSON.parse(line);
  if (command.type === "get_state" && flag("mute-state")) return;
  // With late-state the answer waits until the file is gone.
  if (command.type === "get_state" && flag("late-state")) {
    fs.writeFileSync(path.join(home, "late-state-waiting"), "");
    const wait = setInterval(() => {
      if (flag("late-state")) return;
      clearInterval(wait);
      send({ type: "response", id: command.id, command: "get_state", success: true, data: { sessionId: session, isStreaming: streaming, queuedMessageCount: 0 } });
    }, 5);
    return;
  }
  const response = { type: "response", id: command.id, command: command.type, success: true };
  // get_state of the real omp answers with its system prompt.
  if (command.type === "get_state") response.data = { sessionId: flag("nameless") ? undefined : session, isStreaming: streaming, queuedMessageCount: 0,
    systemPrompt: appended ? ["base", appended] : undefined };
  // A prompt is answered only once late-answer is gone and nothing is done with it, so that its turn is
  // still open. With unstored omp is as when it is cut off between its answer and storing the prompt.
  if (command.type === "prompt" && !command.streamingBehavior && flag("late-answer")) {
    fs.writeFileSync(path.join(home, "late-answer-waiting"), "");
    const wait = setInterval(() => {
      if (flag("late-answer")) return;
      clearInterval(wait);
      const unstored = flag("unstored");
      if (!unstored) log("prompts.jsonl", { cwd: process.cwd(), text: command.message });
      save(session);
      send(response);
      send({ type: "agent_start" });
      if (!unstored) took(command.message);
    }, 5);
    return;
  }
  send(response);
  if (["prompt", "steer", "follow_up"].includes(command.type)) act(command.message, command.id);
}).on("close", () => process.exit(0));
`

// syncFakeSSH stands in front of ssh.real, which runs the launcher, and records each op. Files beside
// it say what becomes of an op:
//
//	gate-<op>       held, before anything reaches the host, for as long as the file is there
//	say-<op>        answered with the file's line in the host's place
//	cut-<op>        "hang" freezes; "lose" lets the host do it and keeps the answer; a JSON line is
//	                the host's refusal; anything else is what ssh says as it fails
//	mute-forward    a connection with a forward never gets one ("linger" leaves stderr held open)
//	refuse-forward  the forward is refused
//	relay           the connection goes through a process of its own, so that the hub's end can go
//	                while the host's stays: SIGUSR2 ends the hub's end with 255, and freeze says what
//	                the host then sees: "" its input closes, "hold" nothing at all, "break" its
//	                output breaks
const syncFakeSSH = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const dir = __dirname, args = process.argv.slice(2);
const file = name => path.join(dir, name);
const read = name => { try { return fs.readFileSync(file(name), "utf8"); } catch { return ""; } };
const append = (name, line) => fs.appendFileSync(file(name), line + "\n");
const freeze = name => {
  fs.writeFileSync(file(name), String(process.pid));
  setInterval(() => {}, 1000);
};
const host = stdio => {
  const child = cp.spawn(file("ssh.real"), [], { stdio });
  child.stdin.on("error", () => {});
  return child;
};
if (args[0] === "relay") {
  append("relays", process.pid);
  const child = host(["pipe", "pipe", "inherit"]);
  let lost;
  process.stdout.on("error", () => {});
  process.stdin.on("data", chunk => child.stdin.write(chunk));
  process.stdin.on("end", () => {
    const mode = "mode-" + process.pid;
    lost = fs.existsSync(file(mode)) ? read(mode) : undefined;
    if (!lost) child.stdin.end();
    if (lost === "break") child.stdout.destroy();
  });
  child.stdout.on("data", chunk => { if (lost === undefined) process.stdout.write(chunk); });
  child.on("exit", code => process.exit(code ?? 1));
} else {
  append("args.jsonl", JSON.stringify(args));
  forward();
}
function forward() {
  const at = args.indexOf("-R");
  if (at >= 0 && fs.existsSync(file("mute-forward"))) {
    // A helper that keeps stderr open makes the start go on for a while after this ssh is killed.
    if (read("mute-forward") === "linger")
      cp.spawn(process.execPath, ["-e", "setTimeout(() => {}, 4000)"], { detached: true, stdio: ["ignore", "ignore", "inherit"] }).unref();
    return freeze("hung-forward");
  }
  if (at >= 0) {
    if (fs.existsSync(file("refuse-forward"))) {
      process.stderr.write("Error: remote port forwarding failed for listen port 0\r\n");
      process.exit(255);
    }
    const port = 40000 + read("args.jsonl").split("\n").length;
    // In two writes, as ssh may: the line is read whole.
    process.stderr.write("Allocated po");
    process.stderr.write("rt " + port + " for remote forward to " + args[at + 1].replace(/^127\.0\.0\.1:0:/, "") + "\r\n");
  }
  let buffered = Buffer.alloc(0);
  process.stdin.on("data", function first(chunk) {
    buffered = Buffer.concat([buffered, chunk]);
    const end = buffered.indexOf(10);
    if (end < 0) return;
    process.stdin.off("data", first);
    process.stdin.pause();
    const line = buffered.subarray(0, end).toString();
    const op = JSON.parse(line).op || "launch";
    append("requests", line);
    const pass = () => {
      if (fs.existsSync(file("gate-" + op))) return setTimeout(pass, 10);
      answer(op, line, buffered);
    };
    if (fs.existsSync(file("gate-" + op))) fs.writeFileSync(file("held-" + op), "");
    pass();
  });
}
function answer(op, line, buffered) {
  append("ops", op);
  append("times-" + op, Date.now());
  append("req-" + op, line);
  if (op === "launch") fs.writeFileSync(file("launch_id"), JSON.parse(line).launch_id || "");
  const said = read("say-" + op);
  if (said) {
    process.stdout.write(said.replace("LAUNCH", read("launch_id")) + "\n");
    process.exitCode = !said.includes('"type":"error"') ? 0 : op === "launch" ? 75 : 1;
    return process.stdin.destroy();
  }
  const rule = read("cut-" + op);
  if (rule === "hang") return freeze("hung-" + op);
  // The host does the op and the hub never hears its answer.
  if (rule === "lose") {
    const child = host(["pipe", "ignore", "inherit"]);
    child.stdin.write(buffered);
    process.stdin.pipe(child.stdin);
    return child.on("exit", () => freeze("hung-" + op));
  }
  // A rule that is a JSON line is the host's refusal.
  if (rule.startsWith("{")) {
    process.stdout.write(rule + "\n");
    process.exit(1);
  }
  if (rule) {
    append("refused", op);
    process.stderr.write(rule + "\n");
    process.exit(255);
  }
  if (!fs.existsSync(file("relay"))) {
    const child = host(["pipe", "inherit", "inherit"]);
    child.stdin.write(buffered);
    process.stdin.pipe(child.stdin);
    return child.on("exit", code => process.exit(code ?? 1));
  }
  const errors = fs.openSync(file("relay.log"), "a");
  const relay = cp.spawn(process.execPath, [__filename, "relay"], { detached: true, stdio: ["pipe", "pipe", errors] });
  process.on("SIGUSR2", () => {
    fs.writeFileSync(file("mode-" + relay.pid), read("freeze"));
    process.stderr.write("Timeout, server sync-host not responding.\n");
    process.exit(255);
  });
  if (op === "launch") append("fronts", process.pid);
  relay.stdin.on("error", () => {});
  relay.stdin.write(buffered);
  process.stdin.pipe(relay.stdin);
  relay.stdout.pipe(process.stdout);
  relay.on("close", code => { process.exitCode = code ?? 1; process.stdin.destroy(); });
}
`

// lockedLog is what the hub logged while a test ran.
type lockedLog struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// count is how many times said was logged.
func (l *lockedLog) count(said string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.buf.String(), said)
}

func captureLog(t *testing.T) *lockedLog {
	logged := &lockedLog{}
	before := log.Writer()
	log.SetOutput(logged)
	t.Cleanup(func() { log.SetOutput(before) })
	return logged
}

var hubGlobalsKept sync.Map

// keep returns what puts the value at p back.
func keep[T any](p *T) func() {
	old := *p
	return func() { *p = old }
}

// keepHubGlobals puts back, when the test is over, every global of the hub that a test replaces. Its
// cleanup has to be registered before the test starts anything that reads them, so that it runs after
// that has ended: every environment calls it first, and so does a test before it sets one of these.
func keepHubGlobals(t *testing.T) {
	t.Helper()
	if _, kept := hubGlobalsKept.LoadOrStore(t, true); kept {
		return
	}
	modelGatewayMu.Lock()
	gateway := []func(){keep(&globalModelGateway), keep(&gatewayLeavesOrphans)}
	if globalModelGateway != nil {
		gateway = append(gateway, keep(&globalModelGateway.locate))
	}
	modelGatewayMu.Unlock()
	restore := []func(){
		keep(&globalStore), keep(&globalSchedules), keep(&globalIdempotency), keep(&globalAgents), keep(&globalCrons),
		keep(&loadMachineModels), keep(&persistJobHook), keep(&syncStep),
		keep(&syncRetryDelay), keep(&syncReconnectDelay), keep(&syncReconnectDelayMax), keep(&syncReconnectLimit),
		keep(&syncCollectLimit), keep(&syncLaunchLimit), keep(&syncScanLimit), keep(&syncSetupLimit), keep(&syncGoneLimit),
		keep(&landHookLimit), keep(&landSignLimit), keep(&landMoveLimit), keep(&applyWatchWait), keep(&applyWatchFresh),
		keep(&holdRetryDelay), keep(&holdRetryDelayMax), keep(&placeLimit), keep(&placeAskLimit), keep(&placeSlotLife),
		keep(&placementProbeLimit), keep(&placementSampleEvery), keep(&placementSampleFor),
		keep(&teamOverlapEvery), keep(&teamSecond), keep(&teamAckTimeout), keep(&teamFolderLimit),
		keep(&rpcAckTimeout), keep(&hubStopLimit), keep(&hourlyDelay), keep(&hourlyInterval), keep(&attachedUnread), keep(&attachedLook),
	}
	forgetModels()
	t.Cleanup(func() {
		for _, put := range restore {
			put()
		}
		modelGatewayMu.Lock()
		for _, put := range gateway {
			put()
		}
		modelGatewayMu.Unlock()
		forgetModels()
		hubGlobalsKept.Delete(t)
	})
}

// forgetModels drops what was read of each machine's models.
func forgetModels() {
	machineModelsMu.Lock()
	defer machineModelsMu.Unlock()
	machineModelsCache = map[string]machineModelsEntry{}
}

type syncEnv struct {
	t      *testing.T
	host   *syncTestHost
	repo   string
	omp    string
	stores []*JobStore
}

func newSyncEnv(t *testing.T) *syncEnv {
	t.Helper()
	keepHubGlobals(t)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("SUPERVISOR_DATA_DIR", "")
	t.Setenv("SUPERVISOR_POLICY_FILE", "")
	t.Setenv("SUPERVISOR_MACHINE", "hub-test")
	e := &syncEnv{t: t, repo: newTestRepo(t), omp: filepath.Join(t.TempDir(), "omp")}
	writeFake(t, e.omp, syncFakeOmp)
	e.host = newSyncTestHost(t, e.omp)
	// Work waits on its branch here, so a test of the way there sees the repository as it was.
	e.configure(map[string]any{"land": "branch", "check": nil})
	if err := os.Rename(filepath.Join(e.host.Dir, "ssh"), filepath.Join(e.host.Dir, "ssh.real")); err != nil {
		t.Fatal(err)
	}
	writeFake(t, filepath.Join(e.host.Dir, "ssh"), syncFakeSSH)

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
	globalStore, globalSchedules, globalIdempotency = store, schedules, idempotency
	syncRetryDelay, syncReconnectDelay = 20*time.Millisecond, 20*time.Millisecond
	e.stores = []*JobStore{store}
	t.Cleanup(func() {
		e.drain()
		e.awaitTasks()
	})
	return e
}

type reconnectEnv struct{ *syncEnv }

func newReconnectEnv(t *testing.T) reconnectEnv {
	t.Helper()
	e := relayed(t, newSyncEnv(t))
	syncReconnectDelay, syncReconnectDelayMax = 20*time.Millisecond, 100*time.Millisecond
	t.Setenv("SUPERVISOR_SYNC_RECONNECT_MINUTES", "")
	return e
}

// relayed puts a current omp on env's host, behind a connection that can go while the host's end of it
// stays.
func relayed(t *testing.T, env *syncEnv) reconnectEnv {
	t.Helper()
	e := reconnectEnv{env}
	e.hostFile("new-omp", "")
	if err := os.WriteFile(filepath.Join(e.host.Dir, "relay"), nil, 0600); err != nil {
		t.Fatal(err)
	}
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

// onHost rewrites the command the fake ssh runs on the host.
func onHost(t *testing.T, env *syncEnv, pattern, replacement string) {
	t.Helper()
	path := filepath.Join(env.host.Dir, "ssh.real")
	script, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, regexp.MustCompile(pattern).ReplaceAllLiteral(script, []byte(replacement)), 0700); err != nil {
		t.Fatal(err)
	}
}

// hostScript is what the fake ssh runs on a host: the real launcher, which sees only the environment
// given here, under home.
func hostScript(t *testing.T, node, home, omp, path string) string {
	t.Helper()
	launcher, err := filepath.Abs(filepath.Join("client", "omp-rpc-host.mjs"))
	if err != nil {
		t.Fatal(err)
	}
	words := []string{"exec", "env", "-i"}
	for _, pair := range []string{
		"HOME=" + home, "OMP_BIN=" + omp, "PATH=" + path,
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "OMP_SUPERVISOR_LOAD_MS=100",
		"GIT_AUTHOR_NAME=host", "GIT_AUTHOR_EMAIL=host@example.invalid",
		"GIT_COMMITTER_NAME=host", "GIT_COMMITTER_EMAIL=host@example.invalid",
	} {
		words = append(words, shellQuote(pair))
	}
	words = append(words, shellQuote(node), shellQuote(launcher))
	return "cd " + shellQuote(home) + " || exit 1\n" + strings.Join(words, " ") + "\n"
}

// restart ends this hub and starts another on a copy of what it saved, as a hub does after it was
// killed: everything, or the records of only these jobs, which leaves any other job to the old hub.
// The jobs copied are cut off first so that only the new hub acts on them. It returns the first of only.
func (e *syncEnv) restart(only ...*Job) *Job {
	e.t.Helper()
	old := globalStore
	next := e.t.TempDir()
	cut, names := only, []string{"hub-id"}
	if only == nil {
		if err := os.CopyFS(filepath.Join(next, "jobs"), os.DirFS(old.dataDir)); err != nil {
			e.t.Fatal(err)
		}
		old.mu.RLock()
		cut = slices.Collect(maps.Values(old.jobs))
		old.mu.RUnlock()
	} else if err := os.MkdirAll(filepath.Join(next, "jobs"), 0755); err != nil {
		e.t.Fatal(err)
	}
	for _, job := range only {
		names = append(names, filepath.Join("jobs", job.ID+".json"))
	}
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(filepath.Dir(old.dataDir), name))
		if err != nil {
			e.t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(next, name), data, 0600); err != nil {
			e.t.Fatal(err)
		}
	}
	// An apply's index and a landing's worktree are under the data folder, where a killed hub leaves them.
	for _, folder := range []string{"apply", "landing"} {
		path := filepath.Join(filepath.Dir(old.dataDir), folder)
		if _, err := os.Stat(path); err != nil {
			continue
		}
		if err := os.Symlink(path, filepath.Join(next, folder)); err != nil {
			e.t.Fatal(err)
		}
	}
	for _, job := range cut {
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
		if only == nil {
			old.teamEnded(job)
		}
	}
	store, err := newJobStore(next)
	if err != nil {
		e.t.Fatal(err)
	}
	e.stores = append(e.stores, store)
	globalStore = store
	store.resumeSyncJobs()
	if only == nil {
		return nil
	}
	return store.get(only[0].ID)
}

// configure rewrites the test repo's private entry: turned on, unscanned and with no check unless keys
// say otherwise. A nil value leaves its key out, and no check key gets a job that works one out.
func (e *syncEnv) configure(keys map[string]any) {
	e.t.Helper()
	entry := map[string]any{"enabled": true, "secret_scan": false, "check": ""}
	maps.Copy(entry, keys)
	maps.DeleteFunc(entry, func(_ string, value any) bool { return value == nil })
	writePrivateRepos(e.t, map[string]any{e.repo: entry})
}

// quotaPaused waits for a job to sit out a quota with its process gone.
func (e *syncEnv) quotaPaused(job *Job) {
	e.t.Helper()
	e.until("the quota pause", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.quotaPausedLocked() && job.monitorDone == nil
	})
}

// expireSoon sets a job's time limit to end half a second from now.
func (e *syncEnv) expireSoon(job *Job) {
	e.t.Helper()
	job.mu.RLock()
	total := max(time.Since(job.StartTime)+500*time.Millisecond, time.Second)
	job.mu.RUnlock()
	res, out := callTool(e.t, handleExtend, map[string]any{"job_id": job.ID, "max_time": fmt.Sprintf("%dms", total.Milliseconds())})
	if res.IsError {
		e.t.Fatalf("extend: %v", out)
	}
}

// steer writes text to a job, which has to be taken. more is any argument beside them.
func (e *syncEnv) steer(job *Job, text string, more ...map[string]any) map[string]any {
	e.t.Helper()
	args := map[string]any{"job_id": job.ID, "text": text}
	for _, extra := range more {
		maps.Copy(args, extra)
	}
	res, out := callTool(e.t, handleSteer, args)
	if res.IsError {
		e.t.Fatalf("steer %q: %v", text, out)
	}
	return out
}

// onStep runs do whenever a sync reaches step.
func onStep(t *testing.T, step string, do func()) {
	t.Helper()
	keepHubGlobals(t)
	syncStep = func(at string) {
		if at == step {
			do()
		}
	}
}

// holdAt keeps the first sync to reach step there until release is called, at the latest when the test
// ends. Whatever comes after it, as a restarted hub's does, passes.
func holdAt(t *testing.T, step string) (reached <-chan struct{}, release func()) {
	t.Helper()
	at, gate := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(gate) })
	var held atomic.Bool
	onStep(t, step, func() {
		if held.CompareAndSwap(false, true) {
			close(at)
			<-gate
		}
	})
	t.Cleanup(release)
	return at, release
}

// binaryConflict holds a job that changes data.bin, and does what more says, while the branch changes
// data.bin too: a conflict that leaves no markers. Both sides start from data.bin and the files in also.
// Releasing the job makes it land onto theirs.
func (e *syncEnv) binaryConflict(more string, also ...string) (job *Job, theirs string) {
	e.t.Helper()
	writeRepoFile(e.t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(e.t, e.repo, "data.bin", "one\n")
	for _, name := range also {
		writeRepoFile(e.t, e.repo, name, "one\n")
	}
	commitAll(e.t, e.repo, "start")
	job = e.heldJob("[write data.bin]" + more)
	writeRepoFile(e.t, e.repo, "data.bin", "theirs\n")
	return job, commitAll(e.t, e.repo, "theirs")
}
