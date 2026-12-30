import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// A synced launch must never reach a hub that would ignore `sync` and run the job
// in the wrong folder, and its delivered result must say where the work is.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-sync-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  process.env.SUPERVISOR_BOOTSTRAP = "0";
  for (const key of envKeys.slice(3)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  connect({ token: "conn-token" });
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

// Without a url the session is on the hub's own machine.
const connect = settings => writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify(settings));

const synced = { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } };
const events = (status, extra = {}) => ({ job_id: "sub_s", status, stream_closed: true, has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [], ...extra });

async function harness(hub, { hook = false, context = {} } = {}) {
  const entries = [], session = { id: "sess-sync" };
  const calls = [], hooks = new Map(), tools = {}, jobs = [];
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "sync", registerCommand() {},
    registerTool: spec => { tools[spec.name] = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage() {}, appendEntry: (customType, data) => entries.push({ type: "custom", customType, data }),
  };
  globalThis.fetch = async (url, options = {}) => {
    if (!new URL(url).pathname.endsWith("/mcp")) return Response.json({ deliveries: [] });
    const body = JSON.parse(options.body);
    const name = body.params?.name;
    calls.push({ name, args: body.params?.arguments ?? {} });
    const out = hub(name);
    if (out === undefined) return Response.json({ jsonrpc: "2.0", id: body.id, result: { isError: true, content: [{ type: "text", text: `unknown tool ${name}` }] } });
    return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });
  };
  supervisorAgent(pi);
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => session.id, getEntries: () => entries },
    ui: { notify() {}, setWidget() {} },
    ...(hook ? { asyncJobs: { register: (_label, run) => jobs.push(run) } } : {}),
    ...context,
  };
  await hooks.get("session_start")?.({}, ctx);
  const run = params => tools.remote.execute("call", params, undefined, undefined, ctx);
  const cron = params => tools.cron.execute("call", params, undefined, undefined, ctx);
  return { calls, jobs, run, cron, entries, session, ctx, sent: name => calls.filter(call => call.name === name).map(call => call.args) };
}

const hub = name => name === "capabilities" ? synced
  : name === "events" ? events("running")
  : { job_id: "sub_s", status: "running", sync: { phase: "preparing" } };

test("a synced spawn sends sync with an absolute cwd that defaults to the session's", async () => {
  const h = await harness(hub);
  const first = await h.run({ op: "spawn", message: "task", sync: true });
  expect(first.isError).toBeUndefined();
  expect(first.content[0].text).toContain("status running, preparing");
  await h.run({ op: "spawn", message: "task", cwd: "sub/dir", sync: { from: "commit" } });
  await h.run({ op: "spawn", message: "task", cwd: "~/x", sync: true });
  expect(h.sent("run").map(args => [args.sync, args.cwd])).toEqual([
    [{}, resolve("/test")],
    [{ from: "commit" }, resolve("/test", "sub/dir")],
    [{}, join(home, "x")],
  ]);
});

test("an auto spawn's receipt names the chosen host and why the others were left out", async () => {
  const placement = { machine: "box", reason: "0 of 32 agents in use", left_out: [{ machine: "old", reason: "lacks the needs: gpu" }] };
  const h = await harness(name => name === "capabilities" ? synced
    : name === "events" ? events("running")
    : { job_id: "sub_s", status: "running", machine: "box", placement, sync: { phase: "preparing" } });
  const res = await h.run({ op: "spawn", message: "task", machine: "auto", sync: { needs: ["gpu"] } });
  expect(h.sent("run").map(args => [args.machine, args.sync])).toEqual([["auto", { needs: ["gpu"] }]]);
  expect(res.content[0].text).toContain("as sub_s on box");
  expect(res.content[0].text).toContain("The hub chose box: 0 of 32 agents in use. Left out: old (lacks the needs: gpu).");
  expect(res.details.machine).toBe("box");
});

test("a hub that does not confirm sync gets no launch", async () => {
  for (const capabilities of [undefined, { protocolVersion: 1, operations: { run: { allowed: true, ready: true } } }]) {
    const h = await harness(name => name === "capabilities" ? capabilities : { job_id: "sub_s", status: "running" });
    const res = await h.run({ op: "spawn", message: "task", sync: true });
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain("newer than 0.13.0");
    expect(h.sent("run")).toEqual([]);
  }
});

test("a client of a hub on another machine cannot sync", async () => {
  connect({ url: "https://hub.example.test", token: "conn-token" });
  const h = await harness(hub);
  const res = await h.run({ op: "spawn", message: "task", sync: true });
  expect(res.isError).toBe(true);
  expect(res.content[0].text).toContain("hub reads your files");
  expect(h.sent("run")).toEqual([]);
});

test("every other op and the cron tool refuse sync before any call", async () => {
  const h = await harness(hub);
  const before = h.calls.length;
  for (const params of [{ op: "schedule", to: "sub_s", message: "next" }, { op: "steer", to: "sub_s", message: "x" }, { op: "status", to: "sub_s" }, { op: "jobs" }]) {
    const res = await h.run({ ...params, sync: true });
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain("only works with op spawn");
  }
  const cron = await h.cron({ action: "create", prompt: "p", schedule: "@daily", sync: true });
  expect(cron.isError).toBe(true);
  expect(cron.content[0].text).toContain("does not take sync");
  expect(h.calls).toHaveLength(before);
});

test("a spawn without sync probes nothing and sends neither sync nor a cwd of its own", async () => {
  connect({ url: "https://hub.example.test", token: "conn-token" });
  const h = await harness(hub);
  await h.run({ op: "spawn", message: "task" });
  expect(h.sent("capabilities")).toEqual([]);
  expect(h.sent("run")).toHaveLength(1);
  const [args] = h.sent("run");
  expect(args).not.toHaveProperty("sync");
  expect(args).not.toHaveProperty("cwd");
});

test("the delivered result ends with where the work is", async () => {
  for (const [sync, line] of [
    [{ base: "abc123", branch: "supervisor/sub_s" }, "Its work is on branch supervisor/sub_s; see it with `git diff abc123..supervisor/sub_s`."],
    [{ base: "abc123", changed: false }, "Nothing changed, so there is no branch."],
    [{ base: "abc123", changed: false, extras: 2 }, "There is no branch, but 2 commits or stashes of the agent are kept as refs/omp-supervisor/sub_s/extra/<n>."],
    [{ base: "abc123", changed: true, branch: "supervisor/sub_s", extras: 1 }, "Its work is on branch supervisor/sub_s; see it with `git diff abc123..supervisor/sub_s`. 1 commit or stash of the agent is kept beside it as refs/omp-supervisor/sub_s/extra/<n>."],
    [{ base: "abc123", error: "The work is still on box in /c." }, "Its work could not be fetched. The work is still on box in /c."],
  ]) {
    const h = await harness(name => name === "capabilities" ? synced
      : name === "events" ? events("done")
      : name === "result" ? { job_id: "sub_s", status: "done", report: "the report", sync }
      : { job_id: "sub_s", status: "running", sync: { phase: "preparing" } }, { hook: true });
    await h.run({ op: "spawn", message: "task", sync: true });
    const text = await h.jobs[0]({ signal: new AbortController().signal, isShutdown: () => false, reportProgress() {} });
    expect(text).toContain("the report");
    expect(text.split("\n").at(-1)).toBe(line);
    const read = await h.run({ op: "result", to: "sub_s" });
    expect(read.content[0].text.split("\n").at(-1)).toBe(line);
  }
});

test("a job that is collecting is reported as collecting, not as finished", async () => {
  const h = await harness(name => name === "capabilities" ? synced
    // The agent has ended and its event capture broke, but the work is not back yet.
    : name === "events" ? events("running", { capture_error: "log lost", sync: { phase: "collecting" }, events: [{ event: { type: "agent_end" } }] })
    : name === "cancel" ? { job_id: "sub_s", status: "running", canceled: true, phase: "collecting" }
    : { job_id: "sub_s", status: "running", sync: { phase: "preparing" } }, { hook: true });
  await h.run({ op: "spawn", message: "task", sync: true });
  const abort = new AbortController(), progress = [];
  const ended = await h.jobs[0]({ signal: abort.signal, isShutdown: () => false, reportProgress: line => { progress.push(line); abort.abort(); } });
  expect(progress).toHaveLength(1);
  expect(progress[0]).toStartWith("collecting, ");
  expect(h.sent("result")).toEqual([]);
  expect(ended).toContain("still being collected");
});

test("the delivered result carries the messages the job kept for this session", async () => {
  const sync = { changed: false, messages: ["[Team message tm_1 from job sub_s (\"x\").]\n> look at this"] };
  const h = await harness(name => name === "capabilities" ? synced
    : name === "events" ? events("done")
    : name === "result" ? { job_id: "sub_s", status: "done", report: "the report", sync }
    : { job_id: "sub_s", status: "running", sync: { phase: "preparing" } }, { hook: true });
  await h.run({ op: "spawn", message: "task", sync: true });
  const text = await h.jobs[0]({ signal: new AbortController().signal, isShutdown: () => false, reportProgress() {} });
  expect(text).toContain("Messages from the job:\n[Team message tm_1 from job sub_s (\"x\").]\n> look at this");
});

test("the delivered result carries the warnings of the collection", async () => {
  const sync = { changed: true, branch: "supervisor/sub_s", warnings: ["The agent left an unfinished rebase.", "ovnfs was not used."] };
  const h = await harness(name => name === "capabilities" ? synced
    : name === "events" ? events("done")
    : name === "result" ? { job_id: "sub_s", status: "done", report: "the report", sync }
    : { job_id: "sub_s", status: "running", sync: { phase: "preparing" } }, { hook: true });
  await h.run({ op: "spawn", message: "task", sync: true });
  const text = await h.jobs[0]({ signal: new AbortController().signal, isShutdown: () => false, reportProgress() {} });
  expect(text).toContain("Warnings:\n- The agent left an unfinished rebase.\n- ovnfs was not used.");
});

// A hub whose launches find the named hosts down.
const downHub = (hosts, phase = "waiting for host") => name => name === "capabilities" ? synced
  : name === "events" ? events("running")
  : name === "hosts" ? { machine: "box" }
  : { job_id: "sub_s", status: "running", sync: { phase }, host_down: hosts() };
const box = { machine: "box", reason: "no answer", via: ["bastion"] };
function dialogs(answer) {
  const asked = [];
  return { asked, context: { ui: { notify() {}, setWidget() {}, select: (title, options, settings) => { asked.push({ title, options, settings }); return answer(); } } } };
}
const spawn = h => h.run({ op: "spawn", message: "task", sync: true });
const settled = () => new Promise(done => setTimeout(done, 20));

test("a host that is down is asked about once per host and session, naming the host it is behind", async () => {
  let down = [box];
  const ui = dialogs(async () => "Skip for this session");
  const h = await harness(downHub(() => down), { context: ui.context });
  const first = await spawn(h);
  expect(first.content[0].text).toContain("box (reached through bastion) is not answering (no answer); the job waits for it.");
  await spawn(h);
  await settled();
  expect(ui.asked.map(q => [q.title, q.options])).toEqual([["box (reached through bastion) is not answering. What now?", ["Retry", "Skip for this session"]]]);
  expect(ui.asked[0].settings.timeout).toBeGreaterThan(0);
  expect(h.sent("run").map(args => args.host_down)).toEqual(["ask", "ask"]);
  expect(h.sent("hosts")).toEqual([{ action: "skip", machine: "box", caller_root_session_id: "sess-sync", job_id: "sub_s" }]);

  down = [{ machine: "other", reason: "no answer" }];
  await spawn(h);
  h.session.id = "sess-two";
  h.entries.length = 0;
  down = [box];
  await spawn(h);
  await settled();
  expect(ui.asked.length).toBe(3);
  expect(h.sent("hosts").at(-1)).toEqual({ action: "skip", machine: "box", caller_root_session_id: "sess-two", job_id: "sub_s" });
});

test("a resumed session does not ask again, and retry is passed on", async () => {
  const ui = dialogs(async () => "Retry");
  const h = await harness(downHub(() => [box]), { context: ui.context });
  await spawn(h);
  await settled();
  expect(h.sent("hosts")).toEqual([{ action: "retry", machine: "box", caller_root_session_id: "sess-sync", job_id: "sub_s" }]);
  const again = await harness(downHub(() => [box]), { context: ui.context });
  again.entries.push(...h.entries);
  await spawn(again);
  await settled();
  expect(ui.asked.length).toBe(1);
});

test("an open question holds nothing up, and one left unanswered changes nothing", async () => {
  let answer;
  const ui = dialogs(() => new Promise(done => { answer = done; }));
  const h = await harness(downHub(() => [box], "preparing"), { context: ui.context });
  const res = await spawn(h);
  expect(res.content[0].text).toContain("the job runs elsewhere.");
  expect((await spawn(h)).isError).toBeUndefined();
  await settled();
  answer(undefined);
  await settled();
  expect(h.sent("hosts")).toEqual([]);
});

test.each([
  ["a session without a user", { hasUI: false }, {}],
  ["a subagent", { agent: { kind: "sub", id: "0-Task" } }, {}],
  ["a Supervisor job's own session", {}, { OMP_SUPERVISOR_CHILD: "1" }],
])("%s never asks: the host is skipped and reported", async (_who, context, env) => {
  const before = { ...process.env };
  Object.assign(process.env, env);
  try {
    const ui = dialogs(async () => "Retry");
    const h = await harness(downHub(() => [{ ...box, skipped: true }], "preparing"), { context: { ...ui.context, ...context } });
    const res = await spawn(h);
    await settled();
    expect(h.sent("run")[0].host_down).toBe("skip");
    expect(res.content[0].text).toContain("box (reached through bastion) did not answer (no answer) and is skipped for this session.");
    expect(ui.asked).toEqual([]);
    expect(h.sent("hosts")).toEqual([]);
  } finally {
    if (before.OMP_SUPERVISOR_CHILD === undefined) delete process.env.OMP_SUPERVISOR_CHILD;
  }
});
