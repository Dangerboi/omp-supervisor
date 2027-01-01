import { test, expect } from "bun:test";
import { mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { connect, home, load, stubHub, toolError, useHome } from "./supervisor-agent-harness";

// A synced launch must never reach a hub that would ignore `sync` and run the job
// in the wrong folder, and its delivered result must say where the work is.
useHome("supervisor-sync-");

const synced = { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } };
const events = (status, extra = {}) => ({ job_id: "sub_s", status, stream_closed: true, has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [], ...extra });

async function harness(hub, { hook = false, context = {} } = {}) {
  const jobs = [];
  const { calls, sent } = stubHub((name, args) => hub(name, args) ?? toolError(`unknown tool ${name}`));
  const omp = load({
    sessionId: "sess-sync",
    context: { ...(hook ? { asyncJobs: { register: (_label, run) => jobs.push(run) } } : {}), ...context },
  });
  await omp.start();
  const cron = params => omp.tools.cron.execute("call", params, undefined, undefined, omp.ctx);
  return { calls, jobs, run: omp.run, cron, entries: omp.entries, session: omp.session, ctx: omp.ctx, sent };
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

// A hub that refuses a launch on a host without rg, until the launch says that it may be missing.
const lackingHub = (launches, lacks = { machine: "box", programs: ["rg"] }) => (name, args) => {
  if (name === "capabilities") return synced;
  if (name === "events") return events("running");
  if (name !== "run") return undefined;
  launches.push(args);
  if (args.sync && !args.sync.allow_missing) return { rpc: { result: { isError: true, content: [{ type: "text", text: "box lacks what this repository needs: rg. Nothing was started. Ask the user." }], structuredContent: { lacks } } } };
  return { job_id: args.sync ? "sub_s" : "sub_install", machine: "box", status: "running", ...(args.sync ? { sync: { phase: "preparing" } } : {}) };
};

test("a host that lacks a program is asked about, and only a yes installs it there", async () => {
  const launches = [], ui = dialogs(async () => "Install it on box");
  const h = await harness(lackingHub(launches), { context: ui.context });
  const results = await Promise.all([spawn(h), spawn(h)]);
  expect(ui.asked.map(q => [q.title, q.options])).toEqual([["box has no rg, which this repository needs. What now?", ["Cancel", "Install it on box", "Start anyway"]]]);
  const installs = launches.filter(args => !args.sync);
  expect(installs).toHaveLength(1);
  expect(installs[0]).toMatchObject({ machine: "box", max_cost: "1", max_time: "20m" });
  expect(installs[0].prompt).toContain("rg");
  expect(installs[0].cwd).toBeUndefined();
  for (const res of results) {
    expect(res.isError).toBeUndefined();
    expect(res.details).toMatchObject({ installing: ["rg"], jobId: "sub_install" });
    expect(res.content[0].text).toContain("spawn the job again once the installation has ended");
  }
  // While it is being installed there is nothing to ask.
  expect((await spawn(h)).details.jobId).toBe("sub_install");
  expect([ui.asked.length, launches.filter(args => !args.sync).length]).toEqual([1, 1]);
});

test("starting anyway sends the same launch once more and is not asked about again", async () => {
  const launches = [], ui = dialogs(async () => "Start anyway");
  const h = await harness(lackingHub(launches), { context: ui.context });
  expect((await h.run({ op: "spawn", message: "task", sync: { from: "commit" } })).content[0].text).toContain("sub_s");
  expect(launches.map(args => args.sync)).toEqual([{ from: "commit" }, { from: "commit", allow_missing: true }]);
  const { sync: _first, ...before } = launches[0], { sync: _second, ...after } = launches[1];
  expect(after).toEqual(before);
  await spawn(h);
  expect(ui.asked).toHaveLength(1);
});

test("without a yes, or without a user, nothing starts on a host that lacks a need", async () => {
  for (const answer of ["Cancel", undefined]) {
    const launches = [], h = await harness(lackingHub(launches), { context: dialogs(async () => answer).context });
    const res = await spawn(h);
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain(answer ? "wants it neither installed nor left out, so nothing was started" : "did not answer, so nothing was started");
    expect(launches).toHaveLength(1);
  }
  const launches = [], ui = dialogs(async () => "Start anyway");
  const sub = await harness(lackingHub(launches), { context: { ...ui.context, agent: { kind: "sub", id: "Sub" } } });
  expect((await spawn(sub)).content[0].text).toContain("Ask the user");
  expect([ui.asked.length, launches.length]).toEqual([0, 1]);
});

test("a missing system or tag is no program to install", async () => {
  const ui = dialogs(async () => "Cancel");
  const h = await harness(lackingHub([], { machine: "box", programs: ["rg"], other: ["linux"] }), { context: ui.context });
  await spawn(h);
  expect(ui.asked.map(q => [q.title, q.options])).toEqual([["box has no rg, linux, which this repository needs. What now?", ["Cancel", "Start anyway"]]]);
});

test("an abort ends the wait for the answer, and the question closes with the last spawn that waits for it", async () => {
  const launches = [], asked = [];
  const select = (_title, _options, settings) => new Promise(done => {
    asked.push(settings.signal);
    settings.signal.addEventListener("abort", () => done("Start anyway"));
  });
  const h = await harness(lackingHub(launches), { context: { ui: { notify() {}, setWidget() {}, select } } });
  const calls = [new AbortController(), new AbortController()];
  const runs = calls.map(call => h.run({ op: "spawn", message: "task", sync: true }, call.signal));
  await settled();
  calls[0].abort();
  expect((await runs[0]).content[0].text).toContain("the call was aborted");
  expect(asked.map(signal => signal.aborted)).toEqual([false]);
  calls[1].abort();
  await runs[1];
  expect(asked.map(signal => signal.aborted)).toEqual([true]);
  // What closed the question is no consent.
  void h.run({ op: "spawn", message: "task", sync: true });
  await settled();
  expect([asked.length, launches.every(args => !args.sync?.allow_missing)]).toEqual([2, true]);
});

test("an install whose launch stays unanswered holds no aborted spawn, and is not called unstarted", async () => {
  for (const [reply, said] of [["hang", "may still start"], ["drop", "may still start"], ["refuse", "Nothing was started"]]) {
    const launches = [], base = lackingHub(launches);
    const h = await harness((name, args) => name === "run" && !args.sync
      ? reply === "hang" ? new Promise(() => {}) : reply === "drop" ? Promise.reject(new Error("socket closed")) : toolError("the policy forbids it")
      : base(name, args), { context: dialogs(async () => "Install it on box").context });
    const call = new AbortController();
    const run = h.run({ op: "spawn", message: "task", sync: true }, call.signal);
    await settled();
    if (reply === "hang") call.abort();
    const res = await run;
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain(said);
  }
});

test("a running install does not answer for a gap it cannot close", async () => {
  const launches = [], ui = dialogs(async () => "Install it on box");
  let lacks: object = { machine: "box", programs: ["rg"] };
  const h = await harness((name, args) => lackingHub(launches, lacks as any)(name, args), { context: ui.context });
  await spawn(h);
  lacks = { machine: "box", programs: ["rg"], other: ["gpu"] };
  await spawn(h);
  expect(ui.asked.map(q => q.options)).toEqual([["Cancel", "Install it on box", "Start anyway"], ["Cancel", "Start anyway"]]);
});

// omp's own dialog: when the time is up it says so and then returns the option the cursor is on.
const timesOut = option => (_title, _options, settings) => { settings.onTimeout(); return Promise.resolve(option); };

test("a question that timed out is no answer, whatever the cursor was on", async () => {
  for (const option of ["Cancel", "Install it on box", "Start anyway"]) {
    const launches = [], h = await harness(lackingHub(launches), { context: { ui: { notify() {}, setWidget() {}, select: timesOut(option) } } });
    for (const _ of [1, 2]) expect((await spawn(h)).content[0].text).toContain("did not answer, so nothing was started");
    expect(launches.map(args => args.sync)).toEqual([{}, {}]);
  }
  for (const option of ["Retry", "Skip for this session"]) {
    const h = await harness(downHub(() => [box]), { context: { ui: { notify() {}, setWidget() {}, select: timesOut(option) } } });
    await spawn(h);
    await settled();
    expect(h.sent("hosts")).toEqual([]);
  }
});
