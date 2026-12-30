import { test, expect, mock, beforeEach, spyOn } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { connect, home, type Hub, load, stubHub, toolError, useHome } from "./supervisor-agent-harness";

// A spawn that moves to another host must be the only one that moves, and everything that keeps a
// `task` call on this machine must leave it exactly as the model wrote it.
const agents = [
  { name: "task", source: "bundled", systemPrompt: "general", model: ["acme/m"] },
  { name: "inline", source: "user", systemPrompt: "x", model: ["acme/m"], blocking: true },
  { name: "typed", source: "user", systemPrompt: "x", model: ["acme/m"], output: {} },
  { name: "needy", source: "user", systemPrompt: "x", mcp: ["docs"] },
];
let approvalMode = "yolo";
mock.module("@oh-my-pi/pi-coding-agent/task/discovery", () => ({ discoverAgents: async () => ({ agents }) }));
mock.module("@oh-my-pi/pi-coding-agent/config/model-resolver", () => ({
  extractExplicitThinkingSelector: () => undefined,
  formatModelStringWithRouting: (model: { provider: string; id: string }) => `${model.provider}/${model.id}`,
  resolveAgentModelSelection: ({ agentModel, activeModelPattern }: { agentModel?: string[]; activeModelPattern: string }) => ({ patterns: agentModel ?? [activeModelPattern] }),
}));
mock.module("@oh-my-pi/pi-coding-agent/task/settings", () => ({
  cfgTaskDisabledAgents: { get: () => [] },
  cfgTaskAgentModelOverrides: { get: () => ({}) },
}));
mock.module("@oh-my-pi/pi-coding-agent/tools/settings", () => ({
  cfgToolsApprovalMode: { get: () => approvalMode },
  cfgToolsApproval: { get: () => ({}) },
}));
mock.module("@oh-my-pi/pi-coding-agent/tools/approval", () => ({
  approvalRestrictions: () => undefined,
  resolveApproval: (_tool: unknown, _args: unknown, mode: string) => ({ policy: mode === "yolo" ? "allow" : "prompt" }),
}));
mock.module("@oh-my-pi/pi-coding-agent/registry/agent-registry", () => ({
  AgentRegistry: { global: () => ({ list: () => [
    { kind: "sub", status: "running" }, { kind: "sub", status: "idle" },
    { kind: "sub", status: "running", runsElsewhere: true }, { kind: "main", status: "running" },
  ] }) },
}));

useHome("supervisor-offload-");
let repo: string;
beforeEach(() => {
  mkdirSync(join(home, ".omp", "supervisor"), { recursive: true });
  repo = join(home, "repo");
  execFileSync("git", ["init", "-q", repo]);
  configure({ enabled: true });
  approvalMode = "yolo";
});

const reposFile = () => join(home, ".omp", "supervisor", "repos.json");
const configure = (entry: object) => writeFileSync(reposFile(), JSON.stringify({ [repo]: entry }));

const here = { machine: "" };
const there = (n = 1) => ({ machine: "box", slot: `slot-${n}` });
const page = (status: string, extra: object = {}) => ({ stream_closed: true, has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [], status, ...extra });

function hubPlacing(spawns: object[], more: Hub = () => undefined): Hub {
  let jobs = 0;
  return (name, args, signal) => more(name, args, signal) ?? (name === "place" ? { spawns }
    : name === "run" ? { job_id: `sub_${++jobs}`, machine: args.machine, status: "running", sync: { phase: "preparing" } }
    : name === "events" ? { job_id: args.job_id, ...page("running") }
    : { job_id: args.job_id, status: "done" });
}

async function harness(hub: Hub, { context = {}, settings = {}, entries = [] as unknown[], api = undefined as undefined | ((path: string, body: any) => object) } = {}) {
  const started: { spec: any; run: any; id: string }[] = [], warnings: string[] = [];
  const { calls, sent } = stubHub(async (name, args, signal) => {
    const out: any = await hub(name, args, signal);
    return out?.isError ? toolError(out.isError) : out;
  }, api);
  const omp = load({
    sessionId: "sess-offload",
    cwd: repo,
    entries,
    pi: { logger: { warn: (message: string, meta: object) => warnings.push(`${message} ${JSON.stringify(meta)}`) }, pi: { VERSION: "19.9.0", Settings: { instance: {} }, settings: { getGlobalSettings: () => settings, getProjectSettings: () => ({}) } } },
    context: {
      agent: { kind: "main", id: "Main" },
      models: { current: () => ({ provider: "acme", id: "session" }), resolve: (pattern: string) => ({ provider: pattern.split("/")[0], id: pattern.split("/")[1] }) },
      sessionManager: { getSessionId: () => "sess-offload", getEntries: () => entries, ensureOnDisk: async () => {} },
      startAgent: async (spec: any, run: any) => { const id = spec.name; started.push({ spec, run, id }); return { id }; },
      ...context,
    },
  });
  await omp.start();
  const { hooks, ctx } = omp;
  let n = 0;
  const task = async (input: any) => {
    const id = `call-${++n}`;
    const answer = await hooks.get("tool_call")({ toolName: "task", toolCallId: id, input }, ctx);
    return { id, answer };
  };
  return { warnings, calls, hooks, commands: omp.commands, started, ctx, entries, task, tool: (name: string) => omp.tools[name], sent };
}

const batch = (...items: object[]) => ({ context: "shared background", tasks: items.length ? items : [
  { name: "One", agent: "task", task: "first work", solutionSpace: "x" },
  { name: "Two", agent: "task", task: "second work", solutionSpace: "x" },
  { name: "Three", agent: "task", task: "third work", solutionSpace: "x" },
] });

async function unchanged(h: Awaited<ReturnType<typeof harness>>, input: object = batch()) {
  const before = JSON.stringify(input);
  const { answer } = await h.task(input);
  expect(answer).toBeUndefined();
  expect(JSON.stringify(input)).toBe(before);
}

test("with the feature off, in a plain folder or without a hub, task is untouched and nothing is asked", async () => {
  const cases: [string, () => void | object][] = [
    ["no repo config", () => rmSync(reposFile())],
    ["off", () => configure({ enabled: false })],
    ["plain folder", () => ({ cwd: home })],
    ["no hub here", () => connect({})],
    ["a client of another machine's hub", () => connect({ url: "https://hub.example.test", token: "t" })],
    ["a job's own session", () => { process.env.OMP_SUPERVISOR_CHILD = "1"; }],
    ["a subagent", () => ({ agent: { kind: "sub", id: "Kid" } })],
    ["an omp without startAgent", () => ({ startAgent: undefined })],
    ["plan mode", () => ({ sessionModes: { getState: () => ({ plan: { status: "active" } }) } })],
    ["a call that asks for approval", () => { approvalMode = "write"; }],
  ];
  for (const [label, prepare] of cases) {
    configure({ enabled: true });
    connect({ token: "conn-token" });
    approvalMode = "yolo";
    delete process.env.OMP_SUPERVISOR_CHILD;
    const context = prepare() || {};
    const h = await harness(hubPlacing([there(), there(), there()]), { context });
    await unchanged(h);
    expect({ label, calls: h.calls.map(call => call.name) }).toEqual({ label, calls: [] });
  }
});

test("a hub that is down or slow leaves the call as it is within the hook's limit", async () => {
  const down = await harness(() => { throw new Error("refused"); });
  await unchanged(down);
  const slow = await harness((name, _args, signal) => name !== "place" ? {} : new Promise((resolve, reject) => {
    const answer = setTimeout(resolve, 6000, { spawns: [there(1), there(2), there(3)] });
    signal.addEventListener("abort", () => { clearTimeout(answer); reject(signal.reason); });
  }));
  const started = Date.now();
  await unchanged(slow);
  expect(Date.now() - started).toBeLessThan(5000);
  expect(slow.sent("run")).toEqual([]);
}, 10000);

test("a call omp would refuse is left for omp to refuse", async () => {
  const h = await harness(hubPlacing([there(), there()]));
  const work = { task: "w", solutionSpace: "x" };
  for (const input of [
    { tasks: [{ ...work, name: "A" }] },
    { context: "c", tasks: [{ ...work, name: "A" }, { ...work, name: "a" }] },
    { context: "c", agent: "task", tasks: [work] },
    { context: "c", tasks: [{ solutionSpace: "x" }] },
    { context: "c", tasks: [] },
  ]) await unchanged(h, input);
  expect(h.calls.filter(call => call.name !== "capabilities")).toEqual([]);
});

test("what a job elsewhere cannot have stays here, and only the rest is asked about", async () => {
  const h = await harness(hubPlacing([there()]));
  const work = (name: string, extra: object = {}) => ({ name, agent: "task", task: name, solutionSpace: "x", ...extra });
  const input = batch(
    work("Isolated", { isolated: true }), work("Tooled", { tools: ["f"] }), work("Schema", { outputSchema: {} }), work("Mode", { schemaMode: "strict" }),
    work("Effort", { effort: "hi" }), work("Model", { model: "a/b" }), work("Inline", { agent: "inline" }), work("Typed", { agent: "typed" }),
    work("Needy", { agent: "needy" }), work("Unknown", { agent: "nobody" }), work("Plain"),
  );
  const { answer } = await h.task(input);
  expect(h.sent("place").map(args => [args.spawns.length, args.running, args.cwd])).toEqual([[1, 1, repo]]);
  expect(h.sent("run").map(args => args.title)).toEqual(["Plain"]);
  expect(answer.input.tasks.map((item: any) => item.name)).toEqual(input.tasks.slice(0, -1).map((item: any) => item.name));
});

test("a batch that keeps a spawn starts the moved one under its name and says where", async () => {
  const h = await harness(hubPlacing([here, there(), here]));
  const input = batch();
  const { id, answer } = await h.task(input);
  expect(answer).toEqual({ input: { ...input, tasks: [input.tasks[0], input.tasks[2]] } });
  const [run] = h.sent("run");
  expect(run).toMatchObject({
    machine: "box", cwd: repo, title: "Two", steerable: true, prompt: "shared background\n\nsecond work",
    parent_session_id: "sess-offload", root_session_id: "sess-offload", parent_tool_call_id: id,
    sync: { land: "apply", attached: true, slot: "slot-1", agent: { name: "task", system_prompt: "general", model: "acme/m" } },
  });
  expect(h.started.map(({ spec }) => [spec.name, spec.agent, spec.description, spec.task])).toEqual([["Two", "task", "task on box", "second work"]]);
  const result = await h.hooks.get("tool_result")({ toolName: "task", toolCallId: id, content: [{ type: "text", text: "spawned two" }] });
  expect(result.content.map((block: any) => block.text)).toEqual(["You asked for 3 agents in this call. Two on box is one of them: this machine is full, so it runs on that host and was taken out of the call's arguments. It is running; do not start it again.", "spawned two"]);
  expect(await h.hooks.get("tool_result")({ toolName: "task", toolCallId: id, content: [] })).toBeUndefined();
});

test("a call whose spawns all moved is answered with their ids, and a repeat starts nothing", async () => {
  const h = await harness(hubPlacing([there(1), there(2), there(3)]));
  const first = await h.task(batch());
  expect(first.answer.block).toBe(true);
  expect(first.answer.reason).toStartWith("Started on other hosts: One on box, Two on box, Three on box.");
  const asked = h.sent("place").length;
  const again = await h.task(batch());
  expect(again.answer).toEqual(first.answer);
  expect([h.sent("place").length, h.sent("run").length]).toEqual([asked, 3]);
  const now = Date.now();
  const clock = spyOn(Date, "now").mockReturnValue(now + 10 * 60 * 1000 + 1);
  try {
    await h.task(batch());
  } finally {
    clock.mockRestore();
  }
  expect(h.sent("run")).toHaveLength(6);
});

const asked = { spawns: [{ ask: true }, { ask: true }, here] };
const placedAll = [there(1), there(2), there(3)];
const hang = () => new Promise<never>(() => {});
const short = { "extensionHandlers.toolCallTimeoutMs": 3300 };
const allThree = ["One", "Two", "Three"];
const unnamedAgent = { agent: { kind: "main", get id(): string { throw new Error("no agent id"); } } };

test.each([
  ["the hub fails", { hub: (name: string) => name === "place" ? { isError: "repos.json: unknown key offlod" } : {} }, allThree, "unknown key offlod"],
  ["the hub answers late", { hub: (name: string, args: any) => name !== "place" ? {} : args.ask_hosts ? hang() : asked, settings: short }, ["One", "Two"], "timed out"],
  ["the hub answers for too few spawns", { hub: hubPlacing([here]) }, allThree, "did not answer for each spawn"],
  ["the hub answers without spawns", { hub: () => ({}) }, allThree, "did not answer for each spawn"],
  ["the time is used up before the hub is asked", { hub: hubPlacing(placedAll), settings: { "extensionHandlers.toolCallTimeoutMs": 3050 }, context: { sessionManager: { getSessionId: () => "sess-offload", getEntries: () => [], ensureOnDisk: () => Bun.sleep(80) } } }, allThree, "used up before the hub was asked"],
  ["no host fits", { hub: (name: string, args: any) => name !== "place" ? {} : args.ask_hosts ? { spawns: [{ reason: "no host fits: box: full" }, { reason: "no host fits: box: full" }, here] } : asked }, ["One", "Two"], "box: full"],
  ["one launch of a batch is refused", { hub: hubPlacing(placedAll, (name, args) => name === "run" && args.title === "Two" ? { isError: "secrets found in 1 file" } : undefined) }, ["Two"], "secrets found in 1 file"],
  ["a launch is too slow", { hub: hubPlacing(placedAll, (name, args) => name === "run" && args.title === "Two" ? hang() : undefined), settings: short }, ["Two"], "took longer than omp waits"],
  ["a launch throws", { hub: hubPlacing(placedAll), context: unnamedAgent }, allThree, "no agent id"],
  ["a launch is answered without a job", { hub: hubPlacing(placedAll, (name, args) => name === "run" && args.title === "Two" ? { status: "running" } : undefined) }, ["Two"], "the hub named no job"],
] as const)("when %s, one line in omp's log names each spawn that stays and why", async (_, { hub, ...options }: any, stayed, reason) => {
  const h = await harness(hub, options);
  await h.task(batch());
  expect(h.warnings).toHaveLength(1);
  expect(h.warnings[0]).toStartWith("Supervisor offload failed");
  const logged = JSON.parse(h.warnings[0].slice(h.warnings[0].indexOf("{"))).spawns;
  expect(logged.map((entry: any) => entry.spawn)).toEqual(stayed);
  for (const entry of logged) expect(entry.reason).toContain(reason);
});

test.each([
  ["this machine has room", { spawns: [here, here, here] }, true],
  ["the hosts were asked and this machine has room again", undefined, true],
  ["the repo moves only on request", { spawns: [here, here, here] }, true],
  ["the feature is off", { spawns: placedAll }, false],
] as const)("nothing is logged when %s", async (_, placed, enabled) => {
  configure({ enabled });
  const h = await harness((name, args) => name !== "place" ? {} : placed ?? (args.ask_hosts ? { spawns: [here, here, here] } : asked));
  await unchanged(h);
  expect(h.warnings).toEqual([]);
});

test("a launch the hub refuses leaves the spawn in the call", async () => {
  const h = await harness(hubPlacing([there(1), there(2), there(3)], (name, args) => name === "run" && args.title === "Two" ? { isError: "secrets found in 1 file" } : undefined));
  const { answer } = await h.task(batch());
  expect(answer.input.tasks.map((item: any) => item.name)).toEqual(["Two"]);
  expect(h.warnings.join()).toContain("secrets found in 1 file");
});

test("a launch slower than the hook may wait is given up by its key and runs here", async () => {
  const h = await harness(hubPlacing([there()], (name) => name === "run" ? new Promise(() => {}) : undefined),
    { settings: { "extensionHandlers.toolCallTimeoutMs": 3300 } });
  await unchanged(h, batch({ name: "Slow", agent: "task", task: "w", solutionSpace: "x" }));
  const [run] = h.sent("run");
  expect(run.idempotency_key).toStartWith("offload:");
  expect(h.sent("cancel")).toEqual([{ idempotency_key: run.idempotency_key, caller_session_id: "sess-offload", caller_root_session_id: "sess-offload" }]);
  expect(h.started).toEqual([]);
});

test("an answer without a job is given up by the spawn's own key", async () => {
  for (const unclear of [{ isError: "hub broke" }, { status: "running" }, { throw: true }]) {
    const h = await harness(hubPlacing([there(1), there(2), here], (name, args) => {
      if (name !== "run" || args.title !== "Two") return undefined;
      if ("throw" in unclear) throw new Error("reset");
      return unclear;
    }));
    const { answer } = await h.task(batch());
    expect(answer.input.tasks.map((item: any) => item.name)).toEqual(["Two", "Three"]);
    const keys = h.sent("run").map(args => args.idempotency_key);
    expect(new Set(keys).size).toBe(2);
    expect(h.sent("cancel").map(args => args.idempotency_key)).toEqual([h.sent("run").find(args => args.title === "Two")!.idempotency_key]);
  }
});

test("the same spawn of another session, folder or call has another key", async () => {
  const keys = new Set<string>();
  for (const [session, id] of [["a", 1], ["b", 1], ["a", 2]] as const) {
    const h = await harness(hubPlacing([there()]), { context: { sessionManager: { getSessionId: () => session, getEntries: () => [], ensureOnDisk: async () => {} } } });
    if (id === 2) await h.task({ context: "c", tasks: [] });
    await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
    keys.add(h.sent("run")[0].idempotency_key);
  }
  expect(keys.size).toBe(3);
});

test("Esc before the hosts are asked, before the launch or after it leaves nothing running", async () => {
  for (const at of ["place", "definition", "run"] as const) {
    let h: Awaited<ReturnType<typeof harness>>;
    const esc = () => h.hooks.get("agent_end")({ messages: [] });
    h = await harness(hubPlacing([there(1), there(2), there(3)], (name) => {
      if (name === at) esc();
      return undefined;
    }), at === "definition" ? { context: { sessionManager: { getSessionId: () => "sess-offload", getEntries: () => [], ensureOnDisk: async () => esc() } } } : {});
    await h.task(batch());
    expect(h.warnings).toEqual([]);
    expect({ at, place: h.sent("place").length, run: h.sent("run").length, started: h.started.length })
      .toEqual({ at, place: at === "definition" ? 0 : 1, run: at === "run" ? 1 : 0, started: 0 });
    expect(h.sent("cancel").map(args => args.idempotency_key)).toEqual(h.sent("run").map(args => args.idempotency_key));
    expect(h.warnings).toEqual([]);
  }
});

test("a repeat is refused only while its agents run or ended well, and only in its own session and folder", async () => {
  let status = "running", session = "first";
  const h = await harness(hubPlacing([there(1)], (name, args) => name === "events" ? { job_id: args.job_id, ...page(status) }
    : name === "result" ? { status, report: "r" } : undefined),
    { context: { sessionManager: { getSessionId: () => session, getEntries: () => [], ensureOnDisk: async () => {} } } });
  const one = () => h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  await one();
  session = "second";
  await one();
  expect(h.sent("run")).toHaveLength(2);
  h.ctx.cwd = join(repo, "sub");
  mkdirSync(h.ctx.cwd);
  await one();
  expect(h.sent("run")).toHaveLength(3);
  status = "done";
  await h.started[2].run(signal());
  await one();
  expect(h.sent("run")).toHaveLength(3);
  status = "canceled";
  await h.started[1].run(signal()).catch(() => {});
  h.ctx.cwd = repo;
  await one();
  expect(h.sent("run")).toHaveLength(4);
});

test("of two identical calls at once only the first launches", async () => {
  const h = await harness(hubPlacing([there(1)], (name) => name === "run" ? Bun.sleep(50).then(() => ({ job_id: "sub_1", status: "running" })) : undefined));
  const input = () => batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" });
  const [first, second] = await Promise.all([h.task(input()), h.task(input())]);
  expect(h.sent("run")).toHaveLength(1);
  expect(second.answer).toEqual(first.answer);
  expect(first.answer.block).toBe(true);
});

test("hosts are asked with more time only when the hub says a spawn may leave", async () => {
  const h = await harness(hubPlacing([], (name, args) => name !== "place" ? undefined
    : args.ask_hosts ? Bun.sleep(3400).then(() => ({ spawns: [there()] })) : { spawns: [{ ask: true }] }));
  const { answer } = await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  expect(h.sent("place").map(args => args.ask_hosts)).toEqual([undefined, true]);
  expect(answer.block).toBe(true);
  const settled = await harness(hubPlacing([here]));
  await unchanged(settled, batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  expect(settled.sent("place")).toHaveLength(1);
}, 10000);

test("a handler limit too short to answer in leaves the call alone, and a short one bounds the wait", async () => {
  const none = await harness(hubPlacing([there()]), { settings: { "extensionHandlers.toolCallTimeoutMs": 2000 } });
  await unchanged(none, batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  expect(none.calls).toEqual([]);
  const short = await harness(hubPlacing([there()], (name) => name === "place" ? new Promise(() => {}) : undefined), { settings: { "extensionHandlers.toolCallTimeoutMs": 3400 } });
  const before = Date.now();
  await unchanged(short, batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  expect(Date.now() - before).toBeLessThan(1500);
});

test("spawns an earlier call leaves here count until that call has its result", async () => {
  const h = await harness(hubPlacing([here]));
  const running = () => h.sent("place").map(args => args.running);
  const one = (task: string) => batch({ name: "One", agent: "task", task, solutionSpace: "x" });
  const first = await h.task(one("a"));
  await h.task(one("b"));
  await h.hooks.get("tool_result")({ toolName: "task", toolCallId: first.id, content: [] });
  await h.task(one("c"));
  await h.hooks.get("agent_end")({ messages: [] });
  await h.task(one("d"));
  expect(running()).toEqual([1, 2, 2, 1]);
});

test("the heartbeat reports the session's running subagents", async () => {
  const beats: any[] = [], timers: (() => Promise<void>)[] = [];
  await harness(hubPlacing([]), { context: { setInterval: (fn: any) => timers.push(fn), setTimeout: () => 0 }, api: (path: string, body: any) => {
    if (path.endsWith("/register")) return { agent_id: "ag_1", agent_token: "t" };
    if (path.endsWith("/heartbeat")) beats.push(body);
    return {};
  } });
  await timers.at(-1)!();
  expect(beats.map(body => body.subagents)).toEqual([1]);
});

test("moved spawns of a wave deliver together", async () => {
  const entries: any[] = [];
  const h = await harness(hubPlacing([there(1), there(2), here]), { entries });
  const { id } = await h.task({ ...batch(), wake: "all" });
  expect(entries.filter(entry => entry.data?.state === "spawned").map(entry => entry.data.wave)).toEqual([id, id]);
});

test("cancelling the agent cancels the job on its host", async () => {
  const h = await harness(hubPlacing([there()]));
  await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  const stop = new AbortController();
  stop.abort();
  await h.started[0].run({ ...signal(), signal: stop.signal }).catch(() => {});
  expect(h.sent("cancel")).toEqual([{ job_id: "sub_1" }]);
});

const signal = () => ({ signal: new AbortController().signal, isShutdown: () => false, append() {}, setActivity() {} });

test("the session's reads say who reads, and its end says so", async () => {
  const entries: unknown[] = [];
  const h = await harness(hubPlacing([there()]), { entries });
  await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  const stop = new AbortController();
  const running = h.started[0].run({ ...signal(), signal: stop.signal, isShutdown: () => true });
  for (let i = 0; i < 100 && !h.sent("events").length; i++) await Bun.sleep(10);
  expect(h.sent("events")[0]).toMatchObject({ job_id: "sub_1", watcher_session_id: "sess-offload" });
  await h.hooks.get("session_shutdown")();
  expect(h.sent("events").filter(args => args.watcher_gone)).toEqual([{ job_id: "sub_1", limit: 1, watcher_session_id: "sess-offload", watcher_gone: true }]);
  stop.abort();
  await running;

  // The session started again takes the job up and reads it as before.
  const resumed = await harness(hubPlacing([there()], (name, args) => name === "events" ? { job_id: args.job_id, ...page("done", { sync: { landed: false, branch: "supervisor/sub_1", base: "abc", landing: { apply: true, state: "waiting", reason: "the session that started the job ended before its result" } } }) }
    : name === "result" ? { status: "done", report: "r", sync: { landed: false, branch: "supervisor/sub_1", base: "abc", landing: { apply: true, state: "waiting", reason: "the session that started the job ended before its result" } } } : undefined), { entries });
  const text = await resumed.started[0].run(signal());
  expect(resumed.sent("events")[0]).toMatchObject({ watcher_session_id: "sess-offload" });
  expect(text).toContain("Nothing was changed in your folder, because the session that started the job ended before its result.");
  expect(text).toContain("`git diff abc..supervisor/sub_1`");
});

test("an applied result says the edits are in the folder", async () => {
  const sync = { landed: true, branch: "supervisor/sub_1", base: "abc", landing: { apply: true, state: "landed" } };
  const h = await harness(hubPlacing([there()], (name, args) => name === "events" ? { job_id: args.job_id, ...page("done", { sync }) }
    : name === "result" ? { status: "done", report: "did it", machine: "box", sync } : undefined));
  await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  const text = await h.started[0].run(signal());
  expect(text).toContain("did it");
  expect(text).toContain("on box");
  expect(text).toContain("Its edits are in your folder, uncommitted.");
});

test("a job that ended before its agent ran is started here once", async () => {
  const sync = { unstarted: true, landed: false };
  const h = await harness(hubPlacing([there()], (name, args) => name === "events" ? { job_id: args.job_id, ...page("error", { sync }) }
    : name === "result" ? { status: "error", report: "setup failed", sync } : undefined));
  const input = batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" });
  expect((await h.task(input)).answer.block).toBe(true);
  await expect(h.started[0].run(signal())).rejects.toThrow("Its agent never ran. Start it again with task, under the name One");
  await unchanged(h, input);
  expect(h.sent("run")).toHaveLength(1);
});

test("repo offload sets the mode, and show says it", async () => {
  const h = await harness(hubPlacing([]));
  const out: string[] = [];
  const write = spyOn(process.stdout, "write").mockImplementation(((text: string) => { out.push(text); return true; }) as never);
  try {
    for (const args of ["repo offload remote_first", "repo show", "repo offload sometimes"])
      await h.commands.get("supervisor").handler(args, { ...h.ctx, hasUI: false });
  } finally {
    write.mockRestore();
  }
  expect(JSON.parse(readFileSync(reposFile(), "utf8"))[repo]).toEqual({ enabled: true, offload: "remote_first" });
  expect(out[0]).toContain("offload is remote_first");
  expect(out[1]).toContain("offload: remote_first");
  expect(out[2]).toContain("Usage:");
});

test("a half written folder is reported as such, with its commands whole", async () => {
  const partial = `/repo holds part of the change. To finish, run \`${"git ".repeat(500)}finish\`. To undo, run \`${"git ".repeat(500)}undo\`.`;
  const sync = { landed: false, branch: "supervisor/sub_1", base: "abc", landing: { apply: true, state: "waiting", reason: "/repo holds part of the change", partial } };
  const h = await harness(hubPlacing([there()], (name, args) => name === "events" ? { job_id: args.job_id, ...page("done", { sync }) }
    : name === "result" ? { status: "done", report: "r", sync } : undefined));
  await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  const text = await h.started[0].run(signal());
  expect(text).not.toContain("Nothing was changed");
  expect(text).toContain(partial);
});

test("a repeat of a moved call whose agents have finished says so and starts nothing", async () => {
  const h = await harness(hubPlacing([there(1), there(2), there(3)], (name, args) => name === "events" ? { job_id: args.job_id, ...page("done") }
    : name === "result" ? { status: "done", report: "r" } : undefined));
  await h.task(batch());
  for (const { run } of h.started) await run(signal());
  const { answer } = await h.task(batch());
  expect(answer.block).toBe(true);
  expect(answer.reason).toContain("agents finished (One, Two, Three), so nothing was started now");
  expect(answer.reason).not.toContain("are running");
  expect(h.sent("run")).toHaveLength(3);
});

test("a message that continues a moved job is followed by this session, which reads it", async () => {
  const h = await harness(hubPlacing([there()], (name, args) => name === "message" ? { job_id: "sub_next", continued: true, continued_job_id: args.job_id, sync: { phase: "preparing" } }
    : name === "events" ? { job_id: args.job_id, ...page("done") } : name === "result" ? { status: "done", report: "r" } : undefined));
  await h.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  const sent = await h.tool("remote").execute("call-msg", { op: "message", to: "sub_1", message: "and more" }, undefined, undefined, h.ctx);
  expect(sent.content.at(-1).text).toContain("the new job sub_next");
  expect(h.started.map(({ spec }) => [spec.name, spec.task])).toEqual([["One", "w"], ["One", "w"]]);
  await h.started[1].run(signal());
  expect(h.sent("events").filter(args => args.job_id === "sub_next")[0]).toMatchObject({ watcher_session_id: "sess-offload" });
});

test("a moved job settled before the session was resumed is continued with this session reading", async () => {
  const entries: unknown[] = [];
  const hub = hubPlacing([there()], (name, args) => name === "message" ? { job_id: "sub_next", continued: true, continued_job_id: args.job_id, sync: { phase: "preparing" } }
    : name === "events" ? { job_id: args.job_id, ...page("done") } : name === "result" ? { status: "done", report: "r" } : undefined);
  const first = await harness(hub, { entries });
  await first.task(batch({ name: "One", agent: "task", task: "w", solutionSpace: "x" }));
  await first.started[0].run(signal());
  const h = await harness(hub, { entries });
  await h.tool("remote").execute("call-msg", { op: "message", to: "sub_1", message: "and more" }, undefined, undefined, h.ctx);
  expect(h.started.map(({ spec }) => [spec.name, spec.task])).toEqual([["One", "w"]]);
  await h.started[0].run(signal());
  expect(h.sent("events").filter(args => args.job_id === "sub_next")[0]).toMatchObject({ watcher_session_id: "sess-offload" });
});

test("continuing a plain job answers with what the hub said and follows nothing", async () => {
  const receipt = { job_id: "sub_next", continued: true, continued_job_id: "sub_old" };
  const h = await harness(hubPlacing([], name => name === "message" ? receipt : undefined));
  const sent = await h.tool("remote").execute("call-msg", { op: "message", to: "sub_old", message: "and more" }, undefined, undefined, h.ctx);
  expect(sent.content).toEqual([{ type: "text", text: JSON.stringify(receipt) }]);
  expect([h.started.length, h.sent("events").length, h.entries.length]).toEqual([0, 0, 0]);
});

test("a repeat of a moved call names the agents that have finished", async () => {
  const h = await harness(hubPlacing([there(1), there(2), there(3)], (name, args) => name === "events" ? { job_id: args.job_id, ...page("done") }
    : name === "result" ? { status: "done", report: "r" } : undefined));
  await h.task(batch());
  await h.started[0].run(signal());
  const { answer } = await h.task(batch());
  expect(answer.reason).toContain("Finished: One");
  expect(answer.reason).toContain("Still running: Two, Three");
  expect(h.sent("run")).toHaveLength(3);
});

test("a spawn with a parameter the hub cannot carry stays here", async () => {
  const h = await harness(hubPlacing([there()]));
  const work = (name: string, extra: object = {}) => ({ name, agent: "task", task: name, solutionSpace: "x", ...extra });
  const input = batch(work("Later", { priority: "high" }), work("Plain", { isolated: false, tools: [] }));
  const { answer } = await h.task(input);
  expect(h.sent("run").map(args => args.title)).toEqual(["Plain"]);
  expect(answer.input.tasks.map((item: any) => item.name)).toEqual(["Later"]);
});
