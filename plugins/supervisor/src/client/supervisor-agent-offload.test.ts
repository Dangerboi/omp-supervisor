import { test, expect, mock, beforeEach, afterEach, spyOn } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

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

const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN", "SUPERVISOR_REPOS_FILE", "OMP_SUPERVISOR_CHILD", "SUPERVISOR_REGISTRY_TOKEN"];
let oldEnv: Record<string, string | undefined>, home: string, repo: string, homedirSpy: { mockRestore(): void };
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-offload-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  process.env.SUPERVISOR_BOOTSTRAP = "0";
  for (const key of envKeys.slice(3)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  mkdirSync(join(home, ".omp", "supervisor"), { recursive: true });
  connect({ token: "conn-token" });
  repo = join(home, "repo");
  execFileSync("git", ["init", "-q", repo]);
  configure({ enabled: true });
  approvalMode = "yolo";
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

const connect = (settings: object) => writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify(settings));
const reposFile = () => join(home, ".omp", "supervisor", "repos.json");
const configure = (entry: object) => writeFileSync(reposFile(), JSON.stringify({ [repo]: entry }));

type Call = { name: string; args: Record<string, any> };
type Hub = (name: string, args: Record<string, any>, signal: AbortSignal) => unknown;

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
  const registered: any[] = [], calls: Call[] = [], hooks = new Map(), started: { spec: any; run: any; id: string }[] = [], sent: any[] = [];
  const pi = {
    on: (event: string, fn: unknown) => hooks.set(event, fn), getSessionName: () => "offload", registerCommand(name: string, spec: any) { hooks.set(`command:${name}`, spec.handler); },
    registerTool(tool: any) { registered.push(tool); }, typebox: { Type: new Proxy({}, { get: () => (...args: unknown[]) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { VERSION: "19.9.0", Settings: { instance: {} }, settings: { getGlobalSettings: () => settings, getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage: (message: unknown) => sent.push(message), appendEntry: (customType: string, data: unknown) => entries.push({ type: "custom", customType, data }),
  };
  globalThis.fetch = (async (url: string, options: RequestInit = {}) => {
    const { pathname } = new URL(url);
    if (!pathname.endsWith("/mcp")) return Response.json(api ? api(pathname, options.body ? JSON.parse(String(options.body)) : undefined) : { deliveries: [] });
    const body = JSON.parse(String(options.body));
    const name = body.params?.name, args = body.params?.arguments ?? {};
    calls.push({ name, args });
    const out: any = await Promise.race([hub(name, args, options.signal!), new Promise((_, reject) => options.signal!.addEventListener("abort", () => reject(options.signal!.reason)))]);
    if (out?.isError) return Response.json({ jsonrpc: "2.0", id: body.id, result: { isError: true, content: [{ type: "text", text: out.isError }] } });
    return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });
  }) as unknown as typeof fetch;
  supervisorAgent(pi);
  const ctx: any = {
    hasUI: true, cwd: repo, isIdle: () => true, agent: { kind: "main", id: "Main" },
    models: { current: () => ({ provider: "acme", id: "session" }), resolve: (pattern: string) => ({ provider: pattern.split("/")[0], id: pattern.split("/")[1] }) },
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-offload", getEntries: () => entries, ensureOnDisk: async () => {} },
    ui: { notify() {}, setWidget() {} },
    startAgent: async (spec: any, run: any) => { const id = spec.name; started.push({ spec, run, id }); return { id }; },
    ...context,
  };
  await hooks.get("session_start")?.({}, ctx);
  let n = 0;
  const task = async (input: any) => {
    const id = `call-${++n}`;
    const answer = await hooks.get("tool_call")({ toolName: "task", toolCallId: id, input }, ctx);
    return { id, answer };
  };
  return { calls, hooks, started, ctx, entries, task, tool: (name: string) => registered.find(tool => tool.name === name), sent: (name: string) => calls.filter(call => call.name === name).map(call => call.args) };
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
    ["on request", () => configure({ enabled: true, offload: "on_request" })],
    ["work waits on its branch", () => configure({ enabled: true, land: "branch" })],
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

test("a launch the hub refuses leaves the spawn in the call", async () => {
  const h = await harness(hubPlacing([there(1), there(2), there(3)], (name, args) => name === "run" && args.title === "Two" ? { refused: true } : undefined));
  const { answer } = await h.task(batch());
  expect(answer.input.tasks.map((item: any) => item.name)).toEqual(["Two"]);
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
    expect({ at, place: h.sent("place").length, run: h.sent("run").length, started: h.started.length })
      .toEqual({ at, place: at === "definition" ? 0 : 1, run: at === "run" ? 1 : 0, started: 0 });
    expect(h.sent("cancel").map(args => args.idempotency_key)).toEqual(h.sent("run").map(args => args.idempotency_key));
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
    : args.ask_hosts ? Bun.sleep(3400).then(() => ({ spawns: [there()] })) : { spawns: [here], ask_hosts: true }));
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
      await h.hooks.get("command:supervisor")(args, { ...h.ctx, hasUI: false });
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
