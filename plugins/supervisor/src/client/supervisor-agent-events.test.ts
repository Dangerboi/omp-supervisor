import { test, expect } from "bun:test";
import { load, stubHub, useHome } from "./supervisor-agent-harness";

// Another plugin, an issue tracker for one, ties a job to its own records by these events, so what they say has to hold.
useHome("supervisor-events-");

const page = (status: string) => ({ stream_closed: status !== "running", has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [], status });

async function harness({ sync = undefined as object | undefined, status = "done", entries = [] as unknown[], result = undefined as (() => unknown) | undefined, cancel = { canceled: true } as object } = {}) {
  const heard: any[] = [], starts: { spec: any; run: any }[] = [];
  let jobs = 0, state = status;
  const hub = (name: string) => (name === "run" || name === "message" ? { job_id: `sub_${++jobs}`, machine: "box-a", status: "running" }
    : name === "events" ? { ...page(state), ...(sync ? { sync } : {}) }
    : name === "cancel" ? cancel
    : result?.() ?? { job_id: "sub_1", status: state, report: "report", ...(sync ? { sync } : {}) });
  const { calls } = stubHub(name => hub(name));
  const omp = load({
    sessionId: "sess-events", entries,
    pi: { events: { emit: (channel: string, data: object) => heard.push({ channel, ...data }), on: () => () => {} } },
    context: { startAgent: async (spec: any, run: any) => { starts.push({ spec, run }); return { id: spec.name }; } },
  });
  await omp.start();
  const turn = (shutdown = false, controller = new AbortController()) => {
    const done = starts.at(-1)!.run({ id: starts.at(-1)!.spec.name, signal: controller.signal, isShutdown: () => shutdown, append() {}, setActivity() {} })
      .then((text: string) => { heard.push("turn over"); return text; }, () => { heard.push("turn over"); });
    return { done, controller };
  };
  // As omp does: the hook sees the call as written, the tool gets the user's secrets filled in.
  const spawnWith = async (seen: object, filled: object) => {
    await omp.hooks.get("tool_call")({ toolName: "remote", toolCallId: "call", input: { ...spawn, ...seen } }, omp.ctx);
    return omp.run({ ...spawn, ...filled });
  };
  const spawnFix = () => spawnWith({}, {});
  return { ...omp, spawnFix, spawnWith, calls, heard, starts, turn, state: (next: string) => { state = next; } };
}

const spawn = { op: "spawn", name: "Fix", machine: "box-a", message: "Work on kata#ab12." };
const told = { channel: "supervisor:job", agentId: "Fix", jobId: "sub_1", machine: "box-a" };
const base = { base: "abc", branch: "supervisor/sub_1" };

async function ended(options: Parameters<typeof harness>[0]) {
  const h = await harness(options);
  await h.spawnFix();
  const { done, controller } = h.turn();
  while (!h.heard.some(event => event.state === "ended")) await Bun.sleep(2);
  // The turn holds its result until the lead's session takes it.
  controller.abort();
  await done;
  return h;
}

test("a job started with remote carries its task text to omp and to other plugins", async () => {
  const h = await ended({});
  expect(h.starts[0].spec.task).toBe(spawn.message);
  expect(h.heard[0]).toEqual({ ...told, state: "started", task: spawn.message });
});

test("other plugins hear where the work went before the agent's turn is over", async () => {
  const cases: [object | undefined, object | undefined][] = [
    [undefined, undefined],
    [{ ...base, landed: true, landing: { state: "landed", commit: "0123456789abcdef", branch: "dev", verified: true } }, { state: "landed", commit: "0123456789abcdef", branch: "dev", verified: true }],
    [{ ...base, landed: true, landing: { state: "landed", apply: true } }, { state: "applied" }],
    [{ ...base, landed: false, landing: { state: "waiting", branch: "main", reason: "\"main\" is in \"protected\"" } }, { state: "waiting", branch: base.branch, reason: "\"main\" is in \"protected\"" }],
    [{ base: "abc", changed: false }, { state: "unchanged" }],
    [{ base: "abc", changed: false, extras: 1 }, { state: "waiting", extras: 1 }],
    [{ ...base, extras: 2, landed: true, landing: { state: "landed", commit: "0123", branch: "dev", verified: true, hooks_changed: true } }, { state: "landed", commit: "0123", branch: "dev", verified: false, extras: 2 }],
    [{ ...base, landed: false, landing: { state: "waiting", apply: true, reason: "a restart", partial: "Finish it with `git x`." } }, { state: "waiting", branch: base.branch, reason: "a restart", partial: "Finish it with `git x`." }],
    [{ base: "abc", unstarted: true }, { state: "unstarted" }],
    [{ ...base, error: "the fetch failed" }, { state: "waiting", branch: base.branch, reason: "the fetch failed" }],
  ];
  for (const [sync, work] of cases) {
    const h = await ended({ sync });
    const end = h.heard.findIndex(event => event.state === "ended");
    expect(h.heard[end]).toEqual({ ...told, state: "ended", status: "done", ...(work ? { work } : {}) });
    expect(h.heard.indexOf("turn over")).toBeGreaterThan(end);
    expect(h.heard.filter(event => event.state === "ended")).toHaveLength(1);
  }
});

const landed = { ...base, landed: true, landing: { state: "landed", commit: "0123", branch: "dev", verified: true } };

test("a result that cannot be read does not hide the landing", async () => {
  const h = await ended({ sync: landed, result: () => ({ rpc: { error: { code: -1, message: "busy" } } }) });
  expect(h.heard.find(event => event.state === "ended")).toMatchObject({ status: "done", work: { state: "landed", commit: "0123" } });
});

test("a cancel tells the end the job really had, once the hub has settled it", async () => {
  const cancel = async (settles: string, options: object, shutdown = false) => {
    const h = await harness({ status: "running", ...options });
    await h.spawnFix();
    const { done, controller } = h.turn(shutdown);
    while (!h.calls.some(call => call.name === "events")) await Bun.sleep(2);
    h.state(settles);
    controller.abort();
    await done;
    await Bun.sleep(50);
    return h.heard.filter(event => event.state === "ended");
  };
  expect(await cancel("canceled", {})).toEqual([{ ...told, state: "ended", status: "canceled" }]);
  expect(await cancel("done", { sync: landed, cancel: { canceled: false, reason: "too late to cancel" } }))
    .toEqual([{ ...told, state: "ended", status: "done", work: { state: "landed", commit: "0123", branch: "dev", verified: true } }]);
  expect(await cancel("running", { cancel: { rpc: { error: { code: -1, message: "busy" } } } })).toEqual([]);
  expect(await cancel("canceled", {}, true)).toEqual([]);
});

test("following a canceled job does not tell the hub that its work is still wanted", async () => {
  const h = await harness({ status: "running", cancel: { rpc: { error: { code: -1, message: "busy" } } } });
  await h.spawnFix();
  const { done, controller } = h.turn();
  while (!h.calls.some(call => call.name === "events")) await Bun.sleep(2);
  controller.abort();
  await done;
  const read = h.calls.filter(call => call.name === "events").length;
  while (!h.calls.some(call => call.name === "status")) await Bun.sleep(2);
  await Bun.sleep(20);
  expect(h.calls.filter(call => call.name === "events")).toHaveLength(read);
});

test("a session that closes during a cancel does not go on asking", async () => {
  const h = await harness({ status: "running" });
  await h.spawnFix();
  const { done, controller } = h.turn();
  while (!h.calls.some(call => call.name === "events")) await Bun.sleep(2);
  controller.abort();
  await h.hooks.get("session_shutdown")({}, h.ctx);
  await done;
  await Bun.sleep(20);
  expect(h.calls.some(call => call.name === "status")).toBe(false);
});

test("a secret filled into a spawn stays out of the journal, omp's agent and the event", async () => {
  for (const [seen, filled] of [
    [{ message: "$$TOKEN$$ is the password." }, { message: "hunter2 is the password." }],
    [{ message: "$$TOKEN$$ is the password.", name: undefined }, { message: "hunter2 is the password.", name: undefined }],
    [{ message: "Log in.", name: "$$TOKEN$$" }, { message: "Log in.", name: "hunter2" }],
  ]) {
    const h = await harness({ status: "running" });
    await h.spawnWith(seen, filled);
    h.turn();
    expect(JSON.stringify(h.calls.find(call => call.name === "run")!.args)).toContain(filled.message);
    expect(h.starts[0].spec.task).toBe(seen.message);
    expect(JSON.stringify([h.entries, h.heard, h.starts[0].spec])).not.toMatch(/hunter2/i);
  }
});

test("a job taken up again after a restart still has its task text", async () => {
  const first = await harness({ status: "running" });
  await first.spawnFix();
  const kept = first.entries.map((entry: any) => ({ type: "custom", ...entry }));
  const h = await harness({ status: "running", entries: kept });
  await Bun.sleep(20);
  expect(h.starts[0]?.spec.task).toBe(spawn.message);
});
