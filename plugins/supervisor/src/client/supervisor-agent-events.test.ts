import { test, expect } from "bun:test";
import { load, stubHub, useHome } from "./supervisor-agent-harness";

// Another plugin, an issue tracker for one, ties a job to its own records by these events, so what they say has to hold.
useHome("supervisor-events-");

const page = (status: string) => ({ stream_closed: status !== "running", has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [], status });

async function harness({ sync = undefined as object | undefined, status = "done", entries = [] as unknown[] } = {}) {
  const heard: any[] = [], starts: { spec: any; run: any }[] = [];
  let jobs = 0, state = status;
  const { calls } = stubHub(name => name === "run" || name === "message" ? { job_id: `sub_${++jobs}`, machine: "box-a", status: "running" }
    : name === "events" ? page(state)
    : name === "cancel" ? { canceled: true }
    : { job_id: "sub_1", status: state, report: "report", ...(sync ? { sync } : {}) });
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
  return { ...omp, calls, heard, starts, turn, state: (next: string) => { state = next; } };
}

const spawn = { op: "spawn", name: "Fix", machine: "box-a", message: "Work on kata#ab12." };
const told = { channel: "supervisor:job", agentId: "Fix", jobId: "sub_1", machine: "box-a" };
const base = { base: "abc", branch: "supervisor/sub_1" };

async function ended(options: Parameters<typeof harness>[0]) {
  const h = await harness(options);
  await h.run(spawn);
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
    [{ base: "abc", changed: false, extras: 1 }, { state: "waiting" }],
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

test("a canceled job is told as ended; one that outlives its session is not", async () => {
  for (const shutdown of [false, true]) {
    const h = await harness({ status: "running" });
    await h.run(spawn);
    const { done, controller } = h.turn(shutdown);
    await Bun.sleep(20);
    controller.abort();
    await done;
    expect(h.heard.filter(event => event.state === "ended")).toEqual(shutdown ? [] : [{ ...told, state: "ended", status: "canceled" }]);
  }
});

test("a job taken up again after a restart still has its task text", async () => {
  const first = await harness({ status: "running" });
  await first.run(spawn);
  const kept = first.entries.map((entry: any) => ({ type: "custom", ...entry }));
  const h = await harness({ status: "running", entries: kept });
  await Bun.sleep(20);
  expect(h.starts[0]?.spec.task).toBe(spawn.message);
});
