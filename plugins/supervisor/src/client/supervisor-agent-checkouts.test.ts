import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// A removal deletes a checkout on another machine: it must carry who asked, and a hub that cannot
// do it must say so instead of looking like it did.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-checkouts-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  process.env.SUPERVISOR_BOOTSTRAP = "0";
  for (const key of envKeys.slice(3)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), "{}");
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

const events = (status, extra = {}) => ({ job_id: "sub_s", status, stream_closed: true, has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [], ...extra });

// `hub` answers one tool call: a value is the tool's reply, undefined is a hub without that tool.
async function harness(hub, { hook = false, agent, native = false } = {}) {
  const calls = [], hooks = new Map(), tools = {}, jobs = [], messages = [];
  let command;
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "checkouts",
    registerCommand: (_name, spec) => { command = spec; },
    registerTool: spec => { tools[spec.name] = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: native ? "remote" : "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage: message => messages.push(message.content), appendEntry() {},
  };
  globalThis.fetch = async (url, options = {}) => {
    if (!new URL(url).pathname.endsWith("/mcp")) return Response.json({ deliveries: [] });
    const body = JSON.parse(options.body);
    const name = body.params?.name;
    calls.push({ name, args: body.params?.arguments ?? {} });
    const out = hub(name, body.params?.arguments);
    if (out === undefined) return Response.json({ jsonrpc: "2.0", id: body.id, error: { code: -32602, message: `tool '${name}' not found: tool not found` } });
    return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });
  };
  supervisorAgent(pi);
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-c", getEntries: () => [] },
    ui: { notify() {}, setWidget() {} },
    ...(hook ? { asyncJobs: { register: (_label, run) => jobs.push(run) } } : {}),
    ...(agent ? { startAgent: agent } : {}),
  };
  await hooks.get("session_start")?.({}, ctx);
  const run = params => tools.remote.execute("call", params, undefined, undefined, ctx);
  const slash = async args => { await command.handler(args, ctx); return messages.at(-1); };
  return { calls, jobs, run, slash, command: () => command, sent: name => calls.filter(call => call.name === name).map(call => call.args) };
}

const listing = {
  checkouts: [
    { host: "boxone", job_id: "sub_due", repo: "/src/app", bytes: 3 * 1024 * 1024, age: "200h5m0s", removes_at: "2027-01-05T10:00:00Z" },
    { host: "boxone", job_id: "sub_busy", repo: "/src/app", bytes: 512, age: "3m0s", stays: "the job is still running working" },
    { host: "boxone", job_id: "sub_now", repo: "/src/lib", bytes: 2048, age: "26h0m0s", removes_at: "the next run" },
    { host: "gone", error: "ssh: connect to host gone port 22:\nNo route to host" },
    { host: "boxtwo", job_id: "sub_later", checkout_id: "sub_first", repo: "/src/app", bytes: null, age: "3m0s", stays: "kept" },
  ],
  count: 5,
};

test("remote checkouts returns the hub's list and sends no arguments", async () => {
  const h = await harness(name => name === "checkouts" ? listing : {});
  const res = await h.run({ op: "checkouts" });
  expect(res.isError).toBeUndefined();
  expect(JSON.parse(res.content[0].text)).toEqual(listing);
  await h.run({ op: "checkouts", action: "list" });
  expect(h.sent("checkouts")).toEqual([{}, {}]);
});

test("the command prints one row per checkout and keeps an unreachable host visible", async () => {
  const h = await harness(name => name === "checkouts" ? listing : {});
  const lines = (await h.slash("checkouts")).split("\n").map(line => line.split(/ {2,}/));
  expect(lines[5]).toEqual(["boxtwo", "sub_later (folder sub_first)", "/src/app", "not measured", "3m00s", "stays: kept"]);
  expect(lines.slice(0, 5)).toEqual([
    ["HOST", "JOB", "REPO", "SIZE", "AGE", "REMOVAL"],
    ["boxone", "sub_due", "/src/app", "3.0 MiB", "8d", "goes 2027-01-05T10:00:00Z"],
    ["boxone", "sub_busy", "/src/app", "512 B", "3m00s", "stays: the job is still running working"],
    ["boxone", "sub_now", "/src/lib", "2.0 KiB", "26h00m", "goes at the next run"],
    ["gone", "not listed: ssh: connect to host gone port 22: No route to host"],
  ]);
});

test("remote remove names the job and proves the caller like cancel does", async () => {
  const h = await harness(name => name === "checkouts" ? { job_id: "sub_s", host: "boxone", removed: true } : {});
  const res = await h.run({ op: "checkouts", action: "remove", to: "sub_s" });
  expect(res.isError).toBeUndefined();
  await h.run({ op: "cancel", to: "sub_s" });
  const [cancel] = h.sent("cancel");
  const { job_id, ...proof } = cancel;
  expect(Object.keys(proof)).not.toHaveLength(0);
  expect(h.sent("checkouts")).toEqual([{ remove: job_id, ...proof }]);
});

test("an unclear checkouts call removes and lists nothing", async () => {
  const h = await harness(() => ({ removed: true }));
  for (const params of [{ op: "checkouts", action: "remove" }, { op: "checkouts", action: "remove", to: "agt_1" }, { op: "checkouts", to: "sub_s" }, { op: "checkouts", action: "cancel", to: "sub_s" }]) {
    const res = await h.run(params);
    expect(res.isError).toBe(true);
  }
  for (const args of ["checkouts rm", "checkouts rm sub_s sub_t", "checkouts remove sub_s"]) {
    expect(await h.slash(args)).toStartWith("Usage:");
  }
  expect(h.sent("checkouts")).toEqual([]);
});

test("the command removes the job the user typed", async () => {
  const h = await harness(name => name === "checkouts" ? { job_id: "sub_s", host: "boxone", removed: true } : {});
  expect(await h.slash("checkouts rm sub_s")).toBe("Removed the checkout of job sub_s from boxone.");
  expect(h.sent("checkouts")).toEqual([{ remove: "sub_s" }]);
  expect(h.command().getArgumentCompletions("checkouts").map(item => item.value)).toEqual(["checkouts", "checkouts rm"]);
});

test("a hub without the checkouts tool is named as too old", async () => {
  const h = await harness(name => name === "checkouts" ? undefined : {});
  const listed = await h.run({ op: "checkouts" });
  const removed = await h.run({ op: "checkouts", action: "remove", to: "sub_s" });
  for (const res of [listed, removed]) {
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain("newer than 0.13.0");
  }
  expect(await h.slash("checkouts")).toContain("newer than 0.13.0");
  expect(await h.slash("checkouts rm sub_s")).toContain("newer than 0.13.0");
});

const reconnecting = { phase: "reconnecting", attempts: 3, last_error: "ssh: connection\nreset" };
const reconnectingLine = "reconnecting (attempts: 3, last error: ssh: connection reset)";

for (const [sync, line] of [[reconnecting, reconnectingLine], [{ phase: "setup" }, "setup"]]) {
  const hub = name => name === "capabilities" ? { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } }
    : name === "events" ? events("running", { sync })
    : { job_id: "sub_s", status: "running", sync };

  test(`a followed job shows the ${sync.phase} phase in its receipt, progress and transcript`, async () => {
    const h = await harness(hub, { hook: true });
    const receipt = await h.run({ op: "spawn", message: "task", sync: true });
    expect(receipt.content[0].text).toContain(`(status running, ${line})`);
    const abort = new AbortController(), progress = [];
    await h.jobs[0]({ signal: abort.signal, isShutdown: () => true, reportProgress: text => { progress.push(text); abort.abort(); } });
    expect(progress[0]).toStartWith(`${line}, `);
    expect((await h.slash("transcript sub_s")).split("\n")[0]).toEndWith(`: ${line}`);
  });

  test(`a job running as a subagent shows the ${sync.phase} phase as its activity`, async () => {
    const abort = new AbortController(), activity = [];
    let ran;
    const h = await harness(hub, {
      agent: async (_spec, run) => {
        ran = run({ signal: abort.signal, isShutdown: () => true, append() {}, setActivity: text => { activity.push(text); abort.abort(); } }).catch(() => {});
        return { id: "agent-1" };
      },
    });
    await h.run({ op: "spawn", message: "task", sync: true });
    await ran;
    expect(activity).toEqual([line]);
  });
}

test("the jobs list of a native tracker shows the sync state of each hub row", async () => {
  const rows = [
    { job_id: "sub_r", status: "running", sync: reconnecting },
    { job_id: "sub_u", status: "running", sync: { phase: "setup" } },
    { job_id: "sub_g", status: "done", sync: { removed: "2027-01-05T10:00:00Z" } },
    { job_id: "sub_k", status: "done", sync: { kept: "the source repository\nis gone" } },
  ].map(row => ({ ...row, parent_session_id: "sess-c" }));
  const h = await harness(name => name === "jobs" ? { jobs: rows, total: rows.length } : {}, { native: true });
  const text = await h.slash("jobs");
  expect(text.split("\n").slice(1, 5)).toEqual([
    `- sub_r: running, ${reconnectingLine}`,
    "- sub_u: running, setup",
    "- sub_g: done, checkout removed 2027-01-05T10:00:00Z",
    "- sub_k: done, checkout kept: the source repository is gone",
  ]);
});

test("a finished job shows what became of its checkout once a later read reports it", async () => {
  for (const [sync, note] of [
    [{ removed: "2027-01-05T10:00:00Z" }, "checkout removed 2027-01-05T10:00:00Z"],
    [{ kept: "the source repository is gone" }, "checkout kept: the source repository is gone"],
  ]) {
    const h = await harness(name => name === "capabilities" ? { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } }
      : name === "events" ? events("done")
      : name === "status" ? { job_id: "sub_s", status: "done", sync }
      : name === "result" ? { job_id: "sub_s", status: "done", report: "r" }
      : { job_id: "sub_s", status: "running" }, { hook: true });
    await h.run({ op: "spawn", message: "task", sync: true });
    await h.jobs[0]({ signal: new AbortController().signal, isShutdown: () => false, reportProgress() {} });
    expect(await h.slash("jobs")).not.toContain("checkout");
    await h.run({ op: "status", to: "sub_s" });
    expect(await h.slash("jobs")).toContain(`: done, ${note}`);
  }
});
