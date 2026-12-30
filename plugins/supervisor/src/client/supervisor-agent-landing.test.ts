import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// A landed job changes the user's branch, so its result must say what happened to it; and a synced
// spawn can take minutes, which must not be reported as a launch that did not happen.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-landing-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  process.env.SUPERVISOR_BOOTSTRAP = "0";
  for (const key of envKeys.slice(3)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify({ token: "conn-token" }));
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

const synced = { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } };
const reply = (id, out) => Response.json({ jsonrpc: "2.0", id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });

// `hub` answers one tool call; a hung reply lasts until the request is given up.
async function harness(hub) {
  const calls = [], hooks = new Map(), tools = {};
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "landing",
    registerCommand() {},
    registerTool: spec => { tools[spec.name] = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage() {}, appendEntry() {},
  };
  globalThis.fetch = async (url, options = {}) => {
    if (!new URL(url).pathname.endsWith("/mcp")) return Response.json({ deliveries: [] });
    const body = JSON.parse(options.body);
    const name = body.params?.name;
    calls.push({ name, args: body.params?.arguments ?? {} });
    const out = hub(name);
    if (out === "hang") return new Promise((_, reject) => {
      if (options.signal.aborted) return reject(options.signal.reason);
      options.signal.addEventListener("abort", () => reject(options.signal.reason), { once: true });
    });
    return reply(body.id, out);
  };
  supervisorAgent(pi);
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-landing", getEntries: () => [] },
    ui: { notify() {}, setWidget() {} },
  };
  await hooks.get("session_start")?.({}, ctx);
  const run = (params, signal, onUpdate) => tools.remote.execute("call", params, signal, onUpdate, ctx);
  return { calls, run, sent: name => calls.filter(call => call.name === name).map(call => call.args) };
}

test("a result says where the landing left the work", async () => {
  const work = async sync => {
    const h = await harness(() => ({ job_id: "sub_s", status: "done", report: "ok", sync: { base: "abc", branch: "supervisor/sub_s", ...sync } }));
    return (await h.run({ op: "result", to: "sub_s" })).content[0].text.split("\n\n").at(-1);
  };
  const landed = verified => ({ landed: true, landing: { state: "landed", commit: "0123456789abcdef", branch: "main", verified } });
  expect(await work(landed(true))).toBe("Its work landed as 01234567 on main (checks passed).");
  expect(await work(landed(false))).toBe("Its work landed as 01234567 on main (unverified: no check command).");
  expect(await work({ landed: false, landing: { state: "waiting", branch: "main", verified: false, reason: "the check failed with exit code 4" } }))
    .toStartWith("Its work waits on supervisor/sub_s because the check failed with exit code 4");
});

// Stands in for the clock: a request limit of a minute or more passes at once.
function fastTimeouts() {
  const asked = [], real = AbortSignal.timeout.bind(AbortSignal);
  const spy = spyOn(AbortSignal, "timeout").mockImplementation(ms => { asked.push(ms); return real(ms >= 60000 ? 30 : ms); });
  return { asked, restore: () => spy.mockRestore() };
}

test("a synced spawn waits ten minutes and then says the job may still start", async () => {
  const h = await harness(name => name === "capabilities" ? synced : "hang");
  const clock = fastTimeouts(), updates = [];
  try {
    const res = await h.run({ op: "spawn", message: "task", sync: true }, undefined, update => updates.push(update.content[0].text));
    expect(clock.asked).toContain(600000);
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain("may still start: find it with op jobs");
    expect(updates.join()).toContain("several minutes");
  } finally {
    clock.restore();
  }
});

test("a spawn without sync keeps its minute", async () => {
  const h = await harness(() => "hang");
  const clock = fastTimeouts(), updates = [];
  try {
    const res = await h.run({ op: "spawn", message: "task" }, undefined, update => updates.push(update));
    expect(clock.asked).toContain(60000);
    expect(clock.asked).not.toContain(600000);
    expect(res.content[0].text).not.toContain("may still start");
    expect(updates).toEqual([]);
  } finally {
    clock.restore();
  }
});

test("aborting a synced spawn gives it up at once and says the job may still start", async () => {
  const controller = new AbortController();
  const h = await harness(name => {
    if (name === "capabilities") return synced;
    setTimeout(() => controller.abort(), 0);
    return "hang";
  });
  const res = await h.run({ op: "spawn", message: "task", sync: true }, controller.signal);
  expect(res.isError).toBe(true);
  expect(res.content[0].text).toContain("may still start: find it with op jobs");
}, 2000);

test("work the job's agent did not repair is handed to this session with what to run", async () => {
  const landing = { state: "waiting", branch: "main", verified: false, tries: 2, handed: true, since: "feed123", reason: "after 2 repair tries: the check failed with exit code 4" };
  const h = await harness(() => ({ job_id: "sub_s", status: "done", report: "ok", sync: { base: "abc", branch: "supervisor/sub_s", landed: false, landing } }));
  const line = (await h.run({ op: "result", to: "sub_s" })).content[0].text.split("\n\n").at(-1);
  expect(line).toStartWith("Its work waits on supervisor/sub_s because after 2 repair tries: the check failed with exit code 4");
  expect(line).toContain("`git diff feed123..supervisor/sub_s`");
  expect(line).toContain("`git merge-tree --write-tree --merge-base=feed123 main supervisor/sub_s`");
  expect(line).toContain("ask the user");
});

test("a job that is being repaired says which try it is on", async () => {
  const sync = { phase: "repairing", base: "abc", landing: { state: "repairing", branch: "main", verified: false, tries: 2 } };
  const h = await harness(name => name === "capabilities" ? synced : { job_id: "sub_s", status: "running", sync });
  const res = await h.run({ op: "spawn", message: "task", sync: true });
  expect(res.content[0].text).toContain("(status running, repairing (try 2))");
});
