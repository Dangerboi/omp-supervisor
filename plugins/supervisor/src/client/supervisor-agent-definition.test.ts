import { test, expect, mock, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// A synced job run "as an agent" must get the definition `task` would pick in this
// session, with this session's model roles, not the host's.
const roles: Record<string, string> = { "@smol": "acme/small:low", "@gone": "acme/missing" };
type Definition = { name: string; source: string; systemPrompt: string; tools?: string[]; model?: string[] };
const projects = new Map<string, Definition[]>();
const userAgents = [
  { name: "helper", source: "user", systemPrompt: "user helper", tools: ["read", "yield", "bash"], model: ["@smol"], thinkingLevel: "high" },
  { name: "lost", source: "user", systemPrompt: "x", model: ["@gone"] },
  { name: "needy", source: "user", systemPrompt: "x", mcp: ["docs"], skills: [] },
  { name: "huge", source: "user", systemPrompt: "é".repeat(128 * 1024 + 1) },
];
const bundled = [{ name: "scout", source: "bundled", systemPrompt: "bundled scout", tools: ["read", "grep"], spawns: ["helper"], output: { properties: {} } }];

// omp is not installed beside the plugin, so these stand in for the three modules it loads from it.
mock.module("@oh-my-pi/pi-coding-agent/task/discovery", () => ({
  discoverAgents: async (cwd: string) => ({ agents: [...(projects.get(cwd) ?? []), ...userAgents, ...bundled] }),
}));
mock.module("@oh-my-pi/pi-coding-agent/config/model-resolver", () => ({
  extractExplicitThinkingSelector: (value: string) => value.split(":")[1],
  formatModelStringWithRouting: (model: { provider: string; id: string }) => `${model.provider}/${model.id}`,
  resolveAgentModelSelection: ({ settingsOverride, agentModel, activeModelPattern }: { settingsOverride?: string; agentModel?: string[]; activeModelPattern: string }) => {
    const patterns = (settingsOverride ? [settingsOverride] : agentModel ?? []).map(entry => roles[entry] ?? entry);
    return { patterns: patterns.length ? patterns : [activeModelPattern] };
  },
}));
mock.module("@oh-my-pi/pi-coding-agent/task/settings", () => ({
  cfgTaskDisabledAgents: { get: () => [] },
  cfgTaskAgentModelOverrides: { get: () => ({}) },
}));

const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN"];
let oldEnv: Record<string, string | undefined>, home: string, homedirSpy: { mockRestore(): void };
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-definition-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  process.env.SUPERVISOR_BOOTSTRAP = "0";
  for (const key of envKeys.slice(3)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify({ token: "conn-token" }));
  projects.clear();
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

async function harness(features: { sync_agent?: boolean } = { sync_agent: true }) {
  const capabilities = { allowed: true, ready: true, sync: true, ...features };
  const sent: { model?: string; sync: { agent: Record<string, unknown> } }[] = [], hooks = new Map(), tools = new Map();
  const pi = {
    on: (event: string, fn: unknown) => hooks.set(event, fn), getSessionName: () => "definition", registerCommand() {},
    registerTool: (spec: { name: string }) => { tools.set(spec.name, spec); },
    typebox: { Type: new Proxy({}, { get: () => (...args: unknown[]) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { VERSION: "19.0.0", Settings: { instance: {} }, settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage() {}, appendEntry() {},
  };
  globalThis.fetch = (async (url: string, options: RequestInit = {}) => {
    if (!new URL(url).pathname.endsWith("/mcp")) return Response.json({ deliveries: [] });
    const body = JSON.parse(String(options.body));
    const name = body.params?.name;
    if (name === "run") sent.push(body.params.arguments);
    const out = name === "capabilities" ? { protocolVersion: 1, operations: { run: capabilities } }
      : name === "events" ? { job_id: "sub_a", status: "running", stream_closed: true, has_more: false, reset: false, from_cursor: 0, next_cursor: 0, events: [] }
      : { job_id: "sub_a", status: "running", sync: { phase: "preparing" } };
    return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });
  }) as unknown as typeof fetch;
  supervisorAgent(pi);
  const ctx = {
    hasUI: true, cwd: "/repo", isIdle: () => true,
    models: {
      current: () => ({ provider: "acme", id: "session" }),
      resolve: (pattern: string) => {
        const [provider, id] = pattern.split(":")[0].split("/");
        return id === "missing" ? undefined : { provider, id };
      },
    },
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-definition", getEntries: () => [] },
    ui: { notify() {}, setWidget() {} },
  };
  await hooks.get("session_start")?.({}, ctx);
  const run = (params: Record<string, unknown>) => tools.get("remote").execute("call", { op: "spawn", message: "task", ...params }, undefined, undefined, ctx);
  return { sent, run };
}

test("a user agent is sent with the tools a task child gets and its role resolved here", async () => {
  const h = await harness();
  const res = await h.run({ agent: "helper", sync: { from: "commit" } });
  expect(res.isError).toBeUndefined();
  expect(h.sent[0].sync).toEqual({
    from: "commit",
    agent: { name: "helper", system_prompt: "user helper", tools: ["read", "bash", "wait"], model: "acme/small", thinking: "low", spawns: [], source: "user", omp_version: "19.0.0" },
  });
  expect(h.sent[0]).not.toHaveProperty("model");
});

test("a project agent of the session's folder shadows the user's, also when another repo is sent", async () => {
  projects.set("/repo", [{ name: "helper", source: "project", systemPrompt: "project helper" }]);
  const h = await harness();
  await h.run({ agent: "helper", sync: true, cwd: "/elsewhere" });
  const { agent } = h.sent[0].sync;
  expect([agent.source, agent.system_prompt, agent.model, agent.tools]).toEqual(["project", "project helper", "acme/session", undefined]);
});

test("a bundled agent is sent, and what the job does not get is said", async () => {
  const h = await harness();
  const res = await h.run({ agent: "scout", sync: true });
  expect(h.sent[0].sync.agent).toMatchObject({ source: "bundled", tools: ["read", "grep", "task", "wait"], spawns: ["helper"] });
  expect(res.content[0].text).toContain("output schema");
});

test("model and thinking given on the call win over the definition", async () => {
  const h = await harness();
  await h.run({ agent: "helper", sync: true, model: "other/big:xhigh" });
  await h.run({ agent: "lost", sync: true, model: "other/big", thinking: "off" });
  await h.run({ agent: "helper", sync: true, thinking: "off" });
  expect(h.sent.map(args => [args.sync.agent.model, args.sync.agent.thinking])).toEqual([
    ["other/big:xhigh", "xhigh"], ["other/big", "off"], ["acme/small", "off"],
  ]);
});

test("an agent that cannot run remotely launches nothing and says why", async () => {
  const h = await harness();
  for (const [agent, expected] of [
    ["nobody", 'No agent is named "nobody". Found: helper, lost, needy, huge, scout.'],
    ["needy", "MCP servers (mcp: docs); a skill allowlist (skills)"],
    ["huge", "over the limit of 256 KB"],
    ["lost", "No model of this session matches acme/missing"],
  ]) {
    const res = await h.run({ agent, sync: true });
    expect(res.isError).toBe(true);
    expect(res.content[0].text).toContain(expected);
    expect(res.content[0].text).not.toContain("é");
  }
  expect(h.sent).toEqual([]);
});

test("a hub that does not confirm sync.agent gets no launch with an agent, and still one without", async () => {
  const h = await harness({});
  const res = await h.run({ agent: "helper", sync: true });
  expect(res.isError).toBe(true);
  expect(res.content[0].text).toContain("did not confirm sync.agent");
  expect(h.sent).toEqual([]);
  await h.run({ sync: true });
  expect(h.sent).toHaveLength(1);
});

test("agent without sync is refused", async () => {
  const h = await harness();
  const res = await h.run({ agent: "helper" });
  expect(res.isError).toBe(true);
  expect(res.content[0].text).toContain("together with sync");
  expect(h.sent).toEqual([]);
});

test("without agent nothing is added to sync", async () => {
  const h = await harness();
  await h.run({ sync: true });
  expect(h.sent[0].sync).toEqual({});
});
