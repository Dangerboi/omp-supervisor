// What the plugin's tests share: a home and environment of their own, a hub behind `fetch`, and as much
// of omp as the extension talks to.
import { afterEach, beforeEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// Everything the extension or its tests set; all but the first four start out unset.
const envKeys = [
  "HOME", "USERPROFILE", "PATH", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE",
  "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN", "SUPERVISOR_REGISTRY_TOKEN", "SUPERVISOR_REPOS_FILE", "SUPERVISOR_REMOTE_MACHINES_FILE", "OMP_SUPERVISOR_CHILD",
];

/** The home of the test that runs. */
export let home = "";

/** The session's connection file. Without a url it is on the hub's own machine. */
export const connect = (settings: object) => writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify(settings));

/** Gives every test of the calling file its own home, and puts environment and `fetch` back after it. */
export function useHome(prefix: string, connection: object = { token: "conn-token" }) {
  let env: Record<string, string | undefined>, fetch: typeof globalThis.fetch, homedir: { mockRestore(): void };
  beforeEach(() => {
    env = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
    fetch = globalThis.fetch;
    home = realpathSync(mkdtempSync(join(tmpdir(), prefix)));
    homedir = spyOn(os, "homedir").mockReturnValue(home);
    for (const key of envKeys.slice(3)) delete process.env[key];
    process.env.HOME = home;
    process.env.USERPROFILE = home;
    process.env.SUPERVISOR_BOOTSTRAP = "0";
    mkdirSync(join(home, ".omp", "agent"), { recursive: true });
    connect(connection);
  });
  afterEach(() => {
    globalThis.fetch = fetch;
    homedir.mockRestore();
    for (const key of envKeys) if (env[key] === undefined) delete process.env[key]; else process.env[key] = env[key];
    rmSync(home, { recursive: true, force: true });
  });
}

/** What a hub answers when a tool fails, and when it does not have the tool at all. */
export const toolError = (text: string) => ({ rpc: { result: { isError: true, content: [{ type: "text", text }] } } });
export const rpcError = (code: number, message: string) => ({ rpc: { error: { code, message } } });

export type Hub = (name: string, args: Record<string, any>, signal: AbortSignal) => unknown;
export type Call = { name: string; args: Record<string, any> };

/**
 * Puts `hub` behind `fetch`: its value, or what it resolves to, answers one tool call, unless the plugin
 * gives the request up first. `api` answers every other request.
 */
export function stubHub(hub: Hub, api: (path: string, body: unknown) => object = () => ({ deliveries: [] })) {
  const calls: Call[] = [];
  globalThis.fetch = (async (url: string, options: RequestInit = {}) => {
    const { pathname } = new URL(url);
    if (!pathname.endsWith("/mcp")) return Response.json(api(pathname, options.body ? JSON.parse(String(options.body)) : undefined));
    const body = JSON.parse(String(options.body));
    const name = body.params?.name, args = body.params?.arguments ?? {};
    calls.push({ name, args });
    const signal = options.signal!;
    const { promise, resolve, reject } = Promise.withResolvers<unknown>();
    if (signal?.aborted) reject(signal.reason);
    else {
      signal?.addEventListener("abort", () => reject(signal.reason), { once: true });
      new Promise(answer => answer(hub(name, args, signal))).then(resolve, reject);
    }
    // A failure made by `toolError` or `rpcError`, or the tool's own reply.
    const out = (await promise) as { rpc?: object } | undefined;
    return Response.json({ jsonrpc: "2.0", id: body.id, ...out?.rpc ?? { result: { content: [{ type: "text", text: JSON.stringify(out) }] } } });
  }) as unknown as typeof fetch;
  return { calls, sent: (name: string) => calls.filter(call => call.name === name).map(call => call.args) };
}

/** Loads the extension into a stand-in for omp; `pi` and `context` replace or add to what it offers. */
export function load({
  extension = supervisorAgent as (pi: object) => void, sessionId = "sess", cwd = "/test", settings = {} as object,
  pi: piExtra = {} as object, context = {} as object, entries = [] as unknown[],
} = {}) {
  const hooks = new Map<string, any>(), tools: Record<string, any> = {}, commands = new Map<string, any>(), messages: any[] = [];
  const session = { id: sessionId };
  extension({
    on: (event: string, fn: unknown) => hooks.set(event, fn),
    getSessionName: () => "test",
    registerCommand: (name: string, spec: unknown) => { commands.set(name, spec); },
    registerTool: (spec: { name: string }) => { tools[spec.name] = spec; },
    // Keeps what each schema was built from.
    typebox: { Type: new Proxy({}, { get: (_target, kind) => (...args: unknown[]) => ({ kind, args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => settings, getProjectSettings: () => ({}) } },
    sendUserMessage() {},
    sendMessage: (message: unknown) => messages.push(message),
    appendEntry: (customType: string, data: unknown) => entries.push({ type: "custom", customType, data }),
    ...piExtra,
  });
  const ctx: Record<string, unknown> = {
    hasUI: true, cwd, isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => session.id, getEntries: () => entries },
    ui: { notify() {}, setWidget() {} },
    ...context,
  };
  const command = () => [...commands.values()].at(-1);
  return {
    hooks, tools, commands, command, messages, entries, session, ctx,
    start: async () => { await hooks.get("session_start")?.({}, ctx); },
    run: (params: object, signal?: AbortSignal, onUpdate?: unknown) => tools.remote.execute("call", params, signal, onUpdate, ctx),
    /** Runs the slash command and returns what it said. */
    slash: async (args: string): Promise<string> => {
      await command().handler(args, ctx);
      return messages.at(-1).content;
    },
  };
}
