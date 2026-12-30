import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { chmodSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, symlinkSync, utimesSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";
// The shipped copy: only from there does `target add` find the spawn host it installs.
import shippedAgent from "../../extensions/supervisor-agent.js";

// The hub reads repos.json to decide what may leave the machine, so the command
// must name the repository the way the hub looks it up and lose nothing in the file.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "PATH", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_CALLER_TOKEN", "SUPERVISOR_REPOS_FILE", "SUPERVISOR_REMOTE_MACHINES_FILE"];
let oldEnv, home, homedirSpy, repo, reposFile;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = realpathSync(mkdtempSync(join(tmpdir(), "supervisor-repo-")));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  process.env.SUPERVISOR_BOOTSTRAP = "0";
  for (const key of envKeys.slice(4)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  connect({ token: "conn-token" });
  repo = join(home, "code", "project");
  mkdirSync(join(repo, "sub"), { recursive: true });
  git(repo, "init", "-q");
  reposFile = join(home, ".omp", "supervisor", "repos.json");
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

const connect = settings => writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify(settings));
const git = (cwd, ...args) => {
  const res = Bun.spawnSync(["git", "-c", "user.name=t", "-c", "user.email=t@example.test", ...args], { cwd, env: process.env });
  if (res.exitCode !== 0) throw new Error(res.stderr.toString());
};
const writeRepos = value => {
  mkdirSync(join(home, ".omp", "supervisor"), { recursive: true });
  writeFileSync(reposFile, typeof value === "string" ? value : JSON.stringify(value));
};
const readRepos = () => JSON.parse(readFileSync(reposFile, "utf8"));

function load(extension = supervisorAgent) {
  const tools = {}, hooks = new Map(), sent = [];
  let command;
  extension({
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "repo",
    registerCommand: (_name, spec) => { command = spec; },
    registerTool: spec => { tools[spec.name] = spec; },
    typebox: { Type: new Proxy({}, { get: (_target, kind) => (...args) => ({ kind, args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage: message => sent.push(message.content), appendEntry() {},
  });
  const ctx = {
    hasUI: true, cwd: join(repo, "sub"), isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-repo", getEntries: () => [] },
    ui: { notify() {}, setWidget() {} },
  };
  const run = async args => {
    await command.handler(args, ctx);
    return sent.at(-1);
  };
  return { run, tools, hooks, ctx, command: () => command };
}

test("on writes a private entry for the repository of the session's folder, off turns it off", async () => {
  const { run, command } = load();
  expect(await run("repo on")).toContain(`sync is on for ${repo}`);
  expect(readRepos()).toEqual({ [repo]: { enabled: true } });
  if (process.platform !== "win32") expect(statSync(reposFile).mode & 0o777).toBe(0o600);
  expect(await run("repo off")).toContain(`sync is off for ${repo}`);
  expect(readRepos()).toEqual({ [repo]: { enabled: false } });
  expect(command().getArgumentCompletions("repo ").map(item => item.value)).toEqual(["repo on", "repo off", "repo show", "repo offload"]);
});

test("a linked worktree and a symlinked folder share the repository's entry", async () => {
  git(repo, "commit", "-q", "--allow-empty", "-m", "c");
  git(repo, "worktree", "add", "-q", "--detach", join(home, "linked tree"));
  symlinkSync(repo, join(home, "link"), "junction");
  const { run } = load();
  await run("repo on ~/linked tree");
  expect(readRepos()).toEqual({ [repo]: { enabled: true } });
  await run(`repo off ${join(home, "link", "sub")}`);
  expect(readRepos()).toEqual({ [repo]: { enabled: false } });
});

test("other repositories, other keys and the entry's own spelling survive", async () => {
  const other = { enabled: true, future: [1] };
  writeRepos({ "/elsewhere": other, "~/code/project/": { enabled: false, setup: "make deps", note: null } });
  const { run } = load();
  await run("repo on");
  expect(readRepos()).toEqual({ "/elsewhere": other, "~/code/project/": { enabled: true, setup: "make deps", note: null } });
});

test("a file that cannot be read as entries is reported and left as it is", async () => {
  const { run } = load();
  for (const text of ["{ not json", "[1]", JSON.stringify({ [repo]: true }), JSON.stringify({ [repo]: {}, "~/code/project": {} })]) {
    writeRepos(text);
    for (const verb of ["on", "off", "show"]) {
      expect(await run(`repo ${verb}`)).toContain(reposFile);
      expect(readFileSync(reposFile, "utf8")).toBe(text);
    }
  }
});

test("show gives the state and each command with the file it comes from", async () => {
  const committed = join(repo, ".omp-supervisor.json");
  writeFileSync(committed, JSON.stringify({ setup: "committed setup", check: { linux: "committed check" } }));
  const { run } = load();
  expect(await run("repo show")).toContain(`sync is off for ${repo}\nno entry in ${reposFile}`);
  expect(existsSync(reposFile)).toBe(false);
  writeRepos({ [repo]: { enabled: true, setup: "private setup" } });
  const text = await run("repo show");
  expect(text).toContain(`sync is on for ${repo}`);
  expect(text).toContain(`setup: "private setup" (from ${reposFile})`);
  expect(text).toContain(`check: {"linux":"committed check"} (from ${committed})`);
});

test("a client of a hub on another machine cannot change or show the repo config", async () => {
  connect({ url: "https://hub.example.test", token: "conn-token" });
  const { run } = load();
  for (const verb of ["on", "off", "show"]) expect(await run(`repo ${verb}`)).toContain("hub's own machine");
  expect(existsSync(reposFile)).toBe(false);
});

test("sync.allow_large is offered by the remote tool and reaches the hub", async () => {
  const launches = [];
  globalThis.fetch = async (url, options = {}) => {
    if (!new URL(url).pathname.endsWith("/mcp")) return Response.json({ deliveries: [] });
    const body = JSON.parse(options.body);
    if (body.params.name === "run") launches.push(body.params.arguments);
    const out = body.params.name === "capabilities" ? { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } } : { job_id: "sub_s", status: "running" };
    return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });
  };
  const { tools, hooks, ctx } = load();
  await hooks.get("session_start")({}, ctx);
  // Optional(Union([Boolean(), Object(fields)])): a schema without the field would strip it.
  const [union] = tools.remote.parameters.args[0].sync.args;
  expect(union.args[0][1].args[0]).toHaveProperty("allow_large");
  await tools.remote.execute("call", { op: "spawn", message: "task", sync: { allow_large: true } }, undefined, undefined, ctx);
  expect(launches.map(args => args.sync)).toEqual([{ allow_large: true }]);
});

test("target add refuses the name the hub keeps for choosing a host", async () => {
  const machines = join(home, ".omp", "supervisor", "machines.json");
  const { run } = load(shippedAgent);
  expect(await run("target add auto box.example")).toContain("reserved");
  expect(existsSync(machines)).toBe(false);
});

test.skipIf(process.platform === "win32")("target add over an existing entry keeps its maxCommands, description and placing settings", async () => {
  // An ssh that runs the remote command here, so the probe and the install are real.
  const bin = join(home, "bin"), remote = join(home, "remote");
  mkdirSync(bin); mkdirSync(remote);
  writeFileSync(join(bin, "ssh"), `#!/bin/sh\nfor last; do :; done\nHOME='${remote}' exec sh -c "$last"\n`);
  chmodSync(join(bin, "ssh"), 0o755);
  process.env.PATH = `${bin}:${process.env.PATH}`;
  const machines = join(home, ".omp", "supervisor", "machines.json");
  mkdirSync(join(home, ".omp", "supervisor"), { recursive: true });
  writeFileSync(machines, JSON.stringify({ box: { sshHost: "old", description: "build box", maxCommands: 5, limits: { agents: 4 }, group: "rack", tags: ["gpu"], via: "bastion" } }));
  globalThis.fetch = async () => Response.json({ jsonrpc: "2.0", id: 1, result: { content: [{ type: "text", text: "{\"machines\":[{\"id\":\"box\"}]}" }] } });
  const { run } = load(shippedAgent);
  expect(await run("target add box box.example")).toContain(`replaced box in ${machines}`);
  expect(JSON.parse(readFileSync(machines, "utf8")).box).toMatchObject({ sshHost: "box.example", description: "build box", maxCommands: 5, limits: { agents: 4 }, group: "rack", tags: ["gpu"], via: "bastion" });
}, 30000);

test("on waits while the hub rewrites the file, and takes over a lock a killed writer left", async () => {
  writeRepos({ "/elsewhere": { enabled: true } });
  const { run } = load();
  writeFileSync(`${reposFile}.lock`, "");
  const pending = run("repo on");
  await Bun.sleep(200);
  expect(readRepos()).toEqual({ "/elsewhere": { enabled: true } });
  // What the hub wrote while it held the lock survives.
  writeRepos({ "/elsewhere": { enabled: true, check: "make" } });
  rmSync(`${reposFile}.lock`);
  expect(await pending).toContain(`sync is on for ${repo}`);
  expect(readRepos()).toEqual({ "/elsewhere": { enabled: true, check: "make" }, [repo]: { enabled: true } });
  expect(existsSync(`${reposFile}.lock`)).toBe(false);

  writeFileSync(`${reposFile}.lock`, "");
  const old = new Date(Date.now() - 60000);
  utimesSync(`${reposFile}.lock`, old, old);
  await run("repo off");
  expect(readRepos()[repo]).toEqual({ enabled: false });
  expect(existsSync(`${reposFile}.lock`)).toBe(false);
});

test("a stale lock is left to whoever is already taking it over", async () => {
  writeRepos({});
  const { run } = load();
  writeFileSync(`${reposFile}.lock`, "");
  writeFileSync(`${reposFile}.lock.break`, "");
  const old = new Date(Date.now() - 60000);
  utimesSync(`${reposFile}.lock`, old, old);
  const pending = run("repo on");
  await Bun.sleep(200);
  expect(readRepos()).toEqual({});
  rmSync(`${reposFile}.lock.break`);
  expect(await pending).toContain(`sync is on for ${repo}`);
});

test.skipIf(process.platform === "win32")("a linked file stays a link and keeps its mode when it is rewritten", async () => {
  const real = join(home, "dotfiles", "repos.json");
  mkdirSync(join(home, "dotfiles"), { recursive: true });
  mkdirSync(join(home, ".omp", "supervisor"), { recursive: true });
  writeFileSync(real, "{}");
  chmodSync(real, 0o640);
  symlinkSync(real, reposFile);
  const { run } = load();
  await run("repo on");
  expect(lstatSync(reposFile).isSymbolicLink()).toBe(true);
  expect(JSON.parse(readFileSync(real, "utf8"))).toEqual({ [repo]: { enabled: true } });
  expect(statSync(real).mode & 0o777).toBe(0o640);
  // Also while what it links to is not there yet.
  rmSync(real);
  await run("repo on");
  expect(lstatSync(reposFile).isSymbolicLink()).toBe(true);
  expect(statSync(real).mode & 0o777).toBe(0o600);
});
