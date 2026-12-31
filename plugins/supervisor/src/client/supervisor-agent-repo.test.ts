import { test, expect, beforeEach, spyOn } from "bun:test";
import * as fs from "node:fs";
import { chmodSync, existsSync, lstatSync, mkdirSync, readFileSync, rmSync, statSync, symlinkSync, utimesSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { connect, home, load as loadPlugin, stubHub, useHome } from "./supervisor-agent-harness";
// The shipped copy: only from there does `target add` find the spawn host it installs.
import shippedAgent from "../../extensions/supervisor-agent.js";

// The hub reads repos.json to decide what may leave the machine, so the command
// must name the repository the way the hub looks it up and lose nothing in the file.
useHome("supervisor-repo-");
let repo, reposFile;
beforeEach(() => {
  repo = join(home, "code", "project");
  mkdirSync(join(repo, "sub"), { recursive: true });
  git(repo, "init", "-q");
  reposFile = join(home, ".omp", "supervisor", "repos.json");
});

const git = (cwd, ...args) => {
  const res = Bun.spawnSync(["git", "-c", "user.name=t", "-c", "user.email=t@example.test", ...args], { cwd, env: process.env });
  if (res.exitCode !== 0) throw new Error(res.stderr.toString());
};
const writeRepos = value => {
  mkdirSync(join(home, ".omp", "supervisor"), { recursive: true });
  writeFileSync(reposFile, typeof value === "string" ? value : JSON.stringify(value));
};
const readRepos = () => JSON.parse(readFileSync(reposFile, "utf8"));

function load(extension) {
  const omp = loadPlugin({ extension, sessionId: "sess-repo", cwd: join(repo, "sub") });
  return { run: omp.slash, tools: omp.tools, hooks: omp.hooks, ctx: omp.ctx, command: omp.command };
}

// Whether the extension's schema, as the stand-in Type kept it, takes `value`; a key it does not name is refused.
function accepts({ kind, args }, value) {
  const record = typeof value === "object" && value !== null && !Array.isArray(value);
  return {
    Object: () => record && Object.keys(value).every(key => key in args[0] && accepts(args[0][key], value[key]))
      && Object.entries(args[0]).every(([key, field]) => key in value || field.kind === "Optional"),
    Optional: () => accepts(args[0], value),
    Union: () => args[0].some(option => accepts(option, value)),
    Array: () => Array.isArray(value) && value.every(item => accepts(args[0], item)),
    Record: () => record && Object.values(value).every(item => accepts(args[1], item)),
    Literal: () => value === args[0],
    String: () => typeof value === "string",
    Number: () => typeof value === "number",
    Boolean: () => typeof value === "boolean",
    Unknown: () => true,
  }[kind]();
}

// The plugin looks at a lock it could not take before it tries again, so a second look means it found the
// lock held and waited.
async function waitedFor(lock) {
  const stat = spyOn(fs, "statSync");
  try {
    while (stat.mock.calls.filter(([file]) => file === lock).length < 2) await Bun.sleep(5);
  } finally {
    stat.mockRestore();
  }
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

test("an ovnfs checkout shares the entry of its folder, and a copy of its git directory does not", async () => {
  git(repo, "commit", "-q", "--allow-empty", "-m", "c");
  const checkout = join(home, "checkouts", "fix"), gitDir = join(home, "state", "fix"), bin = join(home, "bin");
  mkdirSync(join(home, "state"));
  mkdirSync(bin);
  git(repo, "clone", "-q", `--separate-git-dir=${gitDir}`, repo, checkout);
  git(checkout, "config", "ovnfs.checkout", "fix");
  fs.cpSync(gitDir, join(home, "copied"), { recursive: true });
  const listed = JSON.stringify({ checkouts: [{ name: "fix", path: checkout, source: repo }] });
  writeFileSync(join(bin, "ovnfs"), `#!/bin/sh\n[ "$*" = "--json ls" ] && echo '${listed}'\n`, { mode: 0o755 });
  const { PATH } = process.env;
  process.env.PATH = `${bin}:${PATH}`;
  try {
    const { run } = load();
    await run(`repo on ${checkout}`);
    expect(readRepos()).toEqual({ [repo]: { enabled: true } });
    await run(`repo off ${join(home, "copied")}`);
    expect(readRepos()).toEqual({ [repo]: { enabled: true } });
  } finally {
    process.env.PATH = PATH;
  }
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
  const { sent } = stubHub(name => name === "capabilities" ? { protocolVersion: 1, operations: { run: { allowed: true, ready: true, sync: true } } } : { job_id: "sub_s", status: "running" });
  const { tools, hooks, ctx } = load();
  await hooks.get("session_start")({}, ctx);
  // omp strips what the schema does not name before the tool runs.
  const spawn = { op: "spawn", message: "task", sync: { allow_large: true } };
  expect(accepts(tools.remote.parameters, spawn)).toBe(true);
  await tools.remote.execute("call", spawn, undefined, undefined, ctx);
  expect(sent("run").map(args => args.sync)).toEqual([{ allow_large: true }]);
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
  writeFileSync(machines, JSON.stringify({ box: { sshHost: "old", description: "build box", maxCommands: 5, limits: { agents: 4 }, group: "rack", tags: ["gpu"], via: "bastion", policy: { callers: ["me"] } } }));
  globalThis.fetch = async () => Response.json({ jsonrpc: "2.0", id: 1, result: { content: [{ type: "text", text: "{\"machines\":[{\"id\":\"box\"}]}" }] } });
  const { run } = load(shippedAgent);
  expect(await run("target add box box.example")).toContain(`replaced box in ${machines}`);
  expect(JSON.parse(readFileSync(machines, "utf8")).box).toMatchObject({ sshHost: "box.example", description: "build box", maxCommands: 5, limits: { agents: 4 }, group: "rack", tags: ["gpu"], via: "bastion", policy: { callers: ["me"] } });
}, 30000);

test("on waits while the hub rewrites the file, and takes over a lock a killed writer left", async () => {
  writeRepos({ "/elsewhere": { enabled: true } });
  const { run } = load();
  writeFileSync(`${reposFile}.lock`, "");
  const pending = run("repo on");
  await waitedFor(`${reposFile}.lock`);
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
  await waitedFor(`${reposFile}.lock`);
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
