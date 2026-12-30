// What keeps a checkout safe on the host: one worker at a time, and nothing lost or left behind when a
// connection, a removal or a process listing fails.
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
const HOST = process.env.HOST_UNDER_TEST ?? path.join(import.meta.dir, "omp-rpc-host.mjs");
const GIT = Bun.which("git")!;
const dirs: string[] = [];
const children: ChildProcess[] = [];
const pidFiles: string[] = [];
afterEach(() => {
	for (const child of children.splice(0)) child.kill("SIGKILL");
	// Only ids this test's fakes wrote.
	for (const file of pidFiles.splice(0)) {
		if (!fs.existsSync(file)) continue;
		for (const pid of fs.readFileSync(file, "utf8").split("\n").map(Number)) if (pid > 1 && alive(pid)) process.kill(pid, "SIGKILL");
	}
	for (const dir of dirs.splice(0)) {
		spawnSync("chmod", ["-R", "u+rwX", dir]);
		fs.rmSync(dir, { recursive: true, force: true });
	}
});

const FAKE_OMP = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const home = process.env.HOME;
if (process.argv.includes("--version")) {
  setTimeout(() => console.log(process.env.BAD_VERSION ? "nonsense" : "omp/19.9.0"), Number(process.env.VERSION_DELAY_MS) || 0);
} else {
  fs.appendFileSync(path.join(home, "omps"), process.pid + "\\n");
  process.stdout.write('{"type":"ready"}\\n');
  require("readline").createInterface({ input: process.stdin }).on("line", line => {
    const command = JSON.parse(line);
    if (command.type === "flood") {
      for (let i = 0; i < 64; i++) process.stdout.write(JSON.stringify({ type: "message_update", text: "x".repeat(16384) }) + "\\n");
      process.stdout.write('{"type":"agent_end","messages":[]}\\n');
    }
    if (command.type === "background") {
      const child = cp.spawn("sleep", ["600"], { detached: true, stdio: "ignore" });
      child.unref();
      fs.appendFileSync(path.join(home, "background"), child.pid + "\\n");
    }
  }).on("close", () => process.exit(Number(process.env.OMP_EXIT) || 0));
}
`;

// The platform the launcher believes it is on, and a rename that fails once as a Windows scanner makes it.
const PRELOAD = `import fs from "node:fs";
import { syncBuiltinESMExports } from "node:module";
Object.defineProperty(process, "platform", { value: process.env.FAKE_PLATFORM });
const rename = fs.renameSync;
let failed = false;
fs.renameSync = (from, to) => {
  if (process.env.FAIL_RENAME && String(to).endsWith(process.env.FAIL_RENAME) && !failed) {
    failed = true;
    throw Object.assign(new Error("EPERM: held open"), { code: "EPERM" });
  }
  return rename(from, to);
};
syncBuiltinESMExports();
`;

// Start times are file times on Windows: a fixed base plus the clock ticks Linux knows.
const FAKE_POWERSHELL = `#!/bin/sh
case "$*" in
*Get-Process*)
  pid=$(echo "$*" | sed 's/.*-Id \\([0-9]*\\).*/\\1/')
  kill -0 "$pid" 2>/dev/null || exit 1
  echo $((133000000000000000 + $(awk '{print $22}' /proc/$pid/stat)));;
*)
  [ -e "$HOME/no-listing" ] && exit 1
  cat "$HOME/rows" 2>/dev/null;;
esac
exit 0
`;
const FAKE_PS = `#!/bin/sh
[ -e "$HOME/no-ps" ] && exit 1
case "$*" in
*-Eww*) [ -e "$HOME/no-listing" ] && exit 1; exec /bin/ps "$@";;
esac
exec /bin/ps "$@"
`;
const FAKE_CMD = `#!/bin/sh
c="$4"; c="\${c#\\"}"; c="\${c%\\"}"
exec sh -c "$c"
`;
// Holds the first \`git add\` until the test removes its flag.
const SLOW_GIT = `#!/bin/sh
case " $* " in
*" add -A "*) if mkdir "$HOME/adding" 2>/dev/null; then echo $$ >> "$HOME/gits"; while [ -e "$HOME/slow" ]; do sleep 0.05; done; fi;;
esac
exec ${GIT} "$@"
`;

function alive(pid: number) {
	try {
		return !fs.readFileSync(`/proc/${pid}/stat`, "utf8").includes(") Z ");
	} catch {
		return false;
	}
}

// Other processes only leave files behind, so there is no event to await. The fixed waits below are for
// things that must not happen, which nothing announces.
async function until<T>(what: string, ready: () => T | undefined | false): Promise<T> {
	for (let attempt = 0; attempt < 1000; attempt++) {
		const got = ready();
		if (got) return got;
		await Bun.sleep(10);
	}
	throw new Error(`timed out waiting for ${what}`);
}

function gitIn(cwd: string, ...args: string[]) {
	// spawnSync without a folder would run git in the developer's own repo.
	if (!cwd) throw new Error(`git ${args.join(" ")}: no folder to run in`);
	const env = {
		PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1",
		GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid",
	};
	const run = spawnSync(GIT, args, { cwd, encoding: "utf8", env });
	if (run.status !== 0) throw new Error(`git ${args.join(" ")}: ${run.stderr}`);
	return run.stdout.trim();
}

function newHost(extraEnv: Record<string, string> = {}, tools: Record<string, string> = {}) {
	const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-owner-")));
	dirs.push(home);
	pidFiles.push(path.join(home, "omps"), path.join(home, "background"), path.join(home, "gits"));
	const bin = path.join(home, "bin");
	fs.mkdirSync(bin);
	for (const [name, script] of Object.entries({ "fake-omp": FAKE_OMP, ...tools })) fs.writeFileSync(path.join(bin, name), script, { mode: 0o755 });
	fs.writeFileSync(path.join(home, "preload.mjs"), PRELOAD);
	const env: Record<string, string> = {
		PATH: `${bin}:${process.env.PATH}`, HOME: home, USERPROFILE: home, OMP_BIN: path.join(bin, "fake-omp"),
		...extraEnv.FAKE_PLATFORM ? { NODE_OPTIONS: `--import=${path.join(home, "preload.mjs")}` } : {},
		...extraEnv,
	};
	const root = path.join(home, ".omp", "supervisor-host");

	const source = path.join(home, "source");
	fs.mkdirSync(source);
	gitIn(source, "init", "-q", "-b", "main");
	fs.writeFileSync(path.join(source, "kept.txt"), "kept\n");
	gitIn(source, "add", "-A");
	gitIn(source, "commit", "-qm", "base");
	const base = gitIn(source, "rev-parse", "HEAD");
	gitIn(source, "update-ref", "refs/test/base", base);
	gitIn(source, "bundle", "create", path.join(home, "base.bundle"), "refs/test/base");
	const bundle = fs.readFileSync(path.join(home, "base.bundle"));

	const start = (request: object) => {
		const child = spawn("node", [HOST], { env });
		children.push(child);
		let out = "",
			err = "";
		child.stdout.on("data", chunk => (out += chunk));
		child.stderr.on("data", chunk => (err += chunk));
		child.stdin.on("error", () => {});
		child.stdin.write(`${JSON.stringify(request)}\n`);
		let code: number | null | undefined;
		const { promise: done, resolve } = Promise.withResolvers<number | null>();
		child.on("close", status => resolve((code = status)));
		return { child, done, code: () => code, out: () => out, err: () => err, send: (command: object) => child.stdin.write(`${JSON.stringify(command)}\n`) };
	};
	const op = async (request: object, bytes?: Buffer) => {
		const run = start({ job_id: "job", hub_id: "hub", ...request });
		run.child.stdin.end(bytes);
		await run.done;
		return JSON.parse(run.out().split("\n")[0] || `{"type":"none","stderr":${JSON.stringify(run.err())}}`);
	};
	const receiveRequest = (extra: object = {}) => ({ op: "sync_receive", repo_key: "repo", job_id: "job", hub_id: "hub", base, branch: "main", ...extra });
	const receive = async (extra: object = {}) => {
		const reply = await op(receiveRequest(extra), bundle);
		if (reply.type !== "sync_receive") throw new Error(JSON.stringify(reply));
		return reply;
	};
	const collect = () => op({ op: "sync_collect", repo_key: "repo", base });
	const launch = (fields: object = {}) => start({ cwd: path.join(root, "checkouts", "job"), max_time: "5m", job_id: "job", hub_id: "hub", ...fields });
	// A job whose checkout is only the folder and its marker.
	const bare = () => {
		fs.mkdirSync(path.join(root, "checkouts", "job"), { recursive: true });
		fs.mkdirSync(path.join(root, "jobs"), { recursive: true });
		fs.writeFileSync(path.join(root, "jobs", "job.json"), JSON.stringify({ hub_id: "hub", job_id: "job", repo_key: "repo" }));
	};
	const lines = (name: string) => (fs.existsSync(path.join(home, name)) ? fs.readFileSync(path.join(home, name), "utf8").split("\n").filter(Boolean) : []);
	const omps = () => lines("omps").map(Number);
	const started = () => until("omp", () => omps().length > 0);
	const background = () => until("the background process", () => Number(lines("background")[0]));
	// A transfer that has some of its bundle and waits for the rest.
	const transferStarted = async () => {
		const run = start(receiveRequest());
		run.child.stdin.write(bundle.subarray(0, 100));
		const tmp = path.join(root, "tmp");
		await until("the transfer", () => fs.existsSync(tmp) && fs.readdirSync(tmp).length > 0);
		return { run, tmp };
	};
	return { transferStarted, home, root, source, base, bundle, env, start, op, receive, receiveRequest, collect, launch, bare, omps, started, background };
}

test("a removal that fails halfway leaves nothing a collection would take for the job's work", async () => {
	const host = newHost();
	const { checkout } = await host.receive();
	fs.mkdirSync(path.join(checkout, "zz", "ro"), { recursive: true });
	fs.writeFileSync(path.join(checkout, "zz", "ro", "stuck"), "");
	fs.chmodSync(path.join(checkout, "zz", "ro"), 0o555);

	expect((await host.op({ op: "sync_remove" })).type).toBe("error");
	expect(await host.collect()).toMatchObject({ type: "error", code: "checkout_removed" });

	spawnSync("chmod", ["-R", "u+rwX", path.join(host.root, "checkouts")]);
	expect(await host.op({ op: "sync_remove" })).toMatchObject({ removed: true });
	expect(fs.readdirSync(path.join(host.root, "checkouts"))).toEqual([]);
});

test("output given up ends the launcher as a lost connection once the hub reads again", async () => {
	const host = newHost({ OMP_SUPERVISOR_STALL_MS: "200" });
	host.bare();
	const run = host.launch();
	await host.started();
	run.child.stdout.pause();
	run.send({ type: "flood" });
	await Bun.sleep(1000);
	run.child.stdout.resume();
	await until("the launcher to end with its input still open", () => run.code() !== undefined);
	expect(run.code()).toBe(255);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "finished" });
});

test("a second collection does not run beside the first", async () => {
	const host = newHost({}, { git: SLOW_GIT });
	fs.writeFileSync(path.join(host.home, "slow"), "");
	fs.mkdirSync(path.join(host.home, "adding"));
	await host.receive();
	fs.rmdirSync(path.join(host.home, "adding"));
	const first = host.start({ op: "sync_collect", job_id: "job", hub_id: "hub", repo_key: "repo", base: host.base });
	await until("the first collection", () => fs.existsSync(path.join(host.home, "gits")));
	expect(await host.collect()).toMatchObject({ type: "error", code: "busy" });
	fs.rmSync(path.join(host.home, "slow"));
	await first.done;
	expect(JSON.parse(first.out().split("\n")[0]).type).toBe("sync_collect");
});

test("a launch stops a collection that was left running in the checkout", async () => {
	const host = newHost({}, { git: SLOW_GIT });
	await host.receive();
	fs.rmSync(path.join(host.home, "adding"), { recursive: true, force: true });
	fs.writeFileSync(path.join(host.home, "slow"), "");
	const collector = host.start({ op: "sync_collect", job_id: "job", hub_id: "hub", repo_key: "repo", base: host.base });
	await until("the collection", () => fs.existsSync(path.join(host.home, "gits")));
	const git = Number(fs.readFileSync(path.join(host.home, "gits"), "utf8"));
	host.launch();
	await host.started();
	expect(alive(collector.child.pid!)).toBe(false);
	expect(alive(git)).toBe(false);
});

test("a checkout whose command still runs is not collected", async () => {
	const host = newHost();
	await host.receive();
	const run = host.start({ op: "exec", job_id: "job", hub_id: "hub", timeout_ms: 60000, command: "echo up; exec sleep 600" });
	await until("the command", () => run.out().includes("up"));
	expect(await host.collect()).toMatchObject({ type: "error", code: "busy" });
	run.child.stdin.end();
	await run.done;
	expect((await host.collect()).type).toBe("sync_collect");
});

test("commits that add up to nothing come back as an extra commit", async () => {
	const host = newHost();
	const { checkout } = await host.receive();
	fs.writeFileSync(path.join(checkout, "tried.txt"), "tried\n");
	gitIn(checkout, "add", "-A");
	gitIn(checkout, "commit", "-qm", "attempt");
	gitIn(checkout, "rm", "-q", "tried.txt");
	gitIn(checkout, "commit", "-qm", "revert the attempt");
	const head = gitIn(checkout, "rev-parse", "HEAD");
	const reply = await host.collect();
	expect(reply).toMatchObject({ changed: false, extras: [head] });
	expect(reply.bytes).toBeGreaterThan(0);
	expect(reply.warnings.join()).toContain("revert the attempt");
});

test("files that host git config hides, or git cannot read, keep the checkout", async () => {
	const host = newHost();
	fs.writeFileSync(path.join(host.home, ".gitconfig"), "[status]\n\tshowUntrackedFiles = no\n");
	const { checkout } = await host.receive();
	gitIn(checkout, "worktree", "add", "-q", "--detach", path.join(host.home, "other"));
	fs.writeFileSync(path.join(host.home, "other", "only-here.txt"), "x\n");
	expect(await host.collect()).toMatchObject({ only_here: true });

	const blind = newHost();
	const second = (await blind.receive()).checkout;
	fs.mkdirSync(path.join(second, "locked"));
	fs.writeFileSync(path.join(second, "locked", "f"), "x\n");
	fs.chmodSync(path.join(second, "locked"), 0o000);
	expect(await blind.collect()).toMatchObject({ only_here: true });
});

test("a list without sizes measures nothing", async () => {
	const host = newHost();
	await host.receive();
	const reply = await host.op({ op: "sync_list", sizes: false });
	expect(reply.checkouts[0].job_id).toBe("job");
	expect("bytes" in reply.checkouts[0]).toBe(false);
});

test("a launch whose connection dropped while it got ready starts no omp", async () => {
	const host = newHost({ VERSION_DELAY_MS: "500" });
	host.bare();
	const run = host.launch({ session_id_new: "picked-session" });
	run.child.stdin.end();
	await run.done;
	expect(host.omps()).toEqual([]);
});

test("the record of a launch is there while it is still getting ready", async () => {
	const host = newHost({ VERSION_DELAY_MS: "2000" });
	host.bare();
	host.launch({ session_id_new: "picked-session" });
	await Bun.sleep(700);
	expect(host.omps()).toEqual([]);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "running" });
});

test("a version that cannot be read refuses the launch instead of dropping the session id", async () => {
	const host = newHost({ BAD_VERSION: "1" });
	host.bare();
	const run = host.launch({ session_id_new: "picked-session" });
	await until("an answer", () => run.code() !== undefined || host.omps().length > 0);
	expect(host.omps()).toEqual([]);
	expect(run.err()).toContain("version of omp");
});

test("job_stop stops only the launch it names", async () => {
	const host = newHost();
	host.bare();
	host.launch({ launch_id: "a".repeat(32) });
	await host.started();
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "running", launch_id: "a".repeat(32) });
	expect(await host.op({ op: "job_stop", launch_id: "b".repeat(32) })).toMatchObject({
		stopped: false, owner: { op: "run", launch_id: "a".repeat(32) },
	});
	expect(alive(host.omps()[0])).toBe(true);
	expect(await host.op({ op: "job_stop", launch_id: "a".repeat(32) })).toMatchObject({ stopped: true, owner: null });
	expect(alive(host.omps()[0])).toBe(false);
});

test("omp's ready frame waits until the gateway is confirmed", async () => {
	const host = newHost();
	host.bare();
	const run = host.launch({ gateway: { port: 41234, token: "tok", providers: ["anthropic"] } });
	await host.started();
	await Bun.sleep(500);
	expect(run.out()).not.toContain("ready");
	fs.writeFileSync(path.join(host.root, "tmp", "launch-job", "routed"), "routed");
	await until("the ready frame", () => run.out().includes('"ready"'));
});

test("a removal clears what a killed transfer left", async () => {
	const host = newHost();
	const { run, tmp } = await host.transferStarted();
	run.child.kill("SIGKILL");
	await run.done;
	expect((await host.op({ op: "sync_remove" })).type).toBe("sync_remove");
	expect(fs.readdirSync(tmp)).toEqual([]);
});

test("a removal stops a transfer that is still running", async () => {
	const host = newHost();
	const { run } = await host.transferStarted();
	expect((await host.op({ op: "sync_remove" })).type).toBe("sync_remove");
	run.child.stdin.end(host.bundle.subarray(100));
	await run.done;
	expect(fs.existsSync(path.join(host.root, "checkouts", "job"))).toBe(false);
});

test("an ovnfs checkout that a failed open may have left is removed with the job", async () => {
	const ovnfs = `#!/bin/sh
case "$*" in
version) echo "ovnfs v0.13.8 go1.27";;
"--json ls") if [ -e "$HOME/ovnfs-open" ]; then printf '{"checkouts":[{"name":"%s","id":"one","source":"%s"}]}' $(cat "$HOME/ovnfs-open"); else echo '{"checkouts":[]}'; fi;;
"--json new "*) for last; do :; done; echo "$4 $last" > "$HOME/ovnfs-open"; : > "$HOME/rm-broken"; echo "the daemon stopped answering" >&2; exit 1;;
"rm "*) [ -e "$HOME/rm-broken" ] && exit 1; rm "$HOME/ovnfs-open";;
esac
`;
	const host = newHost({}, { ovnfs });
	const copy = path.join(host.home, "copy");
	gitIn(host.home, "clone", "-q", host.source, copy);
	const reply = await host.receive({ host_copy: copy });
	expect(reply.kind).toBe("git");
	fs.rmSync(path.join(host.home, "rm-broken"));
	expect(await host.op({ op: "sync_remove" })).toMatchObject({ removed: true });
	expect(fs.existsSync(path.join(host.home, "ovnfs-open"))).toBe(false);
});

const windows = { FAKE_PLATFORM: "win32" };
const windowsTools = { "powershell.exe": FAKE_POWERSHELL, "cmd.exe": FAKE_CMD };

test("on Windows a dead launcher's id claims only what started while it ran", async () => {
	const host = newHost(windows, windowsTools);
	host.bare();
	const run = host.launch();
	await host.started();
	const launcher = run.child.pid!;
	run.child.kill("SIGKILL");
	await run.done;
	const sleeper = () => {
		const child = spawn("sleep", ["600"], { stdio: "ignore" });
		children.push(child);
		return child.pid!;
	};
	const own = sleeper(), later = sleeper();
	const fileTime = (ms: number) => (BigInt(ms) + 11644473600000n) * 10000n;
	// An hour on, the launcher's id was some other program's, and that program started this one.
	fs.writeFileSync(path.join(host.home, "rows"), `${own} ${launcher} ${fileTime(Date.now())}\n${later} ${launcher} ${fileTime(Date.now() + 3_600_000)}\n`);
	await host.op({ op: "job_stop" });
	expect(alive(later)).toBe(true);
	expect(alive(own)).toBe(false);
});

test("on Windows a failed process listing is answered, and keeps omp's exit code", async () => {
	const host = newHost({ ...windows, OMP_EXIT: "7" }, windowsTools);
	host.bare();
	fs.writeFileSync(path.join(host.home, "no-listing"), "");
	const exec = host.start({ op: "exec", job_id: "job", hub_id: "hub", timeout_ms: 60000, command: "echo hi" });
	await exec.done;
	expect(exec.out()).toContain("cannot be listed");

	fs.rmSync(path.join(host.root, "jobs", "job.owner.1.json"), { force: true });
	const run = host.launch();
	await host.started();
	run.child.stdin.end();
	expect(await run.done).toBe(7);
});

test("on Windows a record held open for a moment is written on the next try", async () => {
	const host = newHost({ ...windows, FAIL_RENAME: "job.run.json" }, windowsTools);
	host.bare();
	const run = host.launch();
	await until("an answer", () => run.code() !== undefined || host.omps().length > 0);
	expect(run.err()).toBe("");
	expect(host.omps()).toHaveLength(1);
});

test("on macOS a failed process listing removes nothing", async () => {
	const host = newHost({ FAKE_PLATFORM: "darwin" }, { ps: FAKE_PS });
	host.bare();
	const run = host.launch();
	await host.started();
	run.send({ type: "background" });
	const background = await host.background();
	run.child.kill("SIGKILL");
	await run.done;
	await until("omp to end", () => !alive(host.omps()[0]));
	fs.writeFileSync(path.join(host.home, "no-listing"), "");
	expect((await host.op({ op: "sync_remove" })).type).toBe("error");
	expect(alive(background)).toBe(true);
	expect(fs.existsSync(path.join(host.root, "checkouts", "job"))).toBe(true);
});

test("a launcher that cannot tell when it started launches nothing", async () => {
	const host = newHost({ FAKE_PLATFORM: "darwin" }, { ps: FAKE_PS });
	host.bare();
	fs.writeFileSync(path.join(host.home, "no-ps"), "");
	const run = host.launch();
	await until("an answer", () => run.code() !== undefined || host.omps().length > 0);
	expect(host.omps()).toEqual([]);
});
