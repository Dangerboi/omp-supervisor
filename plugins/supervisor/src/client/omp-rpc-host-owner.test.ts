// What keeps a checkout safe on the host: one worker at a time, and nothing lost or left behind when a
// connection, a removal or a process listing fails.
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as path from "node:path";
import { alive, children, cleanup, gitIn, newHost as newJobHost, newSource, until } from "./omp-rpc-host-harness";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
const GIT = Bun.which("git")!;
afterEach(cleanup);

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

function newHost(extraEnv: Record<string, string> = {}, tools: Record<string, string> = {}) {
	const host = newJobHost({ tools, env: extraEnv });
	const { home, root } = host;
	if (extraEnv.FAKE_PLATFORM) {
		fs.writeFileSync(path.join(home, "preload.mjs"), PRELOAD);
		host.env.NODE_OPTIONS = `--import=${path.join(home, "preload.mjs")}`;
	}
	const { dir: source, base, bundle } = newSource();
	const request = (fields: object) => ({ job_id: "job", hub_id: "hub", ...fields });
	const start = (fields: object) => host.start(fields);
	// Unlike the harness's op, one that got no reply is answered with what the launcher said.
	const op = async (fields: object, bytes?: Buffer) => {
		const run = host.start(request(fields));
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
	const bare = () => host.addJob("job", { repo_key: "repo" });
	const omps = () => host.pids("omps");
	const started = () => until("omp", () => omps().length > 0);
	const background = () => until("the background process", () => host.pids("background")[0]);
	// A transfer that has some of its bundle and waits for the rest.
	const transferStarted = async () => {
		const run = start(receiveRequest());
		run.child.stdin.write(bundle.subarray(0, 100));
		const tmp = path.join(root, "tmp");
		await until("the transfer", () => fs.existsSync(tmp) && fs.readdirSync(tmp).length > 0);
		return { run, tmp };
	};
	return { transferStarted, home, root, source, base, bundle, start, op, receive, receiveRequest, collect, launch, bare, omps, started, background };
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
	// The turn ends although nobody reads: the output was given up, not waited for.
	await until("the finished turn", async () => (await host.op({ op: "job_state" })).state === "finished");
	run.child.stdout.resume();
	await until("the launcher to end with its input still open", () => run.code() !== undefined);
	expect(run.code()).toBe(255);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "finished", report: "after the flood" });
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
	const host = newHost();
	host.bare();
	// omp does not get past its version, which the launcher asks before it starts it, until this file goes.
	fs.writeFileSync(path.join(host.home, "hold-version"), "");
	host.launch({ session_id_new: "picked-session" });
	await until("the record", async () => (await host.op({ op: "job_state" })).state === "running");
	expect(host.omps()).toEqual([]);
	fs.rmSync(path.join(host.home, "hold-version"));
	await host.started();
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
	expect(await host.op({ op: "job_stop", launch_id: "b".repeat(32) })).toMatchObject({ stopped: false });
	expect(alive(host.omps()[0])).toBe(true);
	expect(await host.op({ op: "job_stop", launch_id: "a".repeat(32) })).toMatchObject({ stopped: true });
	expect(alive(host.omps()[0])).toBe(false);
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
