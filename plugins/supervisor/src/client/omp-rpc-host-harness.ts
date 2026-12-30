// What the tests of omp-rpc-host.mjs share: a throwaway home standing for the host, launcher processes
// in it, git, and the omp they start. A test file that uses any of it calls `afterEach(cleanup)`.
import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

export const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
const GIT = Bun.which("git")!;
const dirs: string[] = [];
export const children: ChildProcess[] = [];

export function cleanup() {
	for (const child of children.splice(0)) child.kill("SIGKILL");
	for (const dir of dirs.splice(0)) {
		// Only ids the fakes of this home wrote.
		for (const name of ["omps", "background", "gits"]) {
			const file = path.join(dir, name);
			if (!fs.existsSync(file)) continue;
			for (const pid of fs.readFileSync(file, "utf8").split("\n").map(Number)) if (pid > 1 && alive(pid)) process.kill(pid, "SIGKILL");
		}
		spawnSync("chmod", ["-R", "u+rwX", dir]);
		fs.rmSync(dir, { recursive: true, force: true });
	}
}

export function tempDir() {
	const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-")));
	dirs.push(dir);
	return dir;
}

export function alive(pid: number) {
	try {
		process.kill(pid, 0);
	} catch {
		return false;
	}
	try {
		return !fs.readFileSync(`/proc/${pid}/stat`, "utf8").includes(") Z ");
	} catch {
		return true;
	}
}

// The launcher and omp are other processes that mostly leave files behind, so there is no event to await.
export async function until<T>(what: string, ready: () => T | Promise<T>): Promise<T> {
	for (const end = Date.now() + 10_000; Date.now() < end; await Bun.sleep(10)) {
		const got = await ready();
		if (got) return got;
	}
	throw new Error(`timed out waiting for ${what}`);
}

export function gitWith(extraEnv: Record<string, string>, cwd: string, ...args: string[]) {
	// spawnSync without a folder would run git in the developer's own repo.
	if (!cwd) throw new Error(`git ${args.join(" ")}: no folder to run in`);
	const env = {
		PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1",
		GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid",
		...extraEnv,
	};
	const run = spawnSync(GIT, args, { cwd, encoding: "utf8", env });
	if (run.status !== 0) throw new Error(`git ${args.join(" ")}: ${run.stderr}`);
	return run.stdout.trim();
}
export const gitIn = (cwd: string, ...args: string[]) => gitWith({}, cwd, ...args);

export interface Source {
	dir: string;
	base: string;
	bundle: Buffer;
}

// The repo a job starts from, and the bundle the hub would send for its HEAD.
export function newSource(files: Record<string, Buffer | string> = {}): Source {
	const dir = tempDir();
	gitIn(dir, "init", "-q", "-b", "main");
	for (const [name, data] of Object.entries({ "kept.txt": "kept\n", ...files })) {
		fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true });
		fs.writeFileSync(path.join(dir, name), data);
	}
	gitIn(dir, "add", "-A");
	gitIn(dir, "commit", "-qm", "base");
	const base = gitIn(dir, "rev-parse", "HEAD");
	gitIn(dir, "update-ref", "refs/test/base", base);
	const file = path.join(tempDir(), "base.bundle");
	gitIn(dir, "bundle", "create", file, "refs/test/base");
	return { dir, base, bundle: fs.readFileSync(file) };
}

// One launcher process. Its first line is `request` (a string goes as it is), then `bytes`; its input
// stays open until the test ends it.
export function spawnHost(env: Record<string, string | undefined>, request: object | string, bytes?: Buffer, cwd?: string) {
	const child = spawn("node", [HOST], { env, cwd });
	children.push(child);
	const out: Buffer[] = [];
	let err = "",
		code: number | null | undefined;
	const { promise: done, resolve } = Promise.withResolvers<number | null>();
	child.stdout.on("data", chunk => out.push(chunk));
	child.stderr.on("data", chunk => (err += chunk));
	child.stdin.on("error", () => {});
	child.on("close", status => resolve((code = status)));
	child.stdin.write(`${typeof request === "string" ? request : JSON.stringify(request)}\n`);
	if (bytes) child.stdin.write(bytes);
	const stdout = () => Buffer.concat(out);
	return {
		child,
		done,
		code: () => code,
		bytes: stdout,
		out: () => stdout().toString(),
		err: () => err,
		send: (command: object) => child.stdin.write(`${JSON.stringify(command)}\n`),
	};
}

// omp on the host: it does what a command on its input tells it to and keeps running until that closes.
export const FAKE_OMP = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const home = process.env.HOME, argv = process.argv.slice(2);
if (argv.includes("--version")) {
  const say = () => fs.existsSync(path.join(home, "hold-version")) ? setTimeout(say, 10)
    : console.log(process.env.BAD_VERSION ? "nonsense" : "omp/" + (process.env.FAKE_OMP_VERSION || "19.9.0"));
  setTimeout(say, Number(process.env.VERSION_DELAY_MS) || 0);
} else if (argv[0] === "session") {
  fs.appendFileSync(path.join(home, "asked"), argv.join(" ") + "\\n");
  console.log(JSON.stringify({ held: argv.at(-1) === "held-session" ? [argv.at(-1)] : [], unknown: [] }));
} else {
  fs.writeFileSync(path.join(home, "args"), argv.join(" "));
  fs.appendFileSync(path.join(home, "omps"), process.pid + "\\n");
  fs.writeFileSync(path.join(home, "marker"), process.env.OMP_SUPERVISOR_RUN || "none");
  const say = frame => process.stdout.write((typeof frame === "string" ? frame : JSON.stringify(frame)) + "\\n");
  let stubborn = false;
  require("readline").createInterface({ input: process.stdin }).on("line", line => {
    const command = JSON.parse(line);
    if (command.type === "emit") command.frames.forEach(say);
    if (command.type === "flood") {
      for (let i = 0; i < 64; i++) say({ type: "message_update", text: "x".repeat(16384) });
      say({ type: "message_end", message: { role: "assistant", stopReason: "stop", content: "after the flood" } });
      say({ type: "agent_end", messages: [] });
    }
    if (command.type === "on-stop") {
      stubborn = true;
      process.on("SIGTERM", () => {
        command.frames.forEach(say);
        setTimeout(() => process.exit(143), 100);
      });
      setInterval(() => {}, 1000);
      say({ type: "on-stop-ready" });
    }
    if (command.type === "stubborn") {
      stubborn = true;
      process.on("SIGTERM", () => {});
      setInterval(() => {}, 1000);
      say({ type: "stubborn" });
    }
    if (command.type === "background") {
      const child = cp.spawn("sleep", ["600"], { detached: true, stdio: "ignore" });
      child.unref();
      fs.appendFileSync(path.join(home, "background"), child.pid + "\\n");
    }
  }).on("close", () => stubborn || process.exit(Number(process.env.OMP_EXIT) || 0));
}
`;

export function newHost({ omp = FAKE_OMP, env: extraEnv = {} as Record<string, string | undefined>, tools = {} as Record<string, string> } = {}) {
	const home = tempDir();
	const bin = path.join(home, "bin");
	fs.mkdirSync(bin);
	for (const [name, script] of Object.entries({ "fake-omp": omp, ...tools })) fs.writeFileSync(path.join(bin, name), script, { mode: 0o755 });
	const root = path.join(home, ".omp", "supervisor-host");
	const env: Record<string, string | undefined> = {
		PATH: `${bin}:${process.env.PATH}`, HOME: home, USERPROFILE: home, OMP_BIN: path.join(bin, "fake-omp"), ...extraEnv,
	};
	const start = (request: object | string, bytes?: Buffer, moreEnv: Record<string, string> = {}) => spawnHost({ ...env, ...moreEnv }, request, bytes);
	// One whole request: its input ends, and the first line of the output is the reply.
	const call = async (request: object, bytes?: Buffer, moreEnv?: Record<string, string>) => {
		const run = start(request, bytes, moreEnv);
		run.child.stdin.end();
		await run.done;
		const stdout = run.bytes(), at = stdout.indexOf(10);
		if (at < 0) throw new Error(`no reply, exit ${run.code()}: ${run.err()}`);
		return { code: run.code(), reply: JSON.parse(stdout.subarray(0, at).toString()), body: stdout.subarray(at + 1) };
	};
	const op = async (request: object, bytes?: Buffer) => (await call(request, bytes)).reply;
	// A job whose checkout is only the folder and its marker.
	const addJob = (job: string, marker: object = {}) => {
		const checkout = path.join(root, "checkouts", job);
		fs.mkdirSync(checkout, { recursive: true });
		fs.mkdirSync(path.join(root, "jobs"), { recursive: true });
		fs.writeFileSync(path.join(root, "jobs", `${job}.json`), JSON.stringify({ hub_id: "hub", job_id: job, ...marker }));
		return checkout;
	};
	const read = (name: string) => (fs.existsSync(path.join(home, name)) ? fs.readFileSync(path.join(home, name), "utf8") : "");
	const pids = (name: string) => read(name).split("\n").filter(Boolean).map(Number);
	return { home, root, env, start, call, op, addJob, read, pids };
}
