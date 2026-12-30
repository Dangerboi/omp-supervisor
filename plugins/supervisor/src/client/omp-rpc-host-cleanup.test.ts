import { afterEach, beforeEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { hasOvnfs, type Kind, KINDS, ovnfs, ovnfsEnv } from "./omp-rpc-host-kinds";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
const dirs: string[] = [];
const children: ChildProcess[] = [];
const daemons: Record<string, string | undefined>[] = [];
let kind: Kind = "git";
afterEach(() => {
	// Only processes this test started; their markers end what they started.
	for (const child of children.splice(0)) child.kill("SIGKILL");
	for (const env of daemons.splice(0)) ovnfs(env, "stop");
	for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

function tempDir() {
	const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-cleanup-")));
	dirs.push(dir);
	return dir;
}

function gitIn(cwd: string, ...args: string[]) {
	// spawnSync without a folder would run git in the developer's own repo.
	if (!cwd) throw new Error(`git ${args.join(" ")}: no folder to run in`);
	const env = {
		PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1",
		GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid",
	};
	const run = spawnSync("git", args, { cwd, encoding: "utf8", env });
	if (run.status !== 0) throw new Error(`git ${args.join(" ")}: ${run.stderr}`);
	return run.stdout.trim();
}

async function until(what: string, ready: () => unknown) {
	for (let attempt = 0; attempt < 1000; attempt++) {
		if (ready()) return;
		await Bun.sleep(10);
	}
	throw new Error(`timed out waiting for ${what}`);
}

function newSource() {
	const dir = tempDir();
	gitIn(dir, "init", "-q", "-b", "main");
	fs.writeFileSync(path.join(dir, "kept.txt"), "kept\n");
	gitIn(dir, "add", "-A");
	gitIn(dir, "commit", "-qm", "base");
	const base = gitIn(dir, "rev-parse", "HEAD");
	gitIn(dir, "update-ref", "refs/test/base", base);
	const file = path.join(tempDir(), "base.bundle");
	gitIn(dir, "bundle", "create", file, "refs/test/base");
	return { dir, base, bundle: fs.readFileSync(file) };
}

function newHost() {
	const home = tempDir();
	const omp = path.join(home, "fake-omp");
	fs.writeFileSync(omp, '#!/bin/sh\n[ "$1" = "--version" ] && exit 0\necho up > "$HOME/omp-up"\nexec cat\n', { mode: 0o755 });
	const env = { PATH: process.env.PATH, HOME: home, USERPROFILE: home, OMP_BIN: omp, ...kind === "ovnfs" ? ovnfsEnv(home) : {} };
	const root = path.join(home, ".omp", "supervisor-host");
	const source = newSource();
	// The host's own copy, which the ovnfs kind is opened on.
	const copy = path.join(home, "copy");
	if (kind === "ovnfs") {
		gitIn(home, "clone", "-q", source.dir, copy);
		daemons.push(env);
	}
	const start = () => {
		const child = spawn("node", [HOST], { env });
		children.push(child);
		const out: Buffer[] = [];
		child.stdout.on("data", chunk => out.push(chunk));
		child.stderr.resume();
		child.stdin.on("error", () => {});
		const done = new Promise<void>(resolve => child.on("close", () => resolve()));
		return { child, done, output: () => Buffer.concat(out).toString() };
	};
	const op = async (request: object, bytes: Buffer = Buffer.alloc(0)) => {
		const run = start();
		run.child.stdin.end(Buffer.concat([Buffer.from(`${JSON.stringify(request)}\n`), bytes]));
		await run.done;
		return JSON.parse(run.output().split("\n")[0]);
	};
	const receive = async (job: string, extra: object = {}) => {
		const reply = await op({ op: "sync_receive", repo_key: "repo", job_id: job, hub_id: "hub", base: source.base, branch: "main", subdir: "", ...kind === "ovnfs" ? { host_copy: copy } : {}, ...extra }, source.bundle);
		expect(reply).toMatchObject({ type: "sync_receive", kind });
		return reply.checkout as string;
	};
	const list = async (hub = "hub") => (await op({ op: "sync_list", hub_id: hub })).checkouts;
	const remove = (job: string, extra: object = {}) => op({ op: "sync_remove", job_id: job, hub_id: "hub", ...extra });
	const collect = (job: string) => op({ op: "sync_collect", repo_key: "repo", job_id: job, hub_id: "hub", base: source.base });
	const managed = (key = "repo") => fs.existsSync(path.join(root, "repos", `${key}.git`));
	// The kernel may still hold the entry of a removed ovnfs checkout for a moment, so ovnfs is asked.
	const gone = (checkout: string) => kind === "git" ? !fs.existsSync(checkout)
		: !JSON.parse(ovnfs(env, "--json", "ls").stdout).checkouts.some((entry: { path: string }) => entry.path === checkout);
	return { home, root, start, op, receive, list, remove, collect, managed, gone };
}

for (const each of KINDS)
	describe.skipIf(each === "ovnfs" && !hasOvnfs)(`as a ${each} checkout`, () => {
		beforeEach(() => {
			kind = each;
		});

		test("sync_list names this hub's checkouts and nothing else", async () => {
			const host = newHost();
			const before = Date.now() - 1000;
			const mine = await host.receive("mine");
			await host.receive("theirs", { hub_id: "other" });
			const linked = await host.receive("linked");
			// A mount entry of ovnfs cannot be replaced by a link.
			if (kind === "git") {
				fs.rmSync(linked, { recursive: true });
				fs.symlinkSync(mine, linked, "dir");
			}
			fs.mkdirSync(path.join(host.root, "checkouts", "stranger"), { recursive: true });
			for (const record of ["mine.run.json", "mine.owner.1.json"]) fs.writeFileSync(path.join(host.root, "jobs", record), '{"hub_id":"hub"}');
			fs.writeFileSync(path.join(mine, "big"), Buffer.alloc(100_000));

			const found = await host.list();
			expect(found.map((c: any) => c.job_id).sort()).toEqual(["linked", "mine"]);
			const byId = Object.fromEntries(found.map((c: any) => [c.job_id, c]));
			expect(byId.mine).toMatchObject({ repo_key: "repo", running: false, kind });
			// An ovnfs checkout shares its files with the host's copy, so it is not measured.
			if (kind === "git") expect(byId.mine.bytes).toBeGreaterThan(100_000);
			else expect(byId.mine.bytes).toBeNull();
			if (kind === "git") expect(byId.linked.bytes).toBe(0);
			expect(Date.parse(byId.mine.created)).toBeGreaterThan(before);
			expect(await host.list("nobody")).toEqual([]);
		});

		test("a checkout is not removed while a command runs in it", async () => {
			const host = newHost();
			const checkout = await host.receive("job");
			const run = host.start();
			run.child.stdin.write(`${JSON.stringify({ op: "exec", job_id: "job", hub_id: "hub", timeout_ms: 60000, command: "echo up; exec sleep 600" })}\n`);
			await until("the command", () => run.output().includes("up"));

			expect((await host.list())[0].running).toBe(true);
			expect(await host.remove("job")).toMatchObject({ type: "error", code: "busy" });
			expect(fs.existsSync(path.join(checkout, "kept.txt"))).toBe(true);

			run.child.stdin.end();
			await run.done;
			expect(await host.remove("job")).toMatchObject({ removed: true });
			expect(host.gone(checkout)).toBe(true);
		});

		test("a checkout is not removed while its omp runs, finished turn or not", async () => {
			const host = newHost();
			const checkout = await host.receive("job");
			const run = host.start();
			run.child.stdin.write(`${JSON.stringify({ cwd: checkout, max_time: "5m", job_id: "job", hub_id: "hub" })}\n`);
			await until("omp", () => fs.existsSync(path.join(host.home, "omp-up")));
			run.child.stdin.write('{"type":"agent_end","messages":[]}\n');
			await until("the finished turn", () => fs.readFileSync(path.join(host.root, "jobs", "job.run.json"), "utf8").includes('"finished":true'));

			expect((await host.list())[0].running).toBe(true);
			expect(await host.remove("job")).toMatchObject({ type: "error", code: "busy" });

			run.child.stdin.end();
			await run.done;
			expect(await host.remove("job")).toMatchObject({ removed: true });
			expect(fs.readdirSync(path.join(host.root, "jobs"))).toEqual([]);
		});

		test.each(["run", "exec"])("a process left behind by a %s record keeps the checkout", async kind => {
			const host = newHost();
			await host.receive("job");
			const token = "ab".repeat(16);
			const name = kind === "run" ? "OMP_SUPERVISOR_RUN" : "OMP_SUPERVISOR_EXEC";
			const left = spawn("sleep", ["600"], { env: { PATH: process.env.PATH, [name]: token }, stdio: "ignore" });
			children.push(left);
			fs.writeFileSync(path.join(host.root, "jobs", "job.owner.1.json"), JSON.stringify({ op: kind, token, entry: `${name}=${token}` }));

			expect(await host.remove("job")).toMatchObject({ type: "error", code: "busy" });
			left.kill("SIGKILL");
			await until("the process to end", () => left.exitCode !== null || left.signalCode !== null);
			expect(await host.remove("job")).toMatchObject({ removed: true });
		});

		test("the managed copy goes with its last checkout and not before", async () => {
			const host = newHost();
			await host.receive("one");
			await host.receive("two");
			await host.receive("elsewhere", { repo_key: "second" });

			await host.remove("one");
			expect(host.managed()).toBe(true);
			await host.remove("two");
			expect(host.managed()).toBe(false);
			expect(host.managed("second")).toBe(true);

			await host.receive("three");
			expect(await host.remove("three", { keep_repo: true })).toMatchObject({ removed: true });
			expect(host.managed()).toBe(true);

			await host.receive("four");
			fs.writeFileSync(path.join(host.root, "jobs", "torn.json"), "{");
			await host.remove("four");
			expect(host.managed()).toBe(true);
		});

		test.each([
			["a file git cannot read", (checkout: string) => fs.writeFileSync(path.join(checkout, "locked"), "x\n", { mode: 0o000 })],
			["more extra commits than are brought back", (checkout: string) => {
				for (let i = 0; i < 51; i++) {
					const commit = gitIn(checkout, "commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", `loose ${i}`);
					gitIn(checkout, "update-ref", `refs/heads/loose-${i}`, commit);
				}
			}],
		])("a collection says when %s stays in the checkout", async (_what, spoil) => {
			const host = newHost();
			const checkout = await host.receive("job");
			expect((await host.collect("job")).only_here).toBe(false);
			spoil(checkout);
			expect((await host.collect("job")).only_here).toBe(true);
		});
	});
