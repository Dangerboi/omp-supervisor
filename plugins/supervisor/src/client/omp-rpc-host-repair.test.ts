import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { hasOvnfs, type Kind, KINDS, ovnfs, ovnfsEnv } from "./omp-rpc-host-kinds";

// sync_set puts a finished job's checkout on a commit of the hub's, so the author can repair its work.
// What the checkout held must stay reachable, and nothing may move under a running agent.
const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
const dirs: string[] = [];
const hosts: Record<string, string | undefined>[] = [];
let kind: Kind = "git";
afterEach(() => {
	for (const env of hosts.splice(0)) if (kind === "ovnfs") ovnfs(env, "stop");
	kind = "git";
	for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});
function tempDir() {
	const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-repair-")));
	dirs.push(dir);
	return dir;
}

function git(cwd: string, ...args: string[]) {
	// spawnSync without a folder would run git in the developer's own repo.
	if (!cwd) throw new Error(`git ${args.join(" ")}: no folder to run in`);
	const run = spawnSync("git", args, {
		cwd,
		encoding: "utf8",
		env: {
			PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1",
			GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid",
		},
	});
	if (run.status !== 0) throw new Error(`git ${args.join(" ")}: ${run.stderr}`);
	return run.stdout.trim();
}

function commitFile(repo: string, name: string, text: string) {
	fs.writeFileSync(path.join(repo, name), text);
	git(repo, "add", "-f", name);
	git(repo, "commit", "-qm", name);
	return git(repo, "rev-parse", "HEAD");
}

function bundleOf(repo: string, commit: string, ...exclude: string[]) {
	git(repo, "update-ref", "refs/test/send", commit);
	const file = path.join(tempDir(), "send.bundle");
	git(repo, "bundle", "create", file, "refs/test/send", ...exclude.map(id => `^${id}`));
	return fs.readFileSync(file);
}

// A host with a finished, collected job: the agent's result is on top of base.
async function finishedJob(branch = "main") {
	const source = tempDir(), home = tempDir(), tmp = tempDir();
	git(source, "init", "-q", "-b", "main");
	fs.writeFileSync(path.join(source, ".gitignore"), "*.ign\n");
	git(source, "add", ".gitignore");
	const base = commitFile(source, "kept.txt", "kept\n");
	const env: Record<string, string | undefined> = {
		PATH: process.env.PATH, HOME: home, TMPDIR: tmp, OMP_BIN: "/bin/true", GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1",
		...ovnfsEnv(home),
	};
	hosts.push(env);
	const op = (request: object, bytes: Buffer = Buffer.alloc(0)) => {
		const { promise, resolve, reject } = Promise.withResolvers<{ reply: any; body: Buffer }>();
		const child = spawn("node", [HOST], { env });
		const out: Buffer[] = [];
		child.stdout.on("data", chunk => out.push(chunk));
		child.stdin.on("error", () => {});
		child.on("error", reject);
		child.on("close", () => {
			const stdout = Buffer.concat(out), at = stdout.indexOf(10);
			resolve({ reply: JSON.parse(stdout.subarray(0, at).toString()), body: stdout.subarray(at + 1) });
		});
		child.stdin.end(Buffer.concat([Buffer.from(`${JSON.stringify(request)}\n`), bytes]));
		return promise;
	};
	const ids = { repo_key: "repo", job_id: "job", hub_id: "hub", base };
	let copy = {};
	if (kind === "ovnfs") {
		const folder = path.join(home, "copy");
		git(home, "clone", "-q", source, folder);
		copy = { host_copy: folder };
	}
	const made = (await op({ op: "sync_receive", ...ids, branch, subdir: "", ...copy }, bundleOf(source, base))).reply;
	expect(made.kind).toBe(kind);
	const checkout: string = made.checkout;
	const result = commitFile(checkout, "work.txt", "work\n");
	fs.writeFileSync(path.join(checkout, "cache.ign"), "cache\n");
	const collected = await op({ op: "sync_collect", ...ids });
	expect(collected.reply.commit).toBe(result);
	const bundle = path.join(tempDir(), "result.bundle");
	fs.writeFileSync(bundle, collected.body);
	git(source, "bundle", "unbundle", bundle);

	// The branch moved on, and the hub combines its tip with the result.
	const tip = commitFile(source, "theirs.txt", "theirs\n");
	const combine = (extra: Record<string, string> = {}) => {
		git(source, "read-tree", tip);
		for (const [name, text] of Object.entries({ "work.txt": "work\n", ...extra })) {
			fs.writeFileSync(path.join(source, name), text);
			git(source, "add", "-f", name);
		}
		const commit = git(source, "commit-tree", "-m", "repair", "-p", tip, "-p", result, git(source, "write-tree"));
		git(source, "read-tree", tip);
		return commit;
	};
	const set = async (commit: string) => (await op({ op: "sync_set", ...ids, commit, subdir: "" }, bundleOf(source, commit, base))).reply;
	const head = () => git(checkout, "rev-parse", "HEAD");
	return { source, home, checkout, result, tip, combine, set, head, ids, op };
}

for (const each of KINDS)
	describe.skipIf(each === "ovnfs" && !hasOvnfs)(`as a ${each} checkout`, () => {
		beforeEach(() => {
			kind = each;
		});

		test("the agent's branch moves to the commit, its earlier work stays in the history and ignored files stay", async () => {
			const job = await finishedJob();
			const commit = job.combine();
			expect(await job.set(commit)).toEqual({ type: "sync_set", commit });
			expect(git(job.checkout, "symbolic-ref", "--short", "HEAD")).toBe("main");
			expect(job.head()).toBe(commit);
			expect(git(job.checkout, "status", "--porcelain")).toBe("");
			expect(fs.readFileSync(path.join(job.checkout, "theirs.txt"), "utf8")).toBe("theirs\n");
			expect(fs.readFileSync(path.join(job.checkout, "cache.ign"), "utf8")).toBe("cache\n");
			git(job.checkout, "merge-base", "--is-ancestor", job.result, "HEAD");
			// A hub that did not hear the answer asks again, also with a commit made anew.
			expect((await job.set(commit)).type).toBe("sync_set");
			const again = job.combine({ "more.txt": "more\n" });
			expect((await job.set(again)).type).toBe("sync_set");
			expect(job.head()).toBe(again);
		});

		test("a checkout on no branch stays on no branch", async () => {
			const job = await finishedJob("");
			const commit = job.combine();
			expect((await job.set(commit)).type).toBe("sync_set");
			expect(job.head()).toBe(commit);
			expect(git(job.checkout, "rev-parse", "--abbrev-ref", "HEAD")).toBe("HEAD");
		});

		test("commits or changes the result does not hold are never dropped", async () => {
			const job = await finishedJob();
			const later = commitFile(job.checkout, "later.txt", "later\n");
			expect(await job.set(job.combine())).toMatchObject({ type: "error", code: "checkout_moved" });
			expect(job.head()).toBe(later);
			git(job.checkout, "reset", "-q", "--hard", job.result);
			fs.writeFileSync(path.join(job.checkout, "work.txt"), "edited\n");
			expect(await job.set(job.combine())).toMatchObject({ type: "error", code: "checkout_moved" });
			expect(fs.readFileSync(path.join(job.checkout, "work.txt"), "utf8")).toBe("edited\n");
		});

		test("an ignored file the commit would overwrite is kept", async () => {
			const job = await finishedJob();
			expect(await job.set(job.combine({ "cache.ign": "tracked now\n" }))).toMatchObject({ type: "error", code: "cannot_set" });
			expect(fs.readFileSync(path.join(job.checkout, "cache.ign"), "utf8")).toBe("cache\n");
			expect(job.head()).toBe(job.result);
		});

		test("a checkout an earlier request left half set says so", async () => {
			const job = await finishedJob();
			const earlier = job.combine({ "earlier.txt": "earlier\n" });
			expect((await job.set(earlier)).type).toBe("sync_set");
			// As after a git that was killed: HEAD is back, and a file is half written.
			git(job.checkout, "reset", "-q", "--hard", job.result);
			fs.writeFileSync(path.join(job.checkout, "work.txt"), "half");
			const reply = await job.set(job.combine());
			expect(reply).toMatchObject({ type: "error", code: "checkout_moved" });
			expect(reply.message).toContain("cut off");
		});

		test("nothing moves while something runs in the checkout", async () => {
			const job = await finishedJob();
			const commit = job.combine();
			// A process of the test's own stands for the running launcher, so nothing else can be signalled.
			const running = spawn("sleep", ["60"]);
			try {
				const start = fs.readFileSync(`/proc/${running.pid}/stat`, "utf8").split(") ").at(-1)!.split(" ")[19];
				const owner = path.join(job.home, ".omp", "supervisor-host", "jobs", "job.owner.99.json");
				fs.writeFileSync(owner, JSON.stringify({ op: "run", hub_id: "hub", pid: running.pid, start, entry: "" }));
				expect(await job.set(commit)).toMatchObject({ type: "error", code: "busy" });
				expect(job.head()).toBe(job.result);
			} finally {
				running.kill();
			}
		});
	});
