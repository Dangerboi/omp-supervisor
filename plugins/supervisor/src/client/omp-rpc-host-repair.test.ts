import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import * as fs from "node:fs";
import * as path from "node:path";
import { cleanup, gitIn, newHost as newJobHost, tempDir, until } from "./omp-rpc-host-harness";
import { hasOvnfs, type Kind, KINDS, ovnfs, ovnfsEnv } from "./omp-rpc-host-kinds";

// sync_set puts a finished job's checkout on a commit of the hub's, so the author can repair its work.
// What the checkout held must stay reachable, and nothing may move under a running agent.
const hosts: Record<string, string | undefined>[] = [];
let kind: Kind = "git";
afterEach(() => {
	for (const env of hosts.splice(0)) if (kind === "ovnfs") ovnfs(env, "stop");
	kind = "git";
	cleanup();
});

function commitFile(repo: string, name: string, text: string) {
	fs.writeFileSync(path.join(repo, name), text);
	gitIn(repo, "add", "-f", name);
	gitIn(repo, "commit", "-qm", name);
	return gitIn(repo, "rev-parse", "HEAD");
}

function bundleOf(repo: string, commit: string, ...exclude: string[]) {
	gitIn(repo, "update-ref", "refs/test/send", commit);
	const file = path.join(tempDir(), "send.bundle");
	gitIn(repo, "bundle", "create", file, "refs/test/send", ...exclude.map(id => `^${id}`));
	return fs.readFileSync(file);
}

// A host with a finished, collected job: the agent's result is on top of base.
async function finishedJob(branch = "main") {
	const source = tempDir(), tmp = tempDir();
	const { home, env, start, call, pids } = newJobHost({ env: { TMPDIR: tmp, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" } });
	Object.assign(env, ovnfsEnv(home));
	gitIn(source, "init", "-q", "-b", "main");
	fs.writeFileSync(path.join(source, ".gitignore"), "*.ign\n");
	gitIn(source, "add", ".gitignore");
	const base = commitFile(source, "kept.txt", "kept\n");
	hosts.push(env);
	const ids = { repo_key: "repo", job_id: "job", hub_id: "hub", base };
	let copy = {};
	if (kind === "ovnfs") {
		const folder = path.join(home, "copy");
		gitIn(home, "clone", "-q", source, folder);
		copy = { host_copy: folder };
	}
	const made = (await call({ op: "sync_receive", ...ids, branch, subdir: "", ...copy }, bundleOf(source, base))).reply;
	expect(made.kind).toBe(kind);
	const checkout: string = made.checkout;
	const result = commitFile(checkout, "work.txt", "work\n");
	fs.writeFileSync(path.join(checkout, "cache.ign"), "cache\n");
	const collected = await call({ op: "sync_collect", ...ids });
	expect(collected.reply.commit).toBe(result);
	const bundle = path.join(tempDir(), "result.bundle");
	fs.writeFileSync(bundle, collected.body);
	gitIn(source, "bundle", "unbundle", bundle);

	// The branch moved on, and the hub combines its tip with the result.
	const tip = commitFile(source, "theirs.txt", "theirs\n");
	const combine = (extra: Record<string, string> = {}) => {
		gitIn(source, "read-tree", tip);
		for (const [name, text] of Object.entries({ "work.txt": "work\n", ...extra })) {
			fs.writeFileSync(path.join(source, name), text);
			gitIn(source, "add", "-f", name);
		}
		const commit = gitIn(source, "commit-tree", "-m", "repair", "-p", tip, "-p", result, gitIn(source, "write-tree"));
		gitIn(source, "read-tree", tip);
		return commit;
	};
	const set = async (commit: string) => (await call({ op: "sync_set", ...ids, commit, subdir: "" }, bundleOf(source, commit, base))).reply;
	const head = () => gitIn(checkout, "rev-parse", "HEAD");
	return { source, home, checkout, result, tip, combine, set, head, ids, start, pids };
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
			expect(gitIn(job.checkout, "symbolic-ref", "--short", "HEAD")).toBe("main");
			expect(job.head()).toBe(commit);
			expect(gitIn(job.checkout, "status", "--porcelain")).toBe("");
			expect(fs.readFileSync(path.join(job.checkout, "theirs.txt"), "utf8")).toBe("theirs\n");
			expect(fs.readFileSync(path.join(job.checkout, "cache.ign"), "utf8")).toBe("cache\n");
			gitIn(job.checkout, "merge-base", "--is-ancestor", job.result, "HEAD");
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
			expect(gitIn(job.checkout, "rev-parse", "--abbrev-ref", "HEAD")).toBe("HEAD");
		});

		test("commits or changes the result does not hold are never dropped", async () => {
			const job = await finishedJob();
			const later = commitFile(job.checkout, "later.txt", "later\n");
			expect(await job.set(job.combine())).toMatchObject({ type: "error", code: "checkout_moved" });
			expect(job.head()).toBe(later);
			gitIn(job.checkout, "reset", "-q", "--hard", job.result);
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
			gitIn(job.checkout, "reset", "-q", "--hard", job.result);
			fs.writeFileSync(path.join(job.checkout, "work.txt"), "half");
			const reply = await job.set(job.combine());
			expect(reply).toMatchObject({ type: "error", code: "checkout_moved" });
			expect(reply.message).toContain("cut off");
		});

		test("nothing moves while something runs in the checkout", async () => {
			const job = await finishedJob();
			const commit = job.combine();
			const run = job.start({ cwd: job.checkout, max_time: "5m", job_id: "job", hub_id: "hub" });
			await until("omp", () => job.pids("omps")[0]);
			expect(await job.set(commit)).toMatchObject({ type: "error", code: "busy" });
			expect(job.head()).toBe(job.result);
			run.child.stdin.end();
			await run.done;
		});
	});
