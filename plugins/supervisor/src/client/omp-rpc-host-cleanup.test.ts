import { afterEach, beforeEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import * as fs from "node:fs";
import * as path from "node:path";
import { alive, cleanup, gitIn, newHost as newJobHost, newSource, until } from "./omp-rpc-host-harness";
import { hasOvnfs, type Kind, KINDS, ovnfs, ovnfsEnv } from "./omp-rpc-host-kinds";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
const daemons: Record<string, string | undefined>[] = [];
let kind: Kind = "git";
afterEach(() => {
	for (const env of daemons.splice(0)) ovnfs(env, "stop");
	cleanup();
});

function newHost() {
	const host = newJobHost();
	const { home, root, env } = host;
	if (kind === "ovnfs") Object.assign(env, ovnfsEnv(home));
	const source = newSource();
	// The host's own copy, which the ovnfs kind is opened on.
	const copy = path.join(home, "copy");
	if (kind === "ovnfs") {
		gitIn(home, "clone", "-q", source.dir, copy);
		daemons.push(env);
	}
	const receive = async (job: string, extra: object = {}) => {
		const reply = await host.op({ op: "sync_receive", repo_key: "repo", job_id: job, hub_id: "hub", base: source.base, branch: "main", subdir: "", ...kind === "ovnfs" ? { host_copy: copy } : {}, ...extra }, source.bundle);
		expect(reply).toMatchObject({ type: "sync_receive", kind });
		return reply.checkout as string;
	};
	const list = async (hub = "hub") => (await host.op({ op: "sync_list", hub_id: hub })).checkouts;
	const remove = (job: string, extra: object = {}) => host.op({ op: "sync_remove", job_id: job, hub_id: "hub", ...extra });
	const collect = (job: string) => host.op({ op: "sync_collect", repo_key: "repo", job_id: job, hub_id: "hub", base: source.base });
	const managed = (key = "repo") => fs.existsSync(path.join(root, "repos", `${key}.git`));
	// The kernel may still hold the entry of a removed ovnfs checkout for a moment, so ovnfs is asked.
	const gone = (checkout: string) => kind === "git" ? !fs.existsSync(checkout)
		: !JSON.parse(ovnfs(env, "--json", "ls").stdout).checkouts.some((entry: { path: string }) => entry.path === checkout);
	// A launcher that holds the job's checkout for as long as its input is open.
	const launch = (checkout: string) => host.start({ cwd: checkout, max_time: "5m", job_id: "job", hub_id: "hub" });
	const exec = (command: string) => host.start({ op: "exec", job_id: "job", hub_id: "hub", timeout_ms: 60000, command });
	return { home, root, launch, exec, receive, list, remove, collect, managed, gone, pids: host.pids };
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
			expect(byId.mine).toMatchObject({ running: false });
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
			const run = host.exec("echo up; exec sleep 600");
			await until("the command", () => run.out().includes("up"));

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
			const run = host.launch(checkout);
			await until("omp", () => host.pids("omps")[0]);
			run.send({ type: "emit", frames: [{ type: "agent_end", messages: [] }] });
			await until("the finished turn", () => fs.readFileSync(path.join(host.root, "jobs", "job.run.json"), "utf8").includes('"finished":true'));

			expect((await host.list())[0].running).toBe(true);
			expect(await host.remove("job")).toMatchObject({ type: "error", code: "busy" });

			run.child.stdin.end();
			await run.done;
			expect(await host.remove("job")).toMatchObject({ removed: true });
			expect(fs.readdirSync(path.join(host.root, "jobs"))).toEqual([]);
		});

		test.each(["run", "exec"])("a process left behind by a %s record keeps the checkout", async op => {
			const host = newHost();
			const checkout = await host.receive("job");
			const run = op === "run" ? host.launch(checkout) : host.exec('echo $$ >> "$HOME/background"; exec sleep 600');
			if (op === "run") {
				await until("omp", () => host.pids("omps")[0]);
				run.send({ type: "background" });
			}
			const left = await until("the process", () => host.pids("background")[0]);
			run.child.kill("SIGKILL");
			await run.done;
			if (op === "run") await until("omp to end", () => !alive(host.pids("omps")[0]));

			expect(await host.remove("job")).toMatchObject({ type: "error", code: "busy" });
			process.kill(left, "SIGKILL");
			await until("the process to end", () => !alive(left));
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
