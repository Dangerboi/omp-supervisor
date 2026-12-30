import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { PassThrough } from "node:stream";
import { readHeader } from "./omp-rpc-host.mjs";
import { hasOvnfs, type Kind, KINDS, ovnfs, ovnfsEnv } from "./omp-rpc-host-kinds";

const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
const dirs: string[] = [];
const daemons: Host[] = [];
let kind: Kind = "git";
afterEach(() => {
	for (const host of daemons.splice(0)) ovnfs(host.env, "stop");
	kind = "git";
	for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});
function tempDir() {
	const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-sync-")));
	dirs.push(dir);
	return dir;
}

function gitIn(cwd: string, ...args: string[]) {
	return gitWith({}, cwd, ...args);
}

function gitWith(extraEnv: Record<string, string>, cwd: string, ...args: string[]) {
	// spawnSync without a folder would run git in the developer's own repo.
	if (!cwd) throw new Error(`git ${args.join(" ")}: no folder to run in`);
	const run = spawnSync("git", args, {
		cwd,
		encoding: "utf8",
		env: {
			PATH: process.env.PATH,
			HOME: cwd,
			GIT_CONFIG_GLOBAL: "/dev/null",
			GIT_CONFIG_NOSYSTEM: "1",
			GIT_AUTHOR_NAME: "t",
			GIT_AUTHOR_EMAIL: "t@example.invalid",
			GIT_COMMITTER_NAME: "t",
			GIT_COMMITTER_EMAIL: "t@example.invalid",
			...extraEnv,
		},
	});
	if (run.status !== 0) throw new Error(`git ${args.join(" ")}: ${run.stderr}`);
	return run.stdout.trim();
}

interface Source {
	dir: string;
	base: string;
	bundle: Buffer;
}

// The repo a job starts from, and the bundle the hub would send for its HEAD.
function newSource(extra: Record<string, Buffer> = {}): Source {
	const dir = tempDir();
	gitIn(dir, "init", "-q", "-b", "main");
	for (const [name, data] of Object.entries(extra)) fs.writeFileSync(path.join(dir, name), data);
	fs.mkdirSync(path.join(dir, "sub"));
	fs.writeFileSync(path.join(dir, "kept.txt"), "kept\n");
	fs.writeFileSync(path.join(dir, "sub", "gone.txt"), "gone\n");
	fs.writeFileSync(path.join(dir, ".gitignore"), "ignored.txt\n");
	gitIn(dir, "add", "-A");
	gitIn(dir, "commit", "-qm", "base");
	const base = gitIn(dir, "rev-parse", "HEAD");
	gitIn(dir, "update-ref", "refs/test/base", base);
	const file = path.join(tempDir(), "base.bundle");
	gitIn(dir, "bundle", "create", file, "refs/test/base");
	return { dir, base, bundle: fs.readFileSync(file) };
}

interface Reply {
	code: number | null;
	reply: any;
	body: Buffer;
}
interface Host {
	home: string;
	root: string;
	env: Record<string, string | undefined>;
	// The host's own copy of a source repository, cloned at first use.
	copyOf(source: Source): string;
	start(input: Buffer | string, extraEnv?: Record<string, string>): Promise<{ code: number | null; stdout: Buffer; stderr: string }>;
	op(request: object, bytes?: Buffer, extraEnv?: Record<string, string>): Promise<Reply>;
}

function newHost(omp = "exit 0\n"): Host {
	const home = tempDir();
	const bin = path.join(home, "fake-omp");
	fs.writeFileSync(bin, `#!/bin/sh\n${omp}`, { mode: 0o755 });
	const env: Record<string, string | undefined> = {
		PATH: process.env.PATH, HOME: home, USERPROFILE: home, XDG_CONFIG_HOME: path.join(home, ".config"), OMP_BIN: bin,
		...kind === "ovnfs" ? ovnfsEnv(home) : {},
	};
	const copies = new Map<Source, string>();
	const copyOf = (source: Source) => {
		let copy = copies.get(source);
		if (!copy) {
			copy = path.join(home, `copy-${copies.size}`);
			gitIn(home, "clone", "-q", source.dir, copy);
			copies.set(source, copy);
		}
		return copy;
	};
	const root = path.join(home, ".omp", "supervisor-host");
	const start = (input: Buffer | string, extraEnv: Record<string, string> = {}) =>
		new Promise<{ code: number | null; stdout: Buffer; stderr: string }>((resolve, reject) => {
			const child = spawn("node", [HOST], { env: { ...env, ...extraEnv } });
			const out: Buffer[] = [];
			let stderr = "";
			child.stdout.on("data", chunk => out.push(chunk));
			child.stderr.on("data", chunk => (stderr += chunk));
			child.stdin.on("error", () => {});
			child.on("error", reject);
			child.on("close", code => resolve({ code, stdout: Buffer.concat(out), stderr }));
			child.stdin.end(input);
		});
	const op = async (request: object, bytes: Buffer = Buffer.alloc(0), extraEnv: Record<string, string> = {}) => {
		const run = await start(Buffer.concat([Buffer.from(`${JSON.stringify(request)}\n`), bytes]), extraEnv);
		const at = run.stdout.indexOf(10);
		if (at < 0) throw new Error(`no reply, exit ${run.code}: ${run.stderr}`);
		return { code: run.code, reply: JSON.parse(run.stdout.subarray(0, at).toString()), body: run.stdout.subarray(at + 1) };
	};
	const host = { home, root, env, copyOf, start, op };
	if (kind === "ovnfs") daemons.push(host);
	return host;
}

async function receive(host: Host, source: Source, job: string, extra: object = {}, bundle = source.bundle, env: Record<string, string> = {}) {
	const made = await host.op({
		op: "sync_receive", repo_key: "repo", job_id: job, hub_id: "hub", base: source.base, branch: "main", subdir: "",
		...kind === "ovnfs" ? { host_copy: host.copyOf(source) } : {}, ...extra,
	}, bundle, env);
	// Without this a test of the ovnfs kind passes on the git checkout the launcher falls back to.
	if (made.reply.type === "sync_receive") expect(made.reply.kind).toBe(kind);
	return made;
}
const gitDirOf = (checkout: string) => gitIn(checkout, "rev-parse", "--absolute-git-dir");
const collect = (host: Host, source: Source, job: string, hub = "hub") =>
	host.op({ op: "sync_collect", repo_key: "repo", job_id: job, hub_id: hub, base: source.base });

async function checkoutOf(host: Host, source: Source, job: string): Promise<string> {
	const { reply } = await receive(host, source, job);
	expect(reply.type).toBe("sync_receive");
	return reply.checkout;
}

function commitFile(checkout: string, name: string, text: string, message: string) {
	fs.writeFileSync(path.join(checkout, name), text);
	gitIn(checkout, "add", name);
	gitIn(checkout, "commit", "-qm", message);
	return gitIn(checkout, "rev-parse", "HEAD");
}

// main and side both change kept.txt, so taking one onto the other conflicts.
function diverge(checkout: string) {
	gitIn(checkout, "checkout", "-qb", "side");
	const side = commitFile(checkout, "kept.txt", "side\n", "side");
	gitIn(checkout, "checkout", "-q", "main");
	return { side, main: commitFile(checkout, "kept.txt", "main\n", "main") };
}

// What the hub does with a collect reply: the result commit becomes readable in the source repo.
function takeResult(source: Source, reply: { commit: string; bytes: number }, body: Buffer) {
	expect(body.length).toBe(reply.bytes);
	if (!reply.bytes) return;
	const file = path.join(tempDir(), "result.bundle");
	fs.writeFileSync(file, body);
	gitIn(source.dir, "bundle", "unbundle", file);
}

test("bytes after the first line survive every place the input can be split", async () => {
	const rest = Buffer.from([0, 10, 255, 13, 10, 0xc3, 0x28, 10]);
	const input = Buffer.concat([Buffer.from('{"a":"é"}\r\n'), rest]);
	for (let cut = 1; cut <= input.length; cut++) {
		const stream = new PassThrough();
		const pending = readHeader(stream);
		// Once the stream flows, each write arrives as its own chunk.
		await new Promise(resolve => setImmediate(resolve));
		stream.write(input.subarray(0, cut));
		if (cut < input.length) stream.write(input.subarray(cut));
		stream.end();
		const header = await pending;
		const after = [header.rest];
		for await (const chunk of stream) after.push(chunk);
		expect(header.line.toString()).toBe('{"a":"é"}');
		expect(Buffer.concat(after)).toEqual(rest);
	}
});

test("a launch line starts omp with the same arguments and forwards what follows it", async () => {
	const host = newHost('printf "%s\\n" "$@" > "$HOME/args"\ncat > "$HOME/stdin"\n');
	const launch = { cwd: host.home, model: "provider/model", max_time: "1m", op: "unknown" };
	const run = await host.start(`${JSON.stringify(launch)}\n{"type":"prompt","message":"é"}\n{"type":"abort"}\n`);
	expect(run.code).toBe(0);
	expect(fs.readFileSync(path.join(host.home, "args"), "utf8").trimEnd().split("\n")).toEqual([
		"--mode=rpc", `--cwd=${host.home}`, "--model=provider/model", "--allow-home", "--max-time=1m",
	]);
	expect(fs.readFileSync(path.join(host.home, "stdin"), "utf8")).toBe('{"type":"prompt","message":"é"}\n{"type":"abort"}\n');
});

test("hello reports protocol 2 without starting omp", async () => {
	const host = newHost('[ "$*" = "--version" ] && echo "omp/9.9.9" && exit 0\necho started > "$HOME/started"\n');
	const { code, reply } = await host.op({ op: "hello", cwd: "\u0000" });
	expect(code).toBe(0);
	expect(reply).toMatchObject({ protocol: 2, features: ["sync", "agent", "launch_id", "host_load", "changed_files"], home: host.home, omp: "omp/9.9.9" });
	expect(reply.git).toMatch(/^\d/);
	expect(fs.existsSync(path.join(host.home, "started"))).toBe(false);
});

test("hello names the asked tools that are programs on PATH", async () => {
	const host = newHost();
	const bin = path.join(host.home, "bin");
	fs.mkdirSync(path.join(bin, "folder-tool"), { recursive: true });
	fs.writeFileSync(path.join(bin, "present-tool"), "#!/bin/sh\n", { mode: 0o755 });
	fs.writeFileSync(path.join(bin, "plain-file"), "no", { mode: 0o644 });
	const PATH = `${bin}${path.delimiter}${process.env.PATH}`;
	const { reply } = await host.op({ op: "hello", cwd: "\u0000", tools: ["missing-tool", "present-tool", "plain-file", "folder-tool"] }, undefined, { PATH });
	expect(reply.tools).toEqual(["present-tool"]);
	const bad = await host.op({ op: "hello", cwd: "\u0000", tools: ["../bin/present-tool"] }, undefined, { PATH });
	expect(bad.reply).toMatchObject({ type: "error", code: "invalid_request" });
});

test("host_load measures the machine without starting omp", async () => {
	const host = newHost('echo started > "$HOME/started"\n');
	const { code, reply } = await host.op({ op: "host_load" });
	expect(code).toBe(0);
	expect(reply.cpus).toBe(os.cpus().length);
	// Within a tenth of what this process reads, so that bytes or KB would show.
	expect(Math.abs(reply.mem_total_mb - os.totalmem() / (1 << 20))).toBeLessThan(os.totalmem() / (1 << 20) / 10);
	expect(reply.mem_available_mb).toBeGreaterThan(0);
	expect(reply.mem_available_mb).toBeLessThanOrEqual(reply.mem_total_mb);
	expect(reply.cpu_percent).toBeGreaterThanOrEqual(0);
	expect(reply.cpu_percent).toBeLessThanOrEqual(100);
	expect(fs.existsSync(path.join(host.home, "started"))).toBe(false);
});

async function collectExtras(host: Host, source: Source) {
	const { reply, body } = await collect(host, source, "job");
	expect(reply.type).toBe("sync_collect");
	takeResult(source, reply, body);
	return reply;
}

for (const each of KINDS)
	describe.skipIf(each === "ovnfs" && !hasOvnfs)(`as a ${each} checkout`, () => {
		beforeEach(() => {
			kind = each;
		});

		test("changed_files names committed, uncommitted and new files since the base, without ignored ones", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const ask = async () => (await host.op({ op: "changed_files", job_id: "job", hub_id: "hub", base: source.base })).reply;
			expect(await ask()).toEqual({ type: "changed_files", files: [] });
			commitFile(checkout, "committed.txt", "c\n", "agent");
			fs.writeFileSync(path.join(checkout, "kept.txt"), "edited\n");
			fs.writeFileSync(path.join(checkout, " new file.txt"), "n\n");
			fs.writeFileSync(path.join(checkout, "ignored.txt"), "i\n");
			fs.rmSync(path.join(checkout, "sub", "gone.txt"));
			expect((await ask()).files.sort()).toEqual([" new file.txt", "committed.txt", "kept.txt", "sub/gone.txt"]);
		});

		test("a binary snapshot reaches the checkout byte for byte", async () => {
			const blob = Buffer.from(Array.from({ length: 4096 }, (_, i) => (i * 197 + (i >> 3)) & 0xff));
			const host = newHost(), source = newSource({ "blob.bin": blob });
			const checkout = await checkoutOf(host, source, "job");
			expect(fs.readFileSync(path.join(checkout, "blob.bin"))).toEqual(blob);
		});

		test("two jobs of one repo arriving at once get separate checkouts that may create the same branch", async () => {
			const host = newHost(), source = newSource();
			const [one, two] = await Promise.all([receive(host, source, "one", { subdir: "sub" }), receive(host, source, "two", { branch: "" })]);
			expect(one.reply.type).toBe("sync_receive");
			expect(two.reply.type).toBe("sync_receive");
			expect(one.reply.cwd).toBe(path.join(one.reply.checkout, "sub"));
			expect(gitIn(one.reply.checkout, "symbolic-ref", "--short", "HEAD")).toBe("main");
			expect(gitIn(two.reply.checkout, "rev-parse", "--abbrev-ref", "HEAD")).toBe("HEAD");
			expect(gitIn(two.reply.checkout, "rev-parse", "HEAD")).toBe(source.base);
			expect(gitIn(one.reply.checkout, "remote")).toBe("");
			for (const [checkout, text] of [[one.reply.checkout, "one\n"], [two.reply.checkout, "two\n"]]) {
				gitIn(checkout, "checkout", "-qb", "feature");
				fs.writeFileSync(path.join(checkout, "kept.txt"), text);
				gitIn(checkout, "commit", "-qam", text);
			}
			expect(fs.readFileSync(path.join(one.reply.checkout, "kept.txt"), "utf8")).toBe("one\n");
			expect((await host.op({ op: "sync_have", repo_key: "repo" })).reply.commits).toEqual([source.base]);
			// The host already has the snapshot, so no bundle is sent.
			const three = await receive(host, source, "three", {}, Buffer.alloc(0));
			expect(three.reply.type).toBe("sync_receive");
			expect(fs.readFileSync(path.join(three.reply.checkout, "kept.txt"), "utf8")).toBe("kept\n");
		});

		test("a repeated request returns the checkout as the agent left it, another snapshot is refused", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const committed = commitFile(checkout, "done.txt", "done\n", "agent");
			fs.writeFileSync(path.join(checkout, "kept.txt"), "changed\n");
			fs.writeFileSync(path.join(checkout, "work.txt"), "work\n");
			const again = await receive(host, source, "job");
			expect(again.reply.checkout).toBe(checkout);
			expect(gitIn(checkout, "rev-parse", "HEAD")).toBe(committed);
			expect(fs.readFileSync(path.join(checkout, "kept.txt"), "utf8")).toBe("changed\n");
			expect(fs.readFileSync(path.join(checkout, "work.txt"), "utf8")).toBe("work\n");
			const other = await receive(host, source, "job", { base: "1".repeat(40) });
			expect(other.code).toBe(1);
			expect(other.reply).toMatchObject({ type: "error", op: "sync_receive", code: "job_exists" });
		});

		test("a truncated bundle is an error and leaves nothing of the job", async () => {
			const host = newHost(), source = newSource();
			const { code, reply } = await receive(host, source, "job", {}, source.bundle.subarray(0, source.bundle.length - 30));
			expect(code).toBe(1);
			expect(reply).toMatchObject({ type: "error", code: "bundle_invalid" });
			expect(fs.readdirSync(path.join(host.root, "jobs"))).toEqual([]);
			expect(fs.existsSync(path.join(host.root, "checkouts", "job"))).toBe(false);
			expect(fs.readdirSync(path.join(host.root, "tmp"))).toEqual([]);
			expect(fs.readdirSync(path.join(host.root, "repos", "repo.git", "objects", "pack"))).toEqual([]);
			expect((await host.op({ op: "sync_have", repo_key: "repo" })).reply.commits).toEqual([]);
		});

		test("a checkout that cannot be made leaves no ref, marker or folder of the job", async () => {
			const host = newHost(), source = newSource();
			// The subfolder is a file in the snapshot, which shows only once the files are checked out.
			const { reply } = await receive(host, source, "job", { subdir: "kept.txt" });
			expect(reply).toMatchObject({ type: "error", code: "invalid_request" });
			expect((await host.op({ op: "sync_have", repo_key: "repo" })).reply.commits).toEqual([]);
			expect(fs.readdirSync(path.join(host.root, "jobs"))).toEqual([]);
			expect(fs.readdirSync(path.join(host.root, "checkouts"))).toEqual([]);
			if (kind === "ovnfs") expect(JSON.parse(ovnfs(host.env, "--json", "ls").stdout).checkouts).toEqual([]);
		});

		test("HEAD plus leftovers is the result, whatever the agent did to branches, and host hooks do not run", async () => {
			const host = newHost(), source = newSource();
			const hooks = tempDir();
			for (const hook of ["post-checkout", "pre-commit", "reference-transaction"])
				fs.writeFileSync(path.join(hooks, hook), `#!/bin/sh\ntouch "${hooks}/ran"\n`, { mode: 0o755 });
			fs.writeFileSync(path.join(host.home, ".gitconfig"), `[core]\n\thooksPath = ${hooks}\n`);
			const { reply: made } = await receive(host, source, "job", {}, source.bundle, { GIT_DIR: path.join(host.home, "nowhere") });
			expect(made.type).toBe("sync_receive");
			const checkout: string = made.checkout;
			expect(fs.existsSync(path.join(hooks, "ran"))).toBe(false);
			const inCheckout = (...args: string[]) => gitIn(checkout, "-c", "core.hooksPath=/dev/null", ...args);
			inCheckout("checkout", "-qb", "other");
			fs.writeFileSync(path.join(checkout, "committed.txt"), "committed\n");
			inCheckout("add", "committed.txt");
			inCheckout("commit", "-qm", "agent");
			fs.writeFileSync(path.join(checkout, "untracked.txt"), "untracked\n");
			fs.writeFileSync(path.join(checkout, "ignored.txt"), "ignored\n");
			fs.rmSync(path.join(checkout, "sub", "gone.txt"));
			fs.writeFileSync(path.join(gitDirOf(checkout), "index.lock"), "");

			const { code, reply, body } = await collect(host, source, "job");
			expect(code).toBe(0);
			expect(reply).toMatchObject({ committed_leftovers: true, changed: true, warnings: [] });
			expect(fs.existsSync(path.join(hooks, "ran"))).toBe(false);
			takeResult(source, reply, body);
			expect(gitIn(source.dir, "ls-tree", "-r", "--name-only", reply.commit).split("\n")).toEqual([".gitignore", "committed.txt", "kept.txt", "untracked.txt"]);
			expect(gitIn(source.dir, "log", "-1", "--format=%s", reply.commit)).toBe("Uncommitted work of job");
		});

		test("a reset below the snapshot is a change that needs no bundle", async () => {
			const host = newHost(), source = newSource();
			fs.writeFileSync(path.join(source.dir, "second.txt"), "second\n");
			gitIn(source.dir, "add", "-A");
			gitIn(source.dir, "commit", "-qm", "second");
			const parent = source.base;
			source.base = gitIn(source.dir, "rev-parse", "HEAD");
			gitIn(source.dir, "update-ref", "refs/test/base", source.base);
			const file = path.join(tempDir(), "two.bundle");
			gitIn(source.dir, "bundle", "create", file, "refs/test/base");
			const { reply: made } = await receive(host, source, "job", {}, fs.readFileSync(file));
			expect(made.type).toBe("sync_receive");
			gitIn(made.checkout, "reset", "-q", "--hard", parent);
			const { reply, body } = await collect(host, source, "job");
			expect(reply).toMatchObject({ commit: parent, changed: true, committed_leftovers: false, bytes: 0 });
			expect(body.length).toBe(0);
		});

		test("an agent that changed nothing sends nothing back", async () => {
			const host = newHost(), source = newSource();
			await checkoutOf(host, source, "job");
			const { reply, body } = await collect(host, source, "job");
			expect(reply).toMatchObject({ commit: source.base, changed: false, committed_leftovers: false, bytes: 0, warnings: [] });
			expect(body.length).toBe(0);
		});

		test("another hub cannot collect a checkout", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			fs.writeFileSync(path.join(checkout, "work.txt"), "work\n");
			fs.writeFileSync(path.join(gitDirOf(checkout), "index.lock"), "");
			const { code, reply } = await collect(host, source, "job", "other");
			expect(code).toBe(1);
			expect(reply).toMatchObject({ type: "error", op: "sync_collect", code: "unknown_checkout" });
			expect(fs.existsSync(path.join(gitDirOf(checkout), "index.lock"))).toBe(true);
			expect(gitIn(checkout, "rev-parse", "HEAD")).toBe(source.base);
		});

		test("an unfinished merge is committed as it is, with a warning", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			diverge(checkout);
			expect(() => gitIn(checkout, "merge", "side")).toThrow();
			const { code, reply, body } = await collect(host, source, "job");
			expect(code).toBe(0);
			expect(reply.warnings.join()).toContain("unfinished merge");
			takeResult(source, reply, body);
			expect(gitIn(source.dir, "show", `${reply.commit}:kept.txt`)).toContain("<<<<<<<");
		});

		test("a merge resolved to HEAD's content is still committed as a merge", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const { side, main } = diverge(checkout);
			expect(() => gitIn(checkout, "merge", "side")).toThrow();
			fs.writeFileSync(path.join(checkout, "kept.txt"), "main\n");
			gitIn(checkout, "add", "kept.txt");
			const { reply, body } = await collect(host, source, "job");
			expect(reply).toMatchObject({ committed_leftovers: true, changed: true });
			takeResult(source, reply, body);
			expect(gitIn(source.dir, "log", "-1", "--format=%P", reply.commit).split(" ")).toEqual([main, side]);
		});

		test("a conflicting stash pop is committed with a warning", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			fs.writeFileSync(path.join(checkout, "kept.txt"), "stashed\n");
			gitIn(checkout, "stash", "-q");
			commitFile(checkout, "kept.txt", "main\n", "main");
			expect(() => gitIn(checkout, "stash", "pop")).toThrow();
			const { reply } = await collect(host, source, "job");
			expect(reply.warnings.join()).toContain("unfinished conflict resolution");
		});

		for (const backend of ["--merge", "--apply"])
			test(`a rebase (${backend}) stopped at the first of two commits keeps both`, async () => {
				const host = newHost(), source = newSource();
				const checkout = await checkoutOf(host, source, "job");
				gitIn(checkout, "checkout", "-qb", "onto");
				const onto = commitFile(checkout, "kept.txt", "onto\n", "onto");
				gitIn(checkout, "checkout", "-q", "main");
				commitFile(checkout, "kept.txt", "first\n", "first");
				const tip = commitFile(checkout, "second.txt", "second\n", "second");
				expect(() => gitIn(checkout, "rebase", backend, "onto")).toThrow();
				const { reply, body } = await collect(host, source, "job");
				expect(reply.warnings.join()).toContain("unfinished rebase");
				takeResult(source, reply, body);
				expect(gitIn(source.dir, "log", "-1", "--format=%P", reply.commit).split(" ")).toEqual([onto, tip]);
				expect(gitIn(source.dir, "log", "--format=%s", reply.commit).split("\n")).toEqual(expect.arrayContaining(["first", "second", "onto"]));
				expect(gitIn(source.dir, "show", `${reply.commit}:kept.txt`)).toBe(fs.readFileSync(path.join(checkout, "kept.txt"), "utf8").trim());
				// A continuation collects the same checkout again.
				expect((await collect(host, source, "job")).reply.commit).toBe(reply.commit);
			});

		test("a stopped rebase whose files equal the snapshot still returns the commits from before it", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const tip = commitFile(checkout, "first.txt", "first\n", "first");
			gitIn(checkout, "-c", "sequence.editor=sed -i s/^pick/edit/", "rebase", "-q", "-i", source.base);
			gitIn(checkout, "reset", "-q", "--hard", source.base);
			const { reply, body } = await collect(host, source, "job");
			expect(reply.changed).toBe(true);
			takeResult(source, reply, body);
			expect(gitIn(source.dir, "log", "-1", "--format=%P", reply.commit).split(" ")).toEqual([source.base, tip]);
		});

		test("a finished rebase is collected as the agent left it", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			gitIn(checkout, "checkout", "-qb", "onto");
			commitFile(checkout, "onto.txt", "onto\n", "onto");
			gitIn(checkout, "checkout", "-q", "main");
			commitFile(checkout, "first.txt", "first\n", "first");
			gitIn(checkout, "rebase", "-q", "onto");
			const head = gitIn(checkout, "rev-parse", "HEAD");
			const { reply } = await collect(host, source, "job");
			expect(reply).toMatchObject({ commit: head, committed_leftovers: false, warnings: [] });
		});

		// The subjects of every commit the extras bring to the source repo beyond the snapshot.
		const extraSubjects = (source: Source, extras: string[]) => gitIn(source.dir, "log", "--format=%s", ...extras, `^${source.base}`).split("\n");

		test("a commit made on a side branch during a stopped rebase -r is an extra", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			gitIn(checkout, "checkout", "-qb", "side");
			commitFile(checkout, "side.txt", "side\n", "side");
			gitIn(checkout, "checkout", "-q", "main");
			commitFile(checkout, "kept.txt", "main\n", "main");
			gitIn(checkout, "merge", "-q", "--no-ff", "side", "-m", "merge");
			gitIn(checkout, "checkout", "-qb", "onto", source.base);
			commitFile(checkout, "kept.txt", "onto\n", "onto");
			gitIn(checkout, "checkout", "-q", "main");
			gitIn(checkout, "-c", "sequence.editor=sed -i '/# side$/a break'", "rebase", "-q", "-i", "-r", "onto");
			commitFile(checkout, "extra.txt", "extra\n", "made at the break");
			expect(() => gitIn(checkout, "rebase", "--continue")).toThrow();
			const reply = await collectExtras(host, source);
			expect(extraSubjects(source, reply.extras)).toContain("made at the break");
		});

		for (const backend of ["--merge", "--apply"])
			test(`the autostash of a stopped rebase (${backend}) is an extra`, async () => {
				const host = newHost(), source = newSource();
				const checkout = await checkoutOf(host, source, "job");
				diverge(checkout);
				fs.writeFileSync(path.join(checkout, "sub", "gone.txt"), "dirty\n");
				expect(() => gitIn(checkout, "rebase", backend, "--autostash", "side")).toThrow();
				const reply = await collectExtras(host, source);
				expect(reply.extras.map((id: string) => gitIn(source.dir, "show", `${id}:sub/gone.txt`))).toContain("dirty");
			});

		test("the autostash of a stopped merge is an extra, the same on a second collect", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			diverge(checkout);
			fs.writeFileSync(path.join(checkout, "sub", "gone.txt"), "dirty\n");
			expect(() => gitIn(checkout, "merge", "--autostash", "side")).toThrow();
			const reply = await collectExtras(host, source);
			expect(reply.extras.map((id: string) => gitIn(source.dir, "show", `${id}:sub/gone.txt`))).toContain("dirty");
			expect(gitIn(source.dir, "show", `${reply.commit}:sub/gone.txt`)).toBe("gone");
			const again = (await collect(host, source, "job")).reply;
			expect([again.commit, again.extras]).toEqual([reply.commit, reply.extras]);
		});

		test("the branch a running bisect left is an extra", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			for (const name of ["one", "two", "three"]) commitFile(checkout, `${name}.txt`, `${name}\n`, name);
			gitIn(checkout, "bisect", "start", "HEAD", source.base);
			const reply = await collectExtras(host, source);
			expect(extraSubjects(source, reply.extras)).toContain("three");
			expect(reply.warnings.join()).toContain("three");
		});

		test("the commits a quit rebase had not replayed are an extra", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			diverge(checkout);
			commitFile(checkout, "second.txt", "second\n", "second");
			expect(() => gitIn(checkout, "rebase", "side")).toThrow();
			gitIn(checkout, "rebase", "--quit");
			const reply = await collectExtras(host, source);
			expect(extraSubjects(source, reply.extras)).toEqual(expect.arrayContaining(["main", "second"]));
		});

		test("a commit on another branch is an extra of a job that changed nothing else", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			gitIn(checkout, "checkout", "-qb", "other");
			const left = commitFile(checkout, "left.txt", "left\n", "left\tbehind");
			gitIn(checkout, "checkout", "-q", "main");
			const reply = await collectExtras(host, source);
			expect(reply).toMatchObject({ commit: source.base, changed: false, extras: [left] });
			expect(reply.bytes).toBeGreaterThan(0);
			expect(reply.warnings.join()).toContain(`extra/1 ${left.slice(0, 8)} left behind`);
			expect(extraSubjects(source, reply.extras)).toEqual(["left\tbehind"]);
			expect(gitIn(checkout, "for-each-ref", "refs/supervisor-extra/")).toBe("");
		});

		test("two stacked commits left behind are one extra, the newer", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			gitIn(checkout, "checkout", "-qb", "other");
			commitFile(checkout, "one.txt", "one\n", "one");
			const top = commitFile(checkout, "two.txt", "two\n", "two");
			gitIn(checkout, "branch", "lower", "HEAD~1");
			gitIn(checkout, "checkout", "-q", "main");
			expect((await collectExtras(host, source)).extras).toEqual([top]);
		});

		test("every stash is an extra, not only the newest", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			for (const text of ["older\n", "newer\n"]) {
				fs.writeFileSync(path.join(checkout, "kept.txt"), text);
				gitIn(checkout, "stash", "-q");
			}
			const stashes = gitIn(checkout, "stash", "list", "--format=%H").split("\n");
			const reply = await collectExtras(host, source);
			expect(reply.extras.toSorted()).toEqual(stashes.toSorted());
		});

		test("a commit on the detached HEAD of an added worktree is an extra", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const worktree = path.join(tempDir(), "added");
			gitIn(checkout, "worktree", "add", "-q", "--detach", worktree);
			const made = commitFile(worktree, "made.txt", "made\n", "made in a worktree");
			const reply = await collectExtras(host, source);
			expect(reply.extras).toEqual([made]);
			expect(reply.warnings.join()).not.toContain("uncommitted files");
		});

		test("an added worktree with uncommitted files is named in a warning", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const worktree = path.join(tempDir(), "added");
			gitIn(checkout, "worktree", "add", "-q", "--detach", worktree);
			fs.writeFileSync(path.join(worktree, "loose.txt"), "loose\n");
			const { reply } = await collect(host, source, "job");
			expect(reply.warnings.join()).toContain(`${worktree} that the agent added has uncommitted files`);
		});

		test("the autostash of a merge stopped in an added worktree is an extra", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			diverge(checkout);
			const worktree = path.join(tempDir(), "added");
			gitIn(checkout, "worktree", "add", "-q", "-b", "other", worktree);
			fs.writeFileSync(path.join(worktree, "sub", "gone.txt"), "dirty\n");
			expect(() => gitIn(worktree, "merge", "--autostash", "side")).toThrow();
			const reply = await collectExtras(host, source);
			expect(reply.extras.map((id: string) => gitIn(source.dir, "show", `${id}:sub/gone.txt`))).toContain("dirty");
		});

		test("more than 50 extras are cut to the newest 50 with a warning", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const made = Array.from({ length: 51 }, (_, i) => {
				const id = gitWith({ GIT_COMMITTER_DATE: `${2_000_000_000 + i} +0000` }, checkout, "commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", `b${i}`);
				gitIn(checkout, "update-ref", `refs/heads/b${i}`, id);
				return id;
			});
			const reply = await collectExtras(host, source);
			expect(reply.extras).toEqual(made.slice(1).reverse());
			expect(reply.warnings.join()).toContain("Only the newest 50");
		}, 30_000);

		test("a stopped git am is named and keeps the commits it applied onto", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const { side } = diverge(checkout);
			const patches = tempDir();
			const patch = gitIn(checkout, "format-patch", "-1", "-o", patches, side);
			expect(() => gitIn(checkout, "am", patch)).toThrow();
			const { reply, body } = await collect(host, source, "job");
			expect(reply.warnings.join()).toContain("unfinished git am");
			takeResult(source, reply, body);
			expect(gitIn(source.dir, "log", "--format=%s", reply.commit)).toContain("main");
		});

		test("a checkout without its git folder is reported broken, not read from a repo above it", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			gitIn(host.home, "init", "-q");
			gitIn(host.home, "commit", "-qm", "home", "--allow-empty");
			fs.rmSync(path.join(checkout, ".git"), { recursive: true });
			const { code, reply } = await collect(host, source, "job");
			expect(code).toBe(1);
			expect(reply).toMatchObject({ type: "error", op: "sync_collect", code: "checkout_broken" });
		});

		test("sync_remove deletes only this hub's own checkout folder", async () => {
			const host = newHost(), source = newSource();
			const checkout = await checkoutOf(host, source, "job");
			const remove = (job: string, hub = "hub") => host.op({ op: "sync_remove", job_id: job, hub_id: hub });

			expect((await remove("job", "other")).reply).toMatchObject({ type: "error", code: "not_owned" });
			expect((await remove("../x")).reply).toMatchObject({ type: "error", code: "invalid_request" });
			expect(fs.existsSync(path.join(checkout, "kept.txt"))).toBe(true);

			if (kind === "git") {
				const victim = tempDir();
				fs.writeFileSync(path.join(victim, "precious"), "precious\n");
				fs.renameSync(checkout, `${checkout}-aside`);
				fs.symlinkSync(victim, checkout, "dir");
				expect((await remove("job")).reply).toMatchObject({ type: "error", code: "not_owned" });
				expect(fs.existsSync(path.join(victim, "precious"))).toBe(true);
				fs.unlinkSync(checkout);
				fs.renameSync(`${checkout}-aside`, checkout);
			}

			expect((await remove("job")).reply).toMatchObject({ type: "sync_remove", removed: true });
			// The kernel may still hold the entry of an ovnfs checkout for a moment, so ovnfs is asked.
			if (kind === "git") expect(fs.existsSync(checkout)).toBe(false);
			else expect(JSON.parse(ovnfs(host.env, "--json", "ls").stdout).checkouts).toEqual([]);
			expect(fs.readdirSync(path.join(host.root, "jobs"))).toEqual([]);
			expect((await host.op({ op: "sync_have", repo_key: "repo" })).reply.commits).toEqual([]);
		});
	});

// Every file of a folder with its content, so that any write to it shows. Left out is only what ovnfs keeps
// for every checkout of a folder: its file of remotes, the include of it and the refs fetched from them.
function fingerprint(dir: string): string[] {
	return (fs.readdirSync(dir, { recursive: true }) as string[]).sort().flatMap(name => {
		if (name === ".git/ovnfs-remotes" || /^\.git\/(logs\/)?refs\/remotes\/ovnfs(\/|$)/.test(name)) return [];
		const file = path.join(dir, name), stat = fs.lstatSync(file);
		if (stat.isSymbolicLink()) return [`${name} -> ${fs.readlinkSync(file)}`];
		if (!stat.isFile()) return [name];
		const data = name === ".git/config" ? fs.readFileSync(file, "utf8").replace("[include]\n\tpath = ovnfs-remotes\n", "") : fs.readFileSync(file);
		return [`${name} ${stat.mode} ${Bun.hash(data)}`];
	});
}

describe.skipIf(!hasOvnfs)("the host's own copy under ovnfs", () => {
	beforeEach(() => {
		kind = "ovnfs";
	});

	// A copy somebody works in: other refs, a stash, uncommitted and ignored files, a hook and a linked worktree.
	function usedCopy(host: Host, source: Source) {
		const copy = host.copyOf(source);
		gitIn(copy, "branch", "theirs", "HEAD");
		gitIn(copy, "tag", "v1");
		fs.writeFileSync(path.join(copy, "kept.txt"), "stashed\n");
		gitIn(copy, "stash", "-q");
		gitIn(copy, "config", "core.hooksPath", ".husky");
		fs.writeFileSync(path.join(copy, ".git", "info", "exclude"), "private.txt\n");
		gitIn(copy, "-c", "core.hooksPath=/dev/null", "worktree", "add", "-q", ".wt/feat", "-b", "feat");
		fs.writeFileSync(path.join(copy, "kept.txt"), "uncommitted\n");
		gitIn(copy, "update-index", "--assume-unchanged", "kept.txt");
		fs.writeFileSync(path.join(copy, "private.txt"), "excluded only here\n");
		fs.writeFileSync(path.join(copy, "untracked.txt"), "theirs\n");
		fs.writeFileSync(path.join(copy, ".env"), "A=1\n");
		fs.mkdirSync(path.join(copy, "build"));
		fs.writeFileSync(path.join(copy, "build", "out.o"), "object\n");
		return copy;
	}
	const newIgnoring = () => newSource({ ".gitignore.extra": Buffer.from("") });

	function sourceWithEnv(): Source {
		const source = newIgnoring();
		fs.writeFileSync(path.join(source.dir, ".gitignore"), "ignored.txt\n.env\nbuild/\n.wt/\n");
		gitIn(source.dir, "commit", "-qam", "ignore");
		source.base = gitIn(source.dir, "rev-parse", "HEAD");
		gitIn(source.dir, "update-ref", "refs/test/base", source.base);
		const file = path.join(tempDir(), "base.bundle");
		gitIn(source.dir, "bundle", "create", file, "refs/test/base");
		source.bundle = fs.readFileSync(file);
		return source;
	}

	test("a whole job takes the snapshot, keeps build folders, names kept ignored files and writes nothing to the copy", async () => {
		const host = newHost(), source = sourceWithEnv();
		const copy = usedCopy(host, source);
		const before = fingerprint(copy);
		const { reply: made } = await receive(host, source, "job");
		const checkout: string = made.checkout;

		expect(made.warnings).toEqual([`The job's checkout has ignored files of the host's own copy ${copy}: .env.`]);
		expect(fs.readFileSync(path.join(checkout, "kept.txt"), "utf8")).toBe("kept\n");
		expect(fs.readFileSync(path.join(checkout, "build", "out.o"), "utf8")).toBe("object\n");
		for (const gone of ["untracked.txt", "private.txt", ".wt/feat"]) expect(fs.existsSync(path.join(checkout, gone))).toBe(false);
		expect(gitIn(checkout, "for-each-ref", "--format=%(refname)")).toBe("refs/heads/main");
		expect(gitIn(checkout, "remote")).toBe("");
		expect(gitIn(checkout, "status", "--porcelain")).toBe("");

		fs.writeFileSync(path.join(checkout, "build", "out.o"), "rebuilt\n");
		commitFile(checkout, "done.txt", "done\n", "agent");
		fs.writeFileSync(path.join(checkout, "kept.txt"), "edited\n");
		const reply = await collectExtras(host, source);
		expect(reply).toMatchObject({ changed: true, extras: [] });
		expect(gitIn(source.dir, "show", `${reply.commit}:kept.txt`)).toBe("edited");
		expect((await host.op({ op: "sync_remove", job_id: "job", hub_id: "hub" })).reply.removed).toBe(true);
		expect(JSON.parse(ovnfs(host.env, "--json", "ls").stdout).checkouts).toEqual([]);
		expect(fingerprint(copy)).toEqual(before);
	}, 30_000);

	test("with core.autocrlf on in the copy the job still gets the committed bytes", async () => {
		const host = newHost(), source = newSource();
		const copy = host.copyOf(source);
		gitIn(copy, "config", "core.autocrlf", "true");
		fs.rmSync(path.join(copy, "kept.txt"));
		gitIn(copy, "checkout", "--", "kept.txt");
		expect(fs.readFileSync(path.join(copy, "kept.txt"), "utf8")).toBe("kept\r\n");
		// Older than the index, so git trusts what the index says about it and would not look inside.
		const earlier = new Date(Date.now() - 3_600_000);
		fs.utimesSync(path.join(copy, "kept.txt"), earlier, earlier);
		gitIn(copy, "status");
		const checkout = await checkoutOf(host, source, "job");
		expect(fs.readFileSync(path.join(checkout, "kept.txt"), "utf8")).toBe("kept\n");
	});

	test("a stopped ovnfs daemon is started again for a command and a collection", async () => {
		const host = newHost(), source = newSource();
		const checkout = await checkoutOf(host, source, "job");
		fs.writeFileSync(path.join(checkout, "work.txt"), "work\n");
		ovnfs(host.env, "stop");
		const run = await host.op({ op: "exec", job_id: "job", hub_id: "hub", command: "echo changed > kept.txt", timeout_ms: 20_000 });
		expect(run.body.toString() + JSON.stringify(run.reply)).toContain('"changed_tracked":["kept.txt"]');
		ovnfs(host.env, "stop");
		const reply = await collectExtras(host, source);
		expect(gitIn(source.dir, "ls-tree", "--name-only", reply.commit, "work.txt")).toBe("work.txt");
	}, 30_000);

	test("a checkout whose git file was replaced is reported broken", async () => {
		const host = newHost(), source = newSource();
		const checkout = await checkoutOf(host, source, "job");
		fs.rmSync(path.join(checkout, ".git"));
		gitIn(checkout, "init", "-q");
		expect((await collect(host, source, "job")).reply).toMatchObject({ type: "error", code: "checkout_broken" });
	});

	test("removal leaves a checkout that only has the job's name", async () => {
		const host = newHost(), source = newSource();
		await checkoutOf(host, source, "job");
		const [{ name }] = JSON.parse(ovnfs(host.env, "--json", "ls").stdout).checkouts;
		ovnfs(host.env, "rm", name, "--force");
		ovnfs(host.env, "new", "--name", name, host.copyOf(source));
		expect((await host.op({ op: "sync_remove", job_id: "job", hub_id: "hub" })).reply.removed).toBe(true);
		expect(JSON.parse(ovnfs(host.env, "--json", "ls").stdout).checkouts.map((entry: { name: string }) => entry.name)).toEqual([name]);
	});
});

describe("when ovnfs cannot be used the job runs in a git checkout that says why", () => {
	// An ovnfs that answers as the script says, ahead of any installed one.
	function fakeOvnfs(script: string): string {
		const bin = tempDir();
		fs.writeFileSync(path.join(bin, "ovnfs"), `#!/bin/sh\n${script}`, { mode: 0o755 });
		return `${bin}:${process.env.PATH}`;
	}
	const ready = 'case "$1" in version) echo "ovnfs v0.13.6 go1.27";; ';
	const withoutOvnfs = () => (process.env.PATH ?? "").split(":").filter(dir => !fs.existsSync(path.join(dir, "ovnfs"))).join(":");

	test.each([
		["it is not installed", "not installed", withoutOvnfs, (copy: string) => copy],
		["it is too old", "older than v0.13.6", () => fakeOvnfs('echo "ovnfs v0.12.9 go1.27"\n'), (copy: string) => copy],
		["its daemon is down", "cannot connect to the daemon", () => fakeOvnfs(`${ready}*) echo "cannot connect to the daemon" >&2; exit 1;; esac\n`), (copy: string) => copy],
		["the copy is missing", "does not exist", () => fakeOvnfs(`${ready}*) exit 9;; esac\n`), (copy: string) => `${copy}-gone`],
		["the copy is a subfolder", "not the top of a git checkout", () => fakeOvnfs(`${ready}*) exit 9;; esac\n`), (copy: string) => path.join(copy, "sub")],
		["the copy is another repository", "another repository", () => fakeOvnfs(`${ready}*) exit 9;; esac\n`), (copy: string) => {
			const other = path.join(path.dirname(copy), "other");
			gitIn(path.dirname(copy), "init", "-q", other);
			gitIn(other, "commit", "-qm", "unrelated", "--allow-empty");
			return other;
		}],
	])("%s", async (_row, reason, searchPath, folder) => {
		const host = newHost(), source = newSource();
		const { reply } = await receive(host, source, "job", { host_copy: folder(host.copyOf(source)) }, source.bundle, { PATH: searchPath() });
		expect(reply).toMatchObject({ type: "sync_receive", kind: "git" });
		expect(reply.warnings).toHaveLength(1);
		expect(reply.warnings[0]).toStartWith("ovnfs was not used, the job runs in a git checkout.");
		expect(reply.warnings[0]).toContain(reason);
		expect(fs.readFileSync(path.join(reply.checkout, "kept.txt"), "utf8")).toBe("kept\n");
		// A repeated request says the same.
		expect((await receive(host, source, "job")).reply.warnings).toEqual(reply.warnings);
	});
});
