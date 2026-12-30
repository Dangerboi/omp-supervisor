import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { cleanup, newHost as newJobHost, spawnHost } from "./omp-rpc-host-harness";

setDefaultTimeout(30_000);
const LIMIT = 256 * 1024;
afterEach(cleanup);

// omp on the host: it notes its arguments and the appended prompt, and ends when its input closes.
const FAKE_OMP = `#!/usr/bin/env node
const fs = require("fs"), path = require("path");
const argv = process.argv.slice(2);
if (argv.includes("--version")) {
  console.log("omp/19.9.0");
  process.exit(0);
}
const flag = argv.find(arg => arg.startsWith("--append-system-prompt="));
const prompt = flag ? fs.readFileSync(flag.slice(23), "utf8") : null;
fs.writeFileSync(path.join(process.env.HOME, "started"), JSON.stringify({ argv, prompt, file: flag?.slice(23) }));
process.stdout.write('{"type":"ready"}\\n');
process.stdin.resume().on("end", () => process.exit(0));
`;

function newHost() {
	const { home, env } = newJobHost({ omp: FAKE_OMP });
	const jobs = path.join(home, ".omp", "supervisor-host", "jobs");
	fs.mkdirSync(jobs, { recursive: true });
	fs.writeFileSync(path.join(jobs, "job-1.json"), JSON.stringify({ hub_id: "hub-1", repo_key: "repo-1" }));

	/** One launcher process: the first line, then the bytes; its input stays open until close(). */
	const open = (request: object, bytes?: Buffer) => {
		const run = spawnHost(env, request, bytes, home);
		const ended = Promise.withResolvers<{ code: number | null; out: string; err: string }>();
		const ready = Promise.withResolvers<void>();
		run.child.stdout.on("data", () => run.out().includes('"ready"') && ready.resolve());
		run.done.then(code => {
			ready.resolve();
			ended.resolve({ code, out: run.out(), err: run.err() });
		});
		return { ready: ready.promise, ended: ended.promise, close: () => run.child.stdin.end() };
	};
	const store = async (text: Buffer, extra: object = {}) => {
		const run = open({ op: "agent_prompt", job_id: "job-1", hub_id: "hub-1", bytes: text.length, ...extra }, text);
		run.close();
		const { out } = await run.ended;
		return JSON.parse(out) as { type: string; stored?: boolean; code?: string; message?: string };
	};
	const launch = (text: Buffer) =>
		open({
			cwd: home,
			job_id: "job-1",
			hub_id: "hub-1",
			tools: "read,bash",
			agent: { prompt_sha256: createHash("sha256").update(text).digest("hex") },
		});
	const started = () =>
		JSON.parse(fs.readFileSync(path.join(home, "started"), "utf8")) as { argv: string[]; prompt: string; file: string };
	return { home, record: path.join(jobs, "job-1.prompt"), open, store, launch, started };
}

test("a stored prompt reaches omp from a file of the launch, which goes when omp ends", async () => {
	const host = newHost();
	const text = Buffer.from("é".repeat(LIMIT / 2));
	expect(await host.store(text)).toMatchObject({ type: "agent_prompt", stored: true });
	expect(fs.statSync(host.record).mode & 0o777).toBe(0o600);

	const run = host.launch(text);
	await run.ready;
	const got = host.started();
	expect(got.prompt).toBe(text.toString());
	expect(got.argv).toContain("--tools=read,bash");
	expect(got.file).not.toBe(host.record);
	run.close();
	await run.ended;
	expect(fs.existsSync(got.file)).toBe(false);
	expect(fs.existsSync(host.record)).toBe(true);
});

test("omp does not start without the prompt the launch names", async () => {
	const host = newHost();
	for (const stored of [undefined, Buffer.from("another agent")]) {
		if (stored) await host.store(stored);
		const run = host.launch(Buffer.from("this agent"));
		const { code, err } = await run.ended;
		expect(code).toBe(1);
		expect(err).toContain("does not hold the agent prompt");
		expect(fs.existsSync(path.join(host.home, "started"))).toBe(false);
	}
});

test("a prompt that is too large, cut short or from another hub is not stored", async () => {
	const host = newHost();
	for (const [text, extra, message] of [
		[Buffer.alloc(LIMIT + 1, "x"), {}, "over the limit"],
		[Buffer.from("short"), { bytes: 6 }, "arrived with 5 of 6 bytes"],
		[Buffer.from("mine"), { hub_id: "hub-2" }, "no checkout of job job-1 from this hub"],
	] as const) {
		const reply = await host.store(text, extra);
		expect(reply.type).toBe("error");
		expect(reply.message).toContain(message);
		expect(fs.existsSync(host.record)).toBe(false);
	}
});

test("removing the checkout removes the stored prompt", async () => {
	const host = newHost();
	await host.store(Buffer.from("gone with it"));
	const run = host.open({ op: "sync_remove", job_id: "job-1", hub_id: "hub-1" });
	run.close();
	expect(JSON.parse((await run.ended).out)).toMatchObject({ removed: true });
	expect(fs.existsSync(host.record)).toBe(false);
});
