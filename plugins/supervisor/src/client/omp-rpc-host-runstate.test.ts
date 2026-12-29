import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { type ChildProcess, spawn } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { runState } from "./omp-rpc-host.mjs";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
const dirs: string[] = [];
const children: ChildProcess[] = [];
const pids: string[] = [];
afterEach(() => {
	for (const child of children.splice(0)) child.kill("SIGKILL");
	// Only ids this test's fakes wrote.
	for (const file of pids.splice(0)) {
		if (!fs.existsSync(file)) continue;
		for (const pid of fs.readFileSync(file, "utf8").split("\n").map(Number)) if (pid > 1 && alive(pid)) process.kill(pid, "SIGKILL");
	}
	for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

// omp on the host: it writes what a command file in its home tells it to and keeps running until its
// input closes.
const FAKE_OMP = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const home = process.env.HOME;
if (process.argv.includes("--version")) process.exit(0);
fs.appendFileSync(path.join(home, "omps"), process.pid + "\\n");
fs.writeFileSync(path.join(home, "marker"), process.env.OMP_SUPERVISOR_RUN || "none");
let stubborn = false;
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  const command = JSON.parse(line);
  if (command.type === "emit") for (const frame of command.frames) process.stdout.write(typeof frame === "string" ? frame + "\\n" : JSON.stringify(frame) + "\\n");
  if (command.type === "flood") {
    for (let i = 0; i < 64; i++) process.stdout.write(JSON.stringify({ type: "message_update", text: "x".repeat(16384) }) + "\\n");
    process.stdout.write(JSON.stringify({ type: "message_end", message: { role: "assistant", stopReason: "stop", content: "after the flood" } }) + "\\n");
    process.stdout.write(JSON.stringify({ type: "agent_end", messages: [] }) + "\\n");
  }
  if (command.type === "stubborn") {
    stubborn = true;
    process.on("SIGTERM", () => {});
    setInterval(() => {}, 1000);
    process.stdout.write('{"type":"stubborn"}\\n');
  }
  if (command.type === "background") {
    const child = cp.spawn("sleep", ["600"], { detached: true, stdio: "ignore" });
    child.unref();
    fs.appendFileSync(path.join(home, "background"), child.pid + "\\n");
  }
}).on("close", () => stubborn || process.exit(0));
`;

function alive(pid: number) {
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

// The launcher and omp are other processes that only leave files behind, so there is no event to await.
async function until<T>(what: string, ready: () => T | undefined | false): Promise<T> {
	for (let attempt = 0; attempt < 1000; attempt++) {
		const got = ready();
		if (got) return got;
		await Bun.sleep(10);
	}
	throw new Error(`timed out waiting for ${what}`);
}

function newHost(extraEnv: Record<string, string> = {}) {
	const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-runstate-")));
	dirs.push(home);
	pids.push(path.join(home, "omps"), path.join(home, "background"));
	const omp = path.join(home, "fake-omp");
	fs.writeFileSync(omp, FAKE_OMP, { mode: 0o755 });
	const root = path.join(home, ".omp", "supervisor-host");
	const checkout = path.join(root, "checkouts", "job1");
	fs.mkdirSync(checkout, { recursive: true });
	fs.mkdirSync(path.join(root, "jobs"));
	fs.writeFileSync(path.join(root, "jobs", "job1.json"), JSON.stringify({ hub_id: "hub", job_id: "job1" }));
	const env = { PATH: process.env.PATH, HOME: home, USERPROFILE: home, OMP_BIN: omp, ...extraEnv };
	const launch = (fields: object = { job_id: "job1", hub_id: "hub" }) => {
		const child = spawn("node", [HOST], { env });
		children.push(child);
		const out: Buffer[] = [];
		let stderr = "";
		child.stderr.on("data", chunk => (stderr += chunk));
		child.stdin.on("error", () => {});
		const { promise: done, resolve } = Promise.withResolvers<number | null>();
		child.on("close", code => resolve(code));
		child.stdin.write(`${JSON.stringify({ cwd: checkout, max_time: "5m", ...fields })}\n`);
		const send = (command: object) => child.stdin.write(`${JSON.stringify(command)}\n`);
		child.stdout.on("data", chunk => out.push(chunk));
		return { child, done, send, output: () => Buffer.concat(out).toString(), stderr: () => stderr };
	};
	const op = async (request: object, atReply?: () => void) => {
		const child = spawn("node", [HOST], { env });
		children.push(child);
		let stdout = "";
		child.stdout.on("data", chunk => {
			if (!stdout) atReply?.();
			stdout += chunk;
		});
		const { promise, resolve } = Promise.withResolvers<number | null>();
		child.on("close", resolve);
		child.stdin.end(`${JSON.stringify({ job_id: "job1", hub_id: "hub", ...request })}\n`);
		await promise;
		return JSON.parse(stdout.split("\n")[0]);
	};
	const record = () => {
		try {
			return JSON.parse(fs.readFileSync(path.join(root, "jobs", "job1.run.json"), "utf8"));
		} catch {
			return undefined;
		}
	};
	const ompPids = () => (fs.existsSync(path.join(home, "omps")) ? fs.readFileSync(path.join(home, "omps"), "utf8").trim().split("\n").map(Number) : []);
	const started = (count = 1) => until(`omp ${count}`, () => ompPids().length >= count && record()?.omp === ompPids()[count - 1]);
	return { home, root, launch, op, record, ompPids, started };
}

const state = (sessionId: string) => ({ id: "1", type: "response", command: "get_state", success: true, data: { sessionId } });
const message = (text: string, stopReason = "stop", errorMessage?: string) => ({
	type: "message_end",
	message: { role: "assistant", stopReason, errorMessage, content: [{ type: "text", text }] },
});

test("a job's launch marks omp and records its session and finished turn, passing the output on as it is", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const first = host.record();
	expect(fs.readFileSync(path.join(host.home, "marker"), "utf8")).toBe(first.token);
	expect(runState("job1", host.home).state).toBe("running");

	const frames = [state("session-1"), { type: "agent_start" }, '{"type":"odd",  "spacing": "kept é"}', message("done é"), { type: "agent_end", messages: [] }];
	run.send({ type: "emit", frames });
	await until("the finished turn", () => host.record()?.finished);
	const sent = frames.map(frame => `${typeof frame === "string" ? frame : JSON.stringify(frame)}\n`).join("");
	await until("the output", () => run.output().length >= sent.length);
	expect(run.output()).toBe(sent);
	expect(host.record()).toMatchObject({ session_id: "session-1", report: "done é", stop_reason: "stop", error: "" });

	run.send({ type: "emit", frames: [{ type: "agent_start" }] });
	await until("the next turn", () => host.record()?.finished === false);
	expect((await host.op({ op: "job_state" })).state).toBe("running");

	run.send({ type: "emit", frames: [message("", "error", "429"), { type: "agent_end", isTerminal: false, messages: [] }] });
	run.send({ type: "emit", frames: [{ type: "prompt_result", status: "done" }] });
	await until("the output of the retried turn", () => run.output().includes("prompt_result"));
	expect(host.record().finished).toBe(false);

	run.child.stdin.end();
	expect(await run.done).toBe(0);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "stopped", session_id: "session-1", exit_code: 0 });
});

test("a turn that ends in chunks or in an error is recorded", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const data = (text: string) => Buffer.from(text).toString("base64");
	const chunk = (index: number, text: string) => ({ type: "rpc_chunk", chunkId: "c", index, count: 2, byteLength: 1, data: data(text) });
	run.send({ type: "emit", frames: [{ type: "agent_start" }, chunk(0, '{"type":"agent_end","messages":['), chunk(1, "]}")] });
	await until("the chunked end", () => host.record()?.finished);

	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("half", "error", "the model broke"), { type: "agent_end", messages: [] }] });
	await until("the failed turn", () => host.record()?.error === "the model broke");
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "finished", stop_reason: "error", report: "half" });
});

test("a launch without a job leaves no marker or record", async () => {
	const host = newHost();
	const run = host.launch({});
	const marker = path.join(host.home, "marker");
	await until("omp", () => fs.existsSync(marker) && fs.readFileSync(marker, "utf8") !== "");
	run.child.stdin.end();
	await run.done;
	expect(fs.readFileSync(path.join(host.home, "marker"), "utf8")).toBe("none");
	expect(host.record()).toBeUndefined();
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "unknown" });
});

test("job_stop ends the launcher, omp and what omp left behind, and only for the job's own hub", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "background" });
	const background = await until("the background process", () => {
		const file = path.join(host.home, "background");
		return fs.existsSync(file) && Number(fs.readFileSync(file, "utf8"));
	});

	expect(await host.op({ op: "job_stop", hub_id: "other" })).toMatchObject({ type: "error", code: "unknown_checkout" });
	expect(await host.op({ op: "job_state", hub_id: "other" })).toMatchObject({ type: "error", code: "unknown_checkout" });
	expect(alive(host.ompPids()[0])).toBe(true);

	expect(await host.op({ op: "job_stop" })).toEqual({ type: "job_stop", stopped: true });
	expect(alive(host.ompPids()[0])).toBe(false);
	expect(alive(background)).toBe(false);
	expect(run.child.exitCode !== null || run.child.signalCode !== null || !alive(run.child.pid!)).toBe(true);
	expect((await host.op({ op: "job_state" })).state).toBe("stopped");
});

test("job_stop answers only once omp is gone", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "stubborn" });
	await until("the stubborn omp", () => run.output().includes("stubborn"));
	let aliveAtReply: boolean | undefined;
	const reply = await host.op({ op: "job_stop" }, () => (aliveAtReply = alive(host.ompPids()[0])));
	expect(aliveAtReply).toBe(false);
	expect(reply).toEqual({ type: "job_stop", stopped: true });
});

test("job_stop ends what a killed launcher left behind", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "background" });
	const background = await until("the background process", () => {
		const file = path.join(host.home, "background");
		return fs.existsSync(file) && Number(fs.readFileSync(file, "utf8"));
	});
	run.child.kill("SIGKILL");
	await run.done;
	await until("omp to end with its input", () => !alive(host.ompPids()[0]));
	expect(alive(background)).toBe(true);

	expect(await host.op({ op: "job_stop" })).toEqual({ type: "job_stop", stopped: true });
	expect(alive(background)).toBe(false);
});

test("a second launch of a job stops the earlier omp before its own starts", async () => {
	const host = newHost();
	const earlier = host.launch();
	await host.started();
	const first = host.ompPids()[0];
	const token = host.record().token;
	earlier.send({ type: "emit", frames: [{ type: "agent_start" }, message("the earlier turn"), { type: "agent_end", messages: [] }] });
	await until("the earlier finished turn", () => host.record()?.finished);
	host.launch({ job_id: "job1", hub_id: "hub", session_id: "session-1" });
	await host.started(2);
	expect(alive(first)).toBe(false);
	expect(host.record().token).not.toBe(token);
	expect(host.record().session_id).toBe("session-1");
	expect(host.record().finished).toBeUndefined();
	expect(host.record().report).toBeUndefined();
});

test("output that breaks does not stop the record, and ends the launcher as a lost connection", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.child.stdout.destroy();
	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("unheard"), { type: "agent_end", messages: [] }] });
	await until("the finished turn", () => host.record()?.finished);
	expect(host.record().report).toBe("unheard");
	run.child.stdin.end();
	expect(await run.done).toBe(255);
});

test("output nobody reads is given up, so that omp can finish its turn", async () => {
	const host = newHost({ OMP_SUPERVISOR_STALL_MS: "200" });
	const run = host.launch();
	await host.started();
	run.child.stdout.pause();
	run.send({ type: "flood" });
	await until("the finished turn", () => host.record()?.finished);
	expect(host.record().report).toBe("after the flood");
});
