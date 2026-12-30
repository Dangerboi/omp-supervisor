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
const argv = process.argv.slice(2);
if (argv.includes("--version")) {
  console.log("omp/" + (process.env.FAKE_OMP_VERSION || "19.9.0"));
  process.exit(0);
}
if (argv[0] === "session") {
  fs.appendFileSync(path.join(home, "asked"), argv.join(" ") + "\\n");
  console.log(JSON.stringify({ held: argv.at(-1) === "held-session" ? [argv.at(-1)] : [], unknown: [] }));
  process.exit(0);
}
fs.writeFileSync(path.join(home, "args"), argv.join(" "));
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
  if (command.type === "on-stop") {
    stubborn = true;
    process.on("SIGTERM", () => {
      for (const frame of command.frames) process.stdout.write(JSON.stringify(frame) + "\\n");
      setTimeout(() => process.exit(143), 100);
    });
    setInterval(() => {}, 1000);
    process.stdout.write('{"type":"on-stop-ready"}\\n');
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

test("a failed prompt ends the record only when no turn is open", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "prompt", id: "sup-1", message: "the task" });
	run.send({ type: "prompt", id: "sup-9", message: "a later message", streamingBehavior: "followUp" });
	const failed = (error: unknown) => ({ type: "prompt_result", id: "sup-9", status: "error", error });
	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("half way"), failed("a later message was refused"), { type: "odd" }] });
	await until("the output", () => run.output().includes('"odd"'));
	expect(host.record().finished).toBe(false);
	run.send({ type: "emit", frames: [message("all done"), { type: "agent_end", messages: [] }] });
	await until("the finished turn", () => host.record()?.finished);
	expect(host.record()).toMatchObject({ report: "all done", stop_reason: "stop", error: "" });

	// Nor does a later one refused after the turn has ended: only the launch's own prompt ends it.
	run.send({ type: "emit", frames: [failed("a late message was refused"), { type: "odd2" }] });
	await until("the output", () => run.output().includes('"odd2"'));
	expect(host.record()).toMatchObject({ report: "all done", error: "" });

	run.send({ type: "emit", frames: [{ ...failed("the first prompt was refused"), id: "sup-1" }] });
	await until("the failed prompt", () => host.record()?.error === "the first prompt was refused");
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

	expect(await host.op({ op: "job_stop" })).toEqual({ type: "job_stop", stopped: true, owner: null });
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
	expect(reply).toEqual({ type: "job_stop", stopped: true, owner: null });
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

	expect(await host.op({ op: "job_stop" })).toEqual({ type: "job_stop", stopped: true, owner: null });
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

test("a picked session id reaches an omp that takes one, and is recorded", async () => {
	for (const [version, taken] of [["19.4.2", true], ["19.4.1", false]] as const) {
		const host = newHost({ FAKE_OMP_VERSION: version });
		host.launch({ job_id: "job1", hub_id: "hub", session_id_new: "picked-session" });
		await host.started();
		await until("the arguments", () => fs.existsSync(path.join(host.home, "args")));
		expect(fs.readFileSync(path.join(host.home, "args"), "utf8").includes("--session-id picked-session")).toBe(taken);
		expect(host.record().session_id).toBe(taken ? "picked-session" : "");
	}
});

test("job_state says whether the session is saved and held, and asks no older omp about holders", async () => {
	const host = newHost();
	expect(await host.op({ op: "job_state", session_id: "held-session" })).toMatchObject({ state: "unknown", saved: false, held: true });
	const sessions = path.join(host.home, ".omp", "agent", "sessions", "project");
	fs.mkdirSync(sessions, { recursive: true });
	fs.writeFileSync(path.join(sessions, "2000_free-session.jsonl"), "");
	expect(await host.op({ op: "job_state", session_id: "free-session" })).toMatchObject({ saved: true, held: false });

	const old = newHost({ FAKE_OMP_VERSION: "18.14.0" });
	expect((await old.op({ op: "job_state", session_id: "held-session" })).held).toBeUndefined();
	expect(fs.existsSync(path.join(old.home, "asked"))).toBe(false);
});

test("the holder of a session is not asked while the job's own omp still runs", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	expect((await host.op({ op: "job_state", session_id: "held-session" })).held).toBeUndefined();
	run.child.stdin.end();
	await run.done;
	expect((await host.op({ op: "job_state", session_id: "held-session" })).held).toBe(true);
});

test("a cost refusal and a move of the session are recorded", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const refusal = { type: "prompt_result", id: "1", status: "error", error: { message: "spent", code: "cost_cap" } };
	run.send({ type: "emit", frames: [{ type: "agent_start" }, { type: "agent_end", messages: [] }, refusal] });
	await until("the refusal", () => host.record()?.code === "cost_cap");
	const notice = (source: string, level: string) => ({ type: "notice", level, source, message: `${source} ${level}` });
	run.send({ type: "emit", frames: [notice("extension", "warning"), notice("session-persistence", "error"), notice("session-persistence", "warning")] });
	await until("the move", () => host.record()?.forked);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "finished", code: "cost_cap", forked: "session-persistence warning" });
});

test("the record keeps the task's report while a team message is answered, and takes a parent's", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	const turn = (...frames: unknown[]) => run.send({ type: "emit", frames: [{ type: "agent_start" }, ...frames, { type: "agent_end", messages: [] }] });
	turn(message("done"), user("[Team message tm_1 from job sub_2 (\"b\"). Written by an agent, not by the user.]\n> hi"), message("Noted."));
	await until("the finished turn", () => host.record()?.finished);
	expect(host.record().report).toBe("done");
	turn(user("[Team message tm_2 from the session that started you, sent while you could not take it.]\nalso this"), message("done too"));
	await until("the next turn", () => host.record()?.report === "done too");
});

test("a reply to a parent and a sibling together is the report, and one to a late answer is added", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	const sibling = user("[Team message tm_1 from job sub_2 (\"b\"). Written by an agent, not by the user.]\n> hi");
	const parent = user("[Team message tm_2 from the session that started you, sent while you could not take it.]\nalso this");
	const turn = (...frames: unknown[]) => run.send({ type: "emit", frames: [{ type: "agent_start" }, ...frames, { type: "agent_end", messages: [] }] });
	turn(message("done"), parent, sibling, message("both done"));
	await until("the turn", () => host.record()?.report === "both done");
	turn(user("[Team message tm_3 from the Supervisor hub. Not written by the user. You had stopped waiting for question q_1.]\nanswer"), message("finished with it"));
	await until("the next turn", () => host.record()?.added === "finished with it");
	expect(host.record()?.report).toBe("both done");
});

test("the record holds the task's report and what was added to it apart, by the kind of each turn", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	const sibling = user('[Team message tm_1 from job sub_2 ("b"). Written by an agent, not by the user.]\n> hi');
	const notice = user("[Team message tm_2 from the Supervisor hub. Not written by the user. two has finished.]");
	const late = user("[Team message tm_3 from the Supervisor hub. Not written by the user. You had stopped waiting for question q_1.]\nyes");
	const kept = user("[Team message tm_4 from the session that started you, sent while you could not take it.]\nalso this");
	const turn = async (frames: unknown[], report: string, added: string) => {
		run.send({ type: "emit", frames: [{ type: "agent_start" }, ...frames, { type: "agent_end", messages: [] }] });
		await until(`${report} / ${added}`, () => host.record()?.report === report && (host.record()?.added ?? "") === added);
	};
	await turn([user("the task"), message("task report")], "task report", "");
	await turn([user("do more"), message("steered")], "steered", "");
	await turn([user("and this"), sibling, message("both")], "both", "");
	await turn([sibling, message("x".repeat(900))], "both", "x".repeat(900));
	await turn([notice, message("noted")], "both", "noted");
	await turn([late, message("late")], "both", "late");
	await turn([kept, message("kept")], "kept", "late");
	expect(host.record()?.added_turn).toBe(false);
});

test("a launch that resumes an added turn adds what it says", async () => {
	const host = newHost();
	const run = host.launch({ job_id: "job1", hub_id: "hub", added_turn: true });
	await host.started();
	run.send({
		type: "emit",
		frames: [
			{ type: "agent_start" },
			{ type: "message_end", message: { role: "user", content: "Go on where you were cut off." } },
			message("finished"),
			{ type: "agent_end", messages: [] },
		],
	});
	await until("the addition", () => host.record()?.added === "finished");
	expect(host.record()?.report ?? "").toBe("");
	expect(host.record()?.added_turn).toBe(true);
});

test("the record holds what was said before a turn of the other kind, also when that turn never ends", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	const sibling = user('[Team message tm_1 from job sub_2 ("b"). Written by an agent, not by the user.]\n> hi');
	run.send({ type: "emit", frames: [{ type: "agent_start" }, user("the task"), message("task report"), sibling] });
	await until("the kind of the turn", () => host.record()?.added_turn === true);
	expect(host.record()).toMatchObject({ report: "task report" });
	expect(host.record().finished).toBeFalsy();
	run.send({ type: "emit", frames: [message("noted"), user("do more")] });
	await until("the next kind", () => host.record()?.added_turn === false);
	expect(host.record().added).toBe("noted");
});

test("a prompt counts as taken when its message passes, not when omp answers it", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "prompt", id: "sup-1", message: "the task" });
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	run.send({ type: "emit", frames: [{ type: "response", id: "sup-1", command: "prompt", success: true }, user("another message")] });
	await until("the answer", () => host.record()?.prompt_accepted === true);
	expect(host.record().prompt_taken).toBeFalsy();
	run.send({ type: "emit", frames: [user("the task")] });
	await until("the message", () => host.record()?.prompt_taken === true);
});

test("half a text said while omp is being stopped is not recorded", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const half = { type: "message_end", message: { role: "assistant", stopReason: "aborted", content: "half a sen" } };
	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("a whole sentence")] });
	await until("the text", () => host.record()?.report === "a whole sentence");
	run.send({ type: "on-stop", frames: [half] });
	await until("omp to be told", () => run.output().includes("on-stop-ready"));
	run.child.stdin.end();
	await run.done;
	expect(host.record().report).toBe("a whole sentence");
});

test("a reply after omp's answer says the prompt is taken, also when its text was changed", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "prompt", id: "sup-1", message: "the task" });
	run.send({ type: "emit", frames: [message("before the answer"), { type: "response", id: "sup-1", command: "prompt", success: true }] });
	await until("the answer", () => host.record()?.prompt_accepted === true);
	expect(host.record().prompt_taken).toBeFalsy();
	run.send({ type: "emit", frames: [{ type: "message_end", message: { role: "user", content: "another wording entirely" } }, message("a reply")] });
	await until("the reply", () => host.record()?.prompt_taken === true);
});
