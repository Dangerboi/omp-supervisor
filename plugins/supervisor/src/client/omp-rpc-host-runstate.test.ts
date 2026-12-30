import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import * as fs from "node:fs";
import * as path from "node:path";
import { runState } from "./omp-rpc-host.mjs";
import { alive, cleanup, newHost as newJobHost, until } from "./omp-rpc-host-harness";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
afterEach(cleanup);

function newHost(env: Record<string, string> = {}) {
	const host = newJobHost({ env });
	const checkout = host.addJob("job1");
	const launch = (fields: object = { job_id: "job1", hub_id: "hub" }) => host.start({ cwd: checkout, max_time: "5m", ...fields });
	const op = async (request: object, atReply?: () => void) => {
		const run = host.start({ job_id: "job1", hub_id: "hub", ...request });
		if (atReply) run.child.stdout.once("data", atReply);
		run.child.stdin.end();
		await run.done;
		return JSON.parse(run.out().split("\n")[0]);
	};
	// What the launcher answers the hub about the job's record.
	const record = () => op({ op: "job_state" });
	// The record's file, for what only the host itself reads: the launch's token and omp's process.
	const saved = () => {
		try {
			return JSON.parse(fs.readFileSync(path.join(host.root, "jobs", "job1.run.json"), "utf8"));
		} catch {
			return undefined;
		}
	};
	const ompPids = () => host.pids("omps");
	const started = (count = 1) => until(`omp ${count}`, () => ompPids().length >= count && saved()?.omp === ompPids()[count - 1]);
	return { home: host.home, launch, op, record, saved, ompPids, started };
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
	const first = host.saved();
	expect(fs.readFileSync(path.join(host.home, "marker"), "utf8")).toBe(first.token);
	expect(runState("job1", host.home).state).toBe("running");

	const frames = [state("session-1"), { type: "agent_start" }, '{"type":"odd",  "spacing": "kept é"}', message("done é"), { type: "agent_end", messages: [] }];
	run.send({ type: "emit", frames });
	await until("the finished turn", async () => (await host.record()).state === "finished");
	const sent = frames.map(frame => `${typeof frame === "string" ? frame : JSON.stringify(frame)}\n`).join("");
	await until("the output", () => run.out().length >= sent.length);
	expect(run.out()).toBe(sent);
	expect(await host.record()).toMatchObject({ session_id: "session-1", report: "done é", stop_reason: "stop", error: "" });

	run.send({ type: "emit", frames: [{ type: "agent_start" }] });
	await until("the next turn", async () => (await host.record()).state === "running");
	expect((await host.op({ op: "job_state" })).state).toBe("running");

	run.send({ type: "emit", frames: [message("", "error", "429"), { type: "agent_end", isTerminal: false, messages: [] }] });
	run.send({ type: "emit", frames: [{ type: "prompt_result", status: "done" }] });
	await until("the output of the retried turn", () => run.out().includes("prompt_result"));
	expect((await host.record()).state).toBe("running");

	run.child.stdin.end();
	expect(await run.done).toBe(0);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "stopped", session_id: "session-1" });
});

test("a turn that ends in chunks or in an error is recorded", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const data = (text: string) => Buffer.from(text).toString("base64");
	const chunk = (index: number, text: string) => ({ type: "rpc_chunk", chunkId: "c", index, count: 2, byteLength: 1, data: data(text) });
	run.send({ type: "emit", frames: [{ type: "agent_start" }, chunk(0, '{"type":"agent_end","messages":['), chunk(1, "]}")] });
	await until("the chunked end", async () => (await host.record()).state === "finished");

	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("half", "error", "the model broke"), { type: "agent_end", messages: [] }] });
	await until("the failed turn", async () => (await host.record()).error === "the model broke");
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
	await until("the output", () => run.out().includes('"odd"'));
	expect((await host.record()).state).toBe("running");
	run.send({ type: "emit", frames: [message("all done"), { type: "agent_end", messages: [] }] });
	await until("the finished turn", async () => (await host.record()).state === "finished");
	expect(await host.record()).toMatchObject({ report: "all done", stop_reason: "stop", error: "" });

	// Nor does a later one refused after the turn has ended: only the launch's own prompt ends it.
	run.send({ type: "emit", frames: [failed("a late message was refused"), { type: "odd2" }] });
	await until("the output", () => run.out().includes('"odd2"'));
	expect(await host.record()).toMatchObject({ report: "all done", error: "" });

	run.send({ type: "emit", frames: [{ ...failed("the first prompt was refused"), id: "sup-1" }] });
	await until("the failed prompt", async () => (await host.record()).error === "the first prompt was refused");
});

test("a launch without a job leaves no marker or record", async () => {
	const host = newHost();
	const run = host.launch({});
	const marker = path.join(host.home, "marker");
	await until("omp", () => fs.existsSync(marker) && fs.readFileSync(marker, "utf8") !== "");
	run.child.stdin.end();
	await run.done;
	expect(fs.readFileSync(path.join(host.home, "marker"), "utf8")).toBe("none");
	expect(host.saved()).toBeUndefined();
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
	await until("the stubborn omp", () => run.out().includes("stubborn"));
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
	const { token } = host.saved();
	earlier.send({ type: "emit", frames: [{ type: "agent_start" }, message("the earlier turn"), { type: "agent_end", messages: [] }] });
	await until("the earlier finished turn", async () => (await host.record()).state === "finished");
	host.launch({ job_id: "job1", hub_id: "hub", session_id: "session-1" });
	await host.started(2);
	expect(alive(first)).toBe(false);
	expect(host.saved().token).not.toBe(token);
	expect((await host.record()).session_id).toBe("session-1");
	expect((await host.record()).state).toBe("running");
	expect((await host.record()).report).toBeUndefined();
});

test("output that breaks does not stop the record, and ends the launcher as a lost connection", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.child.stdout.destroy();
	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("unheard"), { type: "agent_end", messages: [] }] });
	await until("the finished turn", async () => (await host.record()).state === "finished");
	expect((await host.record()).report).toBe("unheard");
	run.child.stdin.end();
	expect(await run.done).toBe(255);
});

test("a picked session id reaches an omp that takes one, and is recorded", async () => {
	for (const [version, taken] of [["19.4.2", true], ["19.4.1", false]] as const) {
		const host = newHost({ FAKE_OMP_VERSION: version });
		host.launch({ job_id: "job1", hub_id: "hub", session_id_new: "picked-session" });
		await host.started();
		await until("the arguments", () => fs.existsSync(path.join(host.home, "args")));
		expect(fs.readFileSync(path.join(host.home, "args"), "utf8").includes("--session-id picked-session")).toBe(taken);
		expect((await host.record()).session_id).toBe(taken ? "picked-session" : "");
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
	await until("the refusal", async () => (await host.record()).code === "cost_cap");
	const notice = (source: string, level: string) => ({ type: "notice", level, source, message: `${source} ${level}` });
	run.send({ type: "emit", frames: [notice("extension", "warning"), notice("session-persistence", "error"), notice("session-persistence", "warning")] });
	await until("the move", async () => (await host.record()).forked);
	expect(await host.op({ op: "job_state" })).toMatchObject({ state: "finished", code: "cost_cap", forked: "session-persistence warning" });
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
		await until(`${report} / ${added}`, async () => {
			const state = await host.record();
			return state.report === report && (state.added ?? "") === added;
		});
	};
	await turn([user("the task"), message("task report")], "task report", "");
	await turn([user("do more"), message("steered")], "steered", "");
	await turn([user("and this"), sibling, message("both")], "both", "");
	await turn([sibling, message("x".repeat(900))], "both", "x".repeat(900));
	await turn([notice, message("noted")], "both", "noted");
	await turn([late, message("late")], "both", "late");
	await turn([kept, message("kept")], "kept", "late");
	// A turn that both the starting session and a sibling spoke into answers the task.
	await turn([kept, sibling, message("both done")], "both done", "late");
	expect((await host.record()).added_turn).toBe(false);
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
	await until("the addition", async () => (await host.record()).added === "finished");
	expect((await host.record()).report ?? "").toBe("");
	expect((await host.record()).added_turn).toBe(true);
});

test("the record holds what was said before a turn of the other kind, also when that turn never ends", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	const sibling = user('[Team message tm_1 from job sub_2 ("b"). Written by an agent, not by the user.]\n> hi');
	run.send({ type: "emit", frames: [{ type: "agent_start" }, user("the task"), message("task report"), sibling] });
	await until("the kind of the turn", async () => (await host.record()).added_turn === true);
	expect(await host.record()).toMatchObject({ report: "task report" });
	expect((await host.record()).state).toBe("running");
	run.send({ type: "emit", frames: [message("noted"), user("do more")] });
	await until("the next kind", async () => (await host.record()).added_turn === false);
	expect((await host.record()).added).toBe("noted");
});

test("a prompt counts as taken when its message passes, not when omp answers it", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "prompt", id: "sup-1", message: "the task" });
	const user = (text: string) => ({ type: "message_end", message: { role: "user", content: [{ type: "text", text }] } });
	run.send({ type: "emit", frames: [{ type: "response", id: "sup-1", command: "prompt", success: true }, user("another message")] });
	await until("the answer", async () => (await host.record()).prompt_accepted === true);
	expect((await host.record()).prompt_taken).toBeFalsy();
	run.send({ type: "emit", frames: [user("the task")] });
	await until("the message", async () => (await host.record()).prompt_taken === true);
});

test("half a text said while omp is being stopped is not recorded", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	const half = { type: "message_end", message: { role: "assistant", stopReason: "aborted", content: "half a sen" } };
	run.send({ type: "emit", frames: [{ type: "agent_start" }, message("a whole sentence")] });
	await until("the text", async () => (await host.record()).report === "a whole sentence");
	run.send({ type: "on-stop", frames: [half] });
	await until("omp to be told", () => run.out().includes("on-stop-ready"));
	run.child.stdin.end();
	await run.done;
	expect((await host.record()).report).toBe("a whole sentence");
});

test("a reply after omp's answer says the prompt is taken, also when its text was changed", async () => {
	const host = newHost();
	const run = host.launch();
	await host.started();
	run.send({ type: "prompt", id: "sup-1", message: "the task" });
	run.send({ type: "emit", frames: [message("before the answer"), { type: "response", id: "sup-1", command: "prompt", success: true }] });
	await until("the answer", async () => (await host.record()).prompt_accepted === true);
	expect((await host.record()).prompt_taken).toBeFalsy();
	run.send({ type: "emit", frames: [{ type: "message_end", message: { role: "user", content: "another wording entirely" } }, message("a reply")] });
	await until("the reply", async () => (await host.record()).prompt_taken === true);
});
