import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import * as fs from "node:fs";
import * as path from "node:path";
import { cleanup, newHost, until } from "./omp-rpc-host-harness";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
afterEach(cleanup);

type Step = { user?: string; assistant?: string; accepted?: true; start?: true; end?: Step[] };
type Case = {
	name: string;
	launches: { prompt?: string; steps: Step[] }[];
	report: string;
	added: string;
	added_turn: boolean;
	// These two are of the last launch.
	prompt_accepted?: boolean;
	prompt_taken?: boolean;
};

const message = ({ user, assistant }: Step) => ({
	role: user === undefined ? "assistant" : "user",
	...(user === undefined && { stopReason: "stop" }),
	content: [{ type: "text", text: user ?? assistant }],
});
const frame = (step: Step) =>
	step.accepted ? { type: "response", id: "p", command: "prompt", success: true }
	: step.start ? { type: "agent_start" }
	: step.end ? { type: "agent_end", messages: step.end.map(message) }
	: { type: "message_end", message: message(step) };

// The hub reads the same frames while it is connected, and TestSharedTurnCases runs it on the same cases.
const cases: Case[] = JSON.parse(fs.readFileSync(path.join(import.meta.dir, "..", "testdata", "turn-cases.json"), "utf8"));
test("there are shared cases", () => expect(cases.length).toBeGreaterThan(0));
for (const row of cases) {
	test(`the launcher's record of ${row.name}`, async () => {
		const host = newHost();
		const cwd = host.addJob("job1");
		const saved = () => {
			try {
				return JSON.parse(fs.readFileSync(path.join(host.root, "jobs", "job1.run.json"), "utf8"));
			} catch {
				return undefined;
			}
		};
		// Each launch has its own record; the hub keeps what an earlier one said until a later one says something.
		let report = "", added = "", addedTurn = false, accepted = false, taken = false;
		for (const [n, { prompt, steps }] of row.launches.entries()) {
			const run = host.start({ cwd, max_time: "5m", job_id: "job1", hub_id: "hub", added_turn: addedTurn });
			await until("omp", () => host.pids("omps").length > n && saved()?.omp === host.pids("omps")[n]);
			if (prompt) run.send({ type: "prompt", id: "p", message: prompt });
			run.send({ type: "emit", frames: [{ type: "agent_start" }, ...steps.map(frame), { type: "all sent" }] });
			// The record is written before a frame is passed on.
			await until("the frames", () => run.out().includes('"all sent"'));
			const record = saved();
			report = record.report || report;
			added = record.added || added;
			addedTurn = record.added_turn === true;
			accepted = record.prompt_accepted === true;
			taken = record.prompt_taken === true;
			run.child.stdin.end();
			await run.done;
		}
		expect({ report, added, addedTurn }).toEqual({ report: row.report, added: row.added, addedTurn: row.added_turn });
		if (row.prompt_accepted !== undefined) expect(accepted).toBe(row.prompt_accepted);
		if (row.prompt_taken !== undefined) expect(taken).toBe(row.prompt_taken);
	});
}
