import { afterEach, expect, test } from "bun:test";
import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
const dirs: string[] = [];
afterEach(() => {
	for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

interface Reply {
	type: string;
	data?: string;
	message?: string;
	exit_code?: number;
	timed_out?: boolean;
}

// A home with the checkout of job "job1" of hub "hub", as sync_receive leaves it.
function newHost(omp = "exit 0\n") {
	const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-exec-")));
	dirs.push(home);
	const bin = path.join(home, "fake-omp");
	fs.writeFileSync(bin, `#!/bin/sh\n${omp}`, { mode: 0o755 });
	const root = path.join(home, ".omp", "supervisor-host");
	const checkout = path.join(root, "checkouts", "job1");
	fs.mkdirSync(checkout, { recursive: true });
	fs.mkdirSync(path.join(root, "jobs"));
	fs.writeFileSync(path.join(root, "jobs", "job1.json"), JSON.stringify({ hub_id: "hub", job_id: "job1" }));
	const env = { PATH: process.env.PATH, HOME: home, USERPROFILE: home, OMP_BIN: bin, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" };
	const start = () => {
		const child = spawn("node", [HOST], { env });
		let stdout = "";
		let stderr = "";
		child.stdout.on("data", chunk => (stdout += chunk));
		child.stderr.on("data", chunk => (stderr += chunk));
		child.stdin.on("error", () => {});
		const { promise: done, resolve } = Promise.withResolvers<{ code: number | null; replies: Reply[]; stderr: string }>();
		child.on("close", code => resolve({ code, replies: stdout.split("\n").filter(Boolean).map(line => JSON.parse(line) as Reply), stderr }));
		return { child, done };
	};
	// Another job's checkout of the same hub.
	const addJob = (job: string) => {
		fs.mkdirSync(path.join(root, "checkouts", job));
		fs.writeFileSync(path.join(root, "jobs", `${job}.json`), JSON.stringify({ hub_id: "hub", job_id: job }));
	};
	const exec = (request: object) => {
		const run = start();
		run.child.stdin.write(`${JSON.stringify({ op: "exec", job_id: "job1", hub_id: "hub", timeout_ms: 60000, ...request })}\n`);
		return run;
	};
	return { home, root, checkout, start, addJob, exec };
}

// Another process writes the file, so there is no event to await.
async function recordedPid(file: string) {
	for (let attempt = 0; attempt < 500; attempt++) {
		if (fs.existsSync(file) && fs.readFileSync(file, "utf8").endsWith("\n")) return Number(fs.readFileSync(file, "utf8"));
		await Bun.sleep(10);
	}
	throw new Error(`nothing wrote ${file}`);
}

function alive(pid: number) {
	const run = spawnSync("ps", ["-o", "stat=", "-p", String(pid)], { encoding: "utf8" });
	return run.status === 0 && !run.stdout.trim().startsWith("Z");
}

// Looks at the process whose id the file holds the moment the reply line arrives, while the launcher
// may still be running. A launcher that ends without a reply counts as leaving it alive.
function aliveAtReply(child: ChildProcess, file: string) {
	const { promise, resolve } = Promise.withResolvers<boolean>();
	let seen = "";
	let replied = false;
	child.stdout?.on("data", chunk => {
		seen += chunk;
		if (replied || !seen.includes('"type":"exec"')) return;
		replied = true;
		resolve(alive(Number(fs.readFileSync(file, "utf8"))));
	});
	child.on("close", () => resolve(true));
	return promise;
}

const output = (replies: Reply[]) => replies.filter(reply => reply.type === "output").map(reply => reply.data).join("");

test("a command runs at the top of the checkout with the env file and streams its output", async () => {
	const host = newHost();
	fs.writeFileSync(path.join(host.home, "job.env"), "\uFEFFPLAIN=a=b $HOME\r\n# comment\r\n\r\nQUOTED='two words'\r\n");
	const run = await host.exec({ env_file: "~/job.env", command: 'pwd; echo "$PLAIN|$QUOTED"; echo oops >&2; exit 7' }).done;
	expect(run.code).toBe(0);
	expect(run.replies.at(-1)).toEqual({ type: "exec", exit_code: 7, timed_out: false, changed_tracked: [] });
	expect(output(run.replies)).toContain(`${host.checkout}\n`);
	expect(output(run.replies)).toContain("a=b $HOME|two words\n");
	expect(output(run.replies)).toContain("oops\n");
	const owners = fs.readdirSync(path.join(host.root, "jobs")).filter(name => name.startsWith("job1.owner."));
	expect(owners.map(name => JSON.parse(fs.readFileSync(path.join(host.root, "jobs", name), "utf8")))).toMatchObject([{ op: "exec", released: true }]);
});

test("output that is split inside a character arrives whole", async () => {
	const run = await newHost().exec({ command: "printf '\\342'; sleep 0.2; printf '\\202\\254\\n'" }).done;
	expect(output(run.replies)).toBe("€\n");
});

test("closing the input ends the whole process tree before the reply", async () => {
	const host = newHost();
	// The grandchild ignores SIGTERM and holds no pipe, so only waiting for the tree finds it dead at the reply.
	const run = host.exec({ command: 'sh -c \'trap "" TERM; sleep 600 & echo $! > "$HOME/grandchild"; wait\' >/dev/null 2>&1 & wait' });
	const file = path.join(host.home, "grandchild");
	await recordedPid(file);
	const atReply = aliveAtReply(run.child, file);
	run.child.stdin.end();
	expect(await atReply).toBe(false);
	await run.done;
}, 20000);

test("a command past its time is ended and reported as timed out", async () => {
	const host = newHost();
	const run = await host.exec({ timeout_ms: 1000, command: 'sleep 600 & echo $! > "$HOME/grandchild"; wait' }).done;
	expect(run.replies.at(-1)?.timed_out).toBe(true);
	expect(alive(await recordedPid(path.join(host.home, "grandchild")))).toBe(false);
});

test("what a command leaves in the background ends with it", async () => {
	const host = newHost();
	const run = host.exec({ command: 'trap "" TERM; sleep 600 >/dev/null 2>&1 & echo $! > "$HOME/left"' });
	expect(await aliveAtReply(run.child, path.join(host.home, "left"))).toBe(false);
	expect((await run.done).replies.at(-1)?.exit_code).toBe(0);
}, 20000);

// setsid and timeout leave the command's process group; the command ends only after both have.
test.skipIf(process.platform !== "linux")("what left the command's process group is gone at the reply", async () => {
	const host = newHost();
	const command = [
		'trap "" TERM',
		'setsid sh -c \'echo $$ > "$HOME/session"; exec sleep 600\' >/dev/null 2>&1 &',
		'timeout 600 sh -c \'echo $$ > "$HOME/group"; exec sleep 600\' >/dev/null 2>&1 &',
		'while [ ! -s "$HOME/session" ] || [ ! -s "$HOME/group" ]; do sleep 0.01; done',
	].join("\n");
	const run = await host.exec({ command }).done;
	expect(run.replies.at(-1)?.exit_code).toBe(0);
	expect(alive(await recordedPid(path.join(host.home, "session")))).toBe(false);
	expect(alive(await recordedPid(path.join(host.home, "group")))).toBe(false);
}, 20000);

test("a second command of a job stops the one a dropped connection left running", async () => {
	const host = newHost();
	const first = host.exec({ command: 'trap "" TERM; sleep 600 >/dev/null 2>&1 & echo $! > "$HOME/first"; wait' });
	const pid = await recordedPid(path.join(host.home, "first"));
	const second = await host.exec({ command: "true" }).done;
	expect(second.replies.at(-1)?.exit_code).toBe(0);
	expect(alive(pid)).toBe(false);
	await first.done;
}, 20000);

test.skipIf(process.platform === "win32")("a retry stops the command of a launcher that was killed", async () => {
	const host = newHost();
	const first = host.exec({ command: 'sleep 600 >/dev/null 2>&1 & echo $! > "$HOME/first"; wait' });
	const pid = await recordedPid(path.join(host.home, "first"));
	first.child.kill("SIGKILL");
	await first.done;
	expect(alive(pid)).toBe(true);
	const second = await host.exec({ command: "true" }).done;
	expect(second.replies.at(-1)?.exit_code).toBe(0);
	expect(alive(pid)).toBe(false);
}, 20000);

test("ending one job's command leaves another job's processes running", async () => {
	const host = newHost();
	host.addJob("job2");
	const other = host.exec({ job_id: "job2", command: 'echo $$ > "$HOME/other"; exec sleep 600' });
	const pid = await recordedPid(path.join(host.home, "other"));
	const run = await host.exec({ command: "true" }).done;
	expect(run.replies.at(-1)?.exit_code).toBe(0);
	expect(alive(pid)).toBe(true);
	other.child.stdin.end();
	await other.done;
}, 20000);

test("exec refuses another hub's checkout and a missing or malformed env file without running", async () => {
	const host = newHost();
	fs.writeFileSync(path.join(host.home, "bad.env"), "GOOD=1\nsecret-without-a-name\n");
	for (const [request, message] of [
		[{ hub_id: "other" }, "no checkout"],
		[{ env_file: "absent.env" }, "absent.env does not exist"],
		[{ env_file: "bad.env" }, "Line 2"],
	] as const) {
		const run = await host.exec({ command: 'touch "$HOME/ran"', ...request }).done;
		expect(run.code).toBe(1);
		expect(run.replies.at(-1)?.message).toContain(message);
		expect(run.replies.at(-1)?.message).not.toContain("secret-without-a-name");
	}
	expect(fs.existsSync(path.join(host.home, "ran"))).toBe(false);
});

test("a launch line with an env file gives omp its values and keeps the forced ones", async () => {
	const host = newHost('echo "$TOKEN $OMP_SUPERVISOR_CHILD" > "$HOME/agent-env"\n');
	fs.writeFileSync(path.join(host.home, "job.env"), "TOKEN=from-file\nOMP_SUPERVISOR_CHILD=0\n");
	const run = host.start();
	run.child.stdin.write(`${JSON.stringify({ cwd: host.checkout, max_time: "1m", env_file: "job.env", job_id: "job1", hub_id: "hub" })}\n`);
	await recordedPid(path.join(host.home, "agent-env"));
	run.child.stdin.end();
	await run.done;
	expect(fs.readFileSync(path.join(host.home, "agent-env"), "utf8")).toBe("from-file 1\n");
});
