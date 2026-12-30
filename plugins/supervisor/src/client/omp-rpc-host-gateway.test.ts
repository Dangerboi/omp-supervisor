import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { type ChildProcess, spawn } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { gatewayExtension, redaction } from "./omp-rpc-host.mjs";

// Longer than until() waits, so a failure names what never happened.
setDefaultTimeout(30_000);
const HOST = path.join(import.meta.dir, "omp-rpc-host.mjs");
// Built from pieces so that no scanner reads it as a secret.
const TOKEN = ["gateway", "token", "of", "the", "test"].join("_");
const BASE_URL = "http://127.0.0.1:41234";
const dirs: string[] = [];
const children: ChildProcess[] = [];
afterEach(() => {
	for (const child of children.splice(0)) child.kill("SIGKILL");
	for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

type Model = { provider: string; id: string; transport?: string; baseUrl?: string };

// omp's extension API as far as the gateway extension uses it: registered providers change the models
// the registry answers with, and a stream hook stands in for a model that does not take the gateway.
function fakeOmp(models: Model[], chosen?: Model, routes = true) {
	const registered = new Map<string, any>();
	const handlers = new Map<string, (event: any, ctx: any) => any>();
	const sent: string[] = [];
	const confirmed: string[] = [];
	const state = { model: chosen };
	const view = (model: Model) => {
		const config = registered.get(model.provider);
		return routes && config?.baseUrl ? { ...model, baseUrl: config.baseUrl, transport: config.transport } : model;
	};
	const pi = {
		registerProvider: (name: string, config: object) => registered.set(name, { ...registered.get(name), ...config }),
		on: (event: string, handler: (event: any, ctx: any) => any) => handlers.set(event, handler),
		setModel: async (model: Model) => {
			state.model = model;
			return true;
		},
	};
	const ctx = {
		get model() {
			return state.model;
		},
		modelRegistry: {
			getAll: (kind?: string) => (kind ? [] : models.map(view)),
			find: (provider: string, id: string) => models.map(view).find(model => model.provider === provider && model.id === id),
		},
	};
	gatewayExtension(pi, { baseUrl: BASE_URL, tokenEnv: "TOKEN_ENV", providers: ["anthropic"] }, (outcome: string) => confirmed.push(outcome));
	// What omp does with a request: a gateway model goes to its gateway, any other to the provider's hook.
	const request = (model: Model) => {
		if (model.transport === "pi-native") return sent.push(`${model.baseUrl} ${model.provider}/${model.id}`);
		const hook = registered.get(model.provider)?.stream;
		if (hook) return hook(model);
		return sent.push(`direct ${model.provider}/${model.id}`);
	};
	return {
		registered,
		sent,
		confirmed,
		state,
		request,
		fire: (event: string, payload: object = {}) => handlers.get(event)?.(payload, ctx),
	};
}

const haiku = { provider: "anthropic", id: "claude-haiku-5-5", baseUrl: "https://api.anthropic.example" };
const other = { provider: "openai", id: "gpt-test", baseUrl: "https://api.openai.example" };

test("a model switch or subagent on an unrouted provider is stopped before the request, naming the provider", async () => {
	const omp = fakeOmp([haiku, other], haiku);
	await omp.fire("session_start");
	expect(() => omp.request(other)).toThrow("openai/gpt-test");
	expect(omp.sent).toEqual([]);

	const spawned = omp.fire("before_subagent_spawn", { agent: "reviewer", patterns: ["openai/gpt-test", "openai/other"] });
	expect(spawned.block).toBe(true);
	expect(spawned.reason).toContain("openai/gpt-test");
	expect(omp.fire("before_subagent_spawn", { agent: "task", patterns: ["openai/gpt-test", "anthropic/claude-haiku-5-5"] })).toBeUndefined();
});

test("a model of a routed provider that was built before the routing sends nothing directly", async () => {
	const omp = fakeOmp([haiku], haiku);
	expect(() => omp.request(haiku)).toThrow("anthropic");
	await omp.fire("session_start");
	expect(omp.confirmed).toEqual(["routed"]);
	omp.request(omp.state.model!);
	expect(omp.sent).toEqual([`${BASE_URL} anthropic/claude-haiku-5-5`]);
});

test("a chosen model that cannot be routed is not confirmed", async () => {
	const omp = fakeOmp([haiku], haiku, false);
	await omp.fire("session_start");
	expect(omp.confirmed).toHaveLength(1);
	expect(omp.confirmed[0]).toStartWith("failed: ");
});

test("a provider discovered after the session started is guarded before the next prompt", async () => {
	const models = [haiku];
	const omp = fakeOmp(models, haiku);
	await omp.fire("session_start");
	models.push({ provider: "ollama", id: "local", baseUrl: "http://127.0.0.1:11434" });
	await omp.fire("before_agent_start");
	expect(() => omp.request(models[1])).toThrow("ollama");
});

test("the token is masked in what a tool answers and in what goes out to the model", async () => {
	process.env.TOKEN_ENV = TOKEN;
	try {
		const omp = fakeOmp([haiku], haiku);
		const result = omp.fire("tool_result", { content: [{ type: "text", text: `a=${TOKEN} b=${TOKEN}` }], details: { lines: ["x", TOKEN], exit: 0 } });
		expect(result).toEqual({ content: [{ type: "text", text: "a=[redacted] b=[redacted]" }], details: { lines: ["x", "[redacted]"], exit: 0 } });
		expect(omp.fire("tool_result", { content: [{ type: "text", text: "nothing" }], details: undefined })).toBeUndefined();
		// The output of a background job reaches the model as a message, not as a tool result.
		const context = omp.fire("context", { messages: [{ role: "custom", content: `done: ${TOKEN}` }] });
		expect(context).toEqual({ messages: [{ role: "custom", content: "done: [redacted]" }] });
		expect(omp.fire("context", { messages: [{ role: "user", content: "plain" }] })).toBeUndefined();
	} finally {
		delete process.env.TOKEN_ENV;
	}
});

// omp on the host: it records its launch, loads the extension when its environment says so, and echoes
// each line it is sent.
const FAKE_OMP = `#!/usr/bin/env node
const fs = require("fs"), path = require("path");
const home = process.env.HOME, args = process.argv.slice(2);
if (args.includes("--version")) process.exit(0);
if (args[0] === "models") {
  process.stdout.write(JSON.stringify({ models: [{ selector: "anthropic/claude-haiku-5-5" }, { provider: "openai", id: "gpt-test" }] }));
  process.exit(0);
}
const at = args.indexOf("-e"), extension = at < 0 ? "" : args[at + 1];
const config = args.find(arg => arg.startsWith("--config="));
fs.writeFileSync(path.join(home, "launch.json"), JSON.stringify({ pid: process.pid, args, token: process.env.OMP_SUPERVISOR_GATEWAY_TOKEN || "",
  extension, files: extension ? Object.fromEntries(fs.readdirSync(path.dirname(extension)).map(name => [name, fs.readFileSync(path.join(path.dirname(extension), name), "utf8")])) : {},
  config: config ? fs.readFileSync(config.slice(9), "utf8") : "" }));
const secret = process.env.OMP_SUPERVISOR_GATEWAY_TOKEN || "";
const say = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
async function leak() {
  const cut = secret.length >> 1, pause = () => new Promise(done => setTimeout(done, 100));
  const tool = JSON.stringify({ type: "tool_execution_end", toolName: "bash", result: "TOKEN=" + secret }) + "\\n";
  const at = tool.indexOf(secret) + cut;
  process.stdout.write(tool.slice(0, at));
  process.stderr.write("err " + secret.slice(0, cut));
  await pause();
  process.stdout.write(tool.slice(at));
  process.stderr.write(secret.slice(cut) + " end\\n");
  // A frame too large for a line, cut through the secret as omp cuts it.
  const large = Buffer.from(JSON.stringify({ type: "tool_execution_end", toolName: "bash", result: "x".repeat(50) + secret }));
  const split = large.indexOf(secret) + cut;
  for (const [index, data] of [large.subarray(0, split), large.subarray(split)].entries())
    say({ type: "rpc_chunk", chunkId: "c1", index, count: 2, byteLength: large.length, data: data.toString("base64") });
  say({ type: "message_end", message: { role: "assistant", stopReason: "stop", content: "it is " + secret } });
  say({ type: "agent_end", messages: [] });
  process.stderr.write("last words " + secret.slice(0, 4));
}
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  if (line === "leak") return leak();
  fs.appendFileSync(path.join(home, "lines"), line + "\\n");
  process.stdout.write(line + "\\n");
}).on("close", () => process.exit(0));
if (extension && !process.env.SKIP_EXTENSION) setTimeout(async () => {
  const handlers = {};
  (await import(extension)).default({ registerProvider: () => {}, on: (event, handler) => handlers[event] = handler });
  await handlers.session_start({}, { model: undefined, modelRegistry: { getAll: () => [], find: () => undefined } });
}, Number(process.env.EXTENSION_DELAY_MS) || 0);
`;

// The launcher and omp are other processes that only leave files behind, so there is no event to await.
async function until<T>(what: string, ready: () => T | undefined | false): Promise<T> {
	for (let attempt = 0; attempt < 1000; attempt++) {
		const got = ready();
		if (got) return got;
		await Bun.sleep(10);
	}
	throw new Error(`timed out waiting for ${what}`);
}

const read = (file: string) => (fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "");

function newHost(extraEnv: Record<string, string> = {}) {
	const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rpc-host-gateway-")));
	dirs.push(home);
	const omp = path.join(home, "fake-omp");
	fs.writeFileSync(omp, FAKE_OMP, { mode: 0o755 });
	const root = path.join(home, ".omp", "supervisor-host");
	fs.mkdirSync(path.join(root, "checkouts", "job1"), { recursive: true });
	fs.mkdirSync(path.join(root, "jobs"));
	fs.writeFileSync(path.join(root, "jobs", "job1.json"), JSON.stringify({ hub_id: "hub", job_id: "job1" }));
	const env = { PATH: process.env.PATH, HOME: home, USERPROFILE: home, OMP_BIN: omp, ...extraEnv };
	const gateway = { port: 41234, token: TOKEN, providers: ["anthropic"] };
	const start = (header: string) => {
		const child = spawn("node", [HOST], { env, stdio: ["pipe", "pipe", "pipe"] });
		children.push(child);
		const run = { child, out: "", err: "", exit: new Promise<number | null>(resolve => child.on("close", resolve)) };
		child.stdout.on("data", chunk => (run.out += chunk));
		child.stderr.on("data", chunk => (run.err += chunk));
		child.stdin.on("error", () => {});
		child.stdin.write(`${header}\n`);
		return run;
	};
	const launch = (fields: object = { gateway }) => start(JSON.stringify({ cwd: home, job_id: "job1", hub_id: "hub", ...fields }));
	const launched = () => until("omp to start", () => read(path.join(home, "launch.json")) && JSON.parse(read(path.join(home, "launch.json"))));
	const dir = path.join(root, "tmp", "launch-job1");
	return { home, dir, start, launch, launched, lines: () => read(path.join(home, "lines")) };
}

function filesHolding(dir: string, secret: string): string[] {
	return fs.readdirSync(dir, { withFileTypes: true, recursive: true })
		.filter(entry => entry.isFile())
		.map(entry => path.join(entry.parentPath, entry.name))
		.filter(file => fs.readFileSync(file, "utf8").includes(secret) && path.basename(file) !== "launch.json");
}

test("the token reaches only omp's environment, and what the launch wrote goes when it ends", async () => {
	const host = newHost();
	const run = host.launch({ gateway: { port: 41234, token: TOKEN, providers: ["anthropic"] }, config: { modelRoles: { default: "anthropic/claude-haiku-5-5" } } });
	const launch = await host.launched();
	expect(launch.token).toBe(TOKEN);
	expect(launch.args.join(" ")).not.toContain(TOKEN);
	expect(Object.values(launch.files).join("")).not.toContain(TOKEN);
	expect(launch.files["gateway.mjs"]).toContain("OMP_SUPERVISOR_GATEWAY_TOKEN");
	expect(launch.files["gateway.mjs"]).toContain("http://127.0.0.1:41234");
	expect(launch.config).toContain("modelRoles");
	run.child.stdin.end();
	expect(await run.exit).toBe(0);
	expect(fs.existsSync(host.dir)).toBe(false);
	expect(filesHolding(host.home, TOKEN)).toEqual([]);
	expect(run.err + run.out).not.toContain(TOKEN);
});

test("nothing is passed to omp before the extension has routed the providers, except answers to dialogs", async () => {
	const host = newHost({ EXTENSION_DELAY_MS: "1500" });
	const run = host.launch();
	await host.launched();
	run.child.stdin.write('{"type":"prompt","message":"held"}\n{"type":"extension_ui_response","id":"1"}\n');
	await until("the dialog answer", () => host.lines().includes("extension_ui_response"));
	expect(host.lines()).not.toContain("held");
	await until("the prompt", () => host.lines().includes("held"));
});

test("an extension that does not load ends the launch with nothing passed to omp", async () => {
	const host = newHost({ SKIP_EXTENSION: "1", OMP_SUPERVISOR_GATEWAY_WAIT_MS: "1000" });
	const run = host.launch();
	await host.launched();
	run.child.stdin.write('{"type":"prompt","message":"held"}\n');
	await until("the launch to end or a line to pass", () => host.lines() !== "" || run.child.exitCode !== null);
	expect(host.lines()).toBe("");
	expect(await run.exit).toBe(1);
	expect(run.err).toContain("did not route");
});

test("what a killed launcher left is cleared by the next launch and by removing the checkout", async () => {
	const host = newHost();
	const first = host.launch();
	const launch = await host.launched();
	await until("the files", () => fs.existsSync(path.join(host.dir, "routed")));
	first.child.kill("SIGKILL");
	await first.exit;
	await until("omp to end", () => {
		try {
			process.kill(launch.pid, 0);
			return read(`/proc/${launch.pid}/stat`).includes(") Z ");
		} catch {
			return true;
		}
	});
	expect(fs.existsSync(host.dir)).toBe(true);

	fs.rmSync(path.join(host.home, "launch.json"));
	const second = host.launch({});
	await host.launched();
	expect(fs.existsSync(host.dir)).toBe(false);
	second.child.stdin.end();
	await second.exit;

	fs.mkdirSync(host.dir, { recursive: true });
	const removal = host.start(JSON.stringify({ op: "sync_remove", job_id: "job1", hub_id: "hub" }));
	await removal.exit;
	expect(removal.out).toContain('"removed":true');
	expect(fs.existsSync(host.dir)).toBe(false);
});

test("a launch line that cannot be read is not quoted back", async () => {
	const host = newHost();
	const run = host.start(`{"gateway":{"token":"${TOKEN}"`);
	expect(await run.exit).toBe(1);
	expect(run.err).toContain("not valid JSON");
	expect(run.err).not.toContain(TOKEN.slice(0, 8));
});

test("model_access answers which of the asked models the host has a login for", async () => {
	const host = newHost();
	const run = host.start(JSON.stringify({ op: "model_access", models: ["anthropic/claude-haiku-5-5", "openai/gpt-test", "nologin/model"] }));
	expect(await run.exit).toBe(0);
	expect(JSON.parse(run.out)).toEqual({ type: "model_access", available: ["anthropic/claude-haiku-5-5", "openai/gpt-test"] });
});

const MASK = "[redacted]".padEnd(TOKEN.length, "*");

function through(stream: { push(chunk: Buffer): Buffer; end(): Buffer }, pieces: string[]) {
	const out = pieces.map(piece => Buffer.from(stream.push(Buffer.from(piece))));
	return Buffer.concat([...out, stream.end()]).toString();
}

test("the token is masked however two writes split it, and only a possible start of it is held back", () => {
	const said = `{"type":"a","v":"${TOKEN}"}\n{"type":"b"}\n`;
	const want = said.replace(TOKEN, MASK);
	for (let at = 0; at <= said.length; at++) {
		const pieces = [said.slice(0, at), said.slice(at)];
		expect(through(redaction(TOKEN).text(), pieces)).toBe(want);
		expect(through(redaction(TOKEN).frames(), pieces)).toBe(want);
	}
	const text = redaction(TOKEN).text();
	expect(text.push(Buffer.from("a line\n")).toString()).toBe("a line\n");
	expect(text.push(Buffer.from(`ends in ${TOKEN.slice(0, 3)}`)).toString()).toBe("ends in ");
	expect(text.end().toString()).toBe(TOKEN.slice(0, 3));
});

test("the token is masked in chunked frames wherever the chunk border cuts it", () => {
	const whole = Buffer.from(JSON.stringify({ type: "message_end", text: `a ${TOKEN} b` }));
	const chunk = (index: number, data: Buffer) =>
		`${JSON.stringify({ type: "rpc_chunk", chunkId: "c", index, count: 2, byteLength: whole.length, data: data.toString("base64") })}\n`;
	for (let at = 1; at < whole.length; at++) {
		const lines = [chunk(0, whole.subarray(0, at)), chunk(1, whole.subarray(at))];
		const out = through(redaction(TOKEN).frames(), lines);
		expect(out.length).toBe(lines.join("").length);
		const joined = Buffer.concat(out.trim().split("\n").map(line => Buffer.from(JSON.parse(line).data, "base64")));
		expect(joined.toString()).toBe(whole.toString().replace(TOKEN, MASK));
	}
});

test("what omp writes leaves the host without the token, and the run record holds the mask", async () => {
	const host = newHost();
	const run = host.launch();
	await host.launched();
	run.child.stdin.write("leak\n");
	await until("the turn", () => run.out.includes('"agent_end"'));
	run.child.stdin.end();
	expect(await run.exit).toBe(0);
	expect(run.out).not.toContain(TOKEN);
	expect(run.err).not.toContain(TOKEN);
	expect(run.out).toContain(`"result":"TOKEN=${MASK}"`);
	expect(run.err).toContain(`err ${MASK} end`);
	expect(run.err).toEndWith(`last words ${TOKEN.slice(0, 4)}`);
	const chunks = run.out.split("\n").filter(line => line.startsWith('{"type":"rpc_chunk"')).map(line => Buffer.from(JSON.parse(line).data, "base64"));
	expect(Buffer.concat(chunks).toString()).toContain(MASK);
	expect(Buffer.concat(chunks).toString()).not.toContain(TOKEN);
	const record = read(path.join(host.home, ".omp", "supervisor-host", "jobs", "job1.run.json"));
	expect(JSON.parse(record).report).toBe(`it is ${MASK}`);
	expect(record).not.toContain(TOKEN);
});

test("without a gateway omp's output passes byte for byte", async () => {
	const host = newHost();
	const run = host.launch({});
	await host.launched();
	run.child.stdin.write("plain " + TOKEN + "\n");
	await until("the echo", () => run.out.includes(TOKEN));
	run.child.stdin.end();
	await run.exit;
	expect(run.out).toBe(`plain ${TOKEN}\n`);
});
