import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { chmodSync, closeSync, createReadStream, existsSync, mkdirSync, openSync, readFileSync, readdirSync, readlinkSync, realpathSync, renameSync, rmSync, statSync, unlinkSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
const POLL_WAIT_SECONDS = 25;
const ASSISTANT_REPLY_TIMEOUT_MS = 30 * 60 * 1000;
const MAX_DELIVERY_CACHE = 256;
const TURN_CLAIM_WAIT_MS = 250;
const ACK_ATTEMPTS = 4;
const TURN_END_GRACE_MS = 2000;
const SESSION_START_REGISTRATION_WAIT_MS = 5000;
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
function lastAssistant(messages) {
    if (!Array.isArray(messages))
        return undefined;
    return [...messages].reverse().find(message => message?.role === "assistant");
}
function assistantText(message) {
    if (typeof message?.content === "string")
        return message.content;
    if (!Array.isArray(message?.content))
        return "";
    return message.content.filter(part => part?.type === "text" && part.text?.trim()).map(part => part.text).join(String.fromCharCode(10));
}
function retryDelay(attempt, retryAfterMs = 0) {
    return Math.max(retryAfterMs, Math.min(60000, 1000 * 2 ** Math.min(attempt, 6)) + Math.floor(Math.random() * 1000));
}
function permanentRegistrationError(error) {
    return [400, 401, 403, 404, 405, 410].includes(error?.status);
}
const SUPERVISOR_DELIVERY_TOOL = /^mcp__(supervisor|subagent)(?:_[a-z0-9]+)*__(prompt|steer|message)$/i;
const GATEWAY_CODE_TOOL = /^mcp__[a-z0-9_-]+__executetoolcode$/i;
const GATEWAY_DELIVERY_CALL = /\b(Supervisor|Subagent)\.(prompt|steer|message)\(\s*/g;
const GATEWAY_SENDER_ARG = /\bsender_session_id\s*=\s*(?:"[^"\n]*"|'[^'\n]*')\s*,?\s*/g;
function stampGatewayCode(code, sessionId) {
    if (typeof code !== "string" || !GATEWAY_DELIVERY_CALL.test(code))
        return undefined;
    GATEWAY_DELIVERY_CALL.lastIndex = 0;
    const literal = JSON.stringify(sessionId);
    return code.replace(GATEWAY_SENDER_ARG, "").replace(GATEWAY_DELIVERY_CALL, (_m, server, tool) => `${server}.${tool}(sender_session_id=${literal}, `);
}
function deliveryTarget(input) {
    if (!input || typeof input !== "object")
        return "";
    for (const key of ["agent_id", "agent", "id", "session_id", "name", "job_id"]) {
        if (typeof input[key] === "string" && input[key].trim())
            return input[key].trim();
    }
    return "";
}
function agentPromptSource(source) {
    if (source == null)
        return undefined;
    if (typeof source !== "object" || Array.isArray(source) || source.kind !== "agent" || typeof source.from !== "string" || !source.from.trim()) {
        throw new Error("Invalid agent message source");
    }
    const out = { kind: "agent", from: source.from };
    for (const key of ["name", "title", "route"]) {
        if (source[key] !== undefined) {
            if (typeof source[key] !== "string")
                throw new Error("Invalid agent message source");
            out[key] = source[key];
        }
    }
    if (out.route !== undefined && !["omp", "supervisor", "grok-webhook"].includes(out.route)) {
        throw new Error("Invalid agent message source");
    }
    return out;
}

const SUPERVISOR_PLUGIN_VERSION = "0.13.0";
const SUPERVISOR_RELEASE_REPO = "Xytronix/omp-supervisor";
const DEFAULT_HUB_URL = "";
const SUPERVISOR_PORT = Number.isSafeInteger(Number(process.env.SUPERVISOR_PORT)) && Number(process.env.SUPERVISOR_PORT) > 0 ? Number(process.env.SUPERVISOR_PORT) : 18200;
const homeDir = () => os.homedir();
const agentDir = () => path.join(homeDir(), ".omp", "agent");
const supervisorHome = () => path.join(homeDir(), ".omp", "supervisor");
const connectionPath = () => path.join(agentDir(), "supervisor-connection.json");
const hubConfigPath = () => path.join(supervisorHome(), "plugin-hub.json");
const serviceStatePath = () => path.join(supervisorHome(), "plugin-service.json");
const looseCopyPath = () => path.join(agentDir(), "extensions", "supervisor-agent.js");
const RUNS_AS_PLUGIN = (() => {
    try {
        return existsSync(fileURLToPath(new URL("../.omp-plugin/plugin.json", import.meta.url)));
    } catch {
        return false;
    }
})();
const RPC_HOST_SOURCE = fileURLToPath(new URL("../src/client/omp-rpc-host.mjs", import.meta.url));
const RESULT_MAX_CHARS = 8000;
const SYNC_SPAWN_TIMEOUT_MS = 10 * 60 * 1000;
const REMOTE_JOB_DEFAULT_MAX_TIME = "6h";
const JOB_ENTRY_TYPE = "supervisor-job";
const RESULT_MESSAGE_TYPE = "supervisor-result";
const COMMAND_MESSAGE_TYPE = "supervisor-command";
const WIDGET_KEY = "supervisor-remote-jobs";
const HOOK_POLL_MS = 3000;
// How long a canceled job may take to land or to bring its work back before its end is told as unknown.
const CANCEL_SETTLE_MS = 600000;
const PUMP_MS = 2000;
const TRANSCRIPT_POLL_MS = 1500;
const EVENTS_PAGE_LIMIT = 200;
const PUMP_MAX_PAGES = 20;
const ARG_MAX_CHARS = 200;
const MESSAGE_MAX_CHARS = 8000;
const TOOL_RESULT_MAX_CHARS = 2000;
const LIVE_TEXT_MAX = 4000;
const DISPLAY_MAX_LINES = 5000;
const TRANSCRIPT_TEXT_LINES = 200;
function userEnv(name) {
    return String(process.env[name] || "").trim();
}
let ompSupervisorMcpUrl = () => "";
let ompCallerModelPolicy = _ctx => undefined;

function readLayerSetting(raw, key) {
    if (!raw || typeof raw !== "object") return undefined;
    if (Object.hasOwn(raw, key)) return raw[key];
    let cur = raw;
    for (const part of key.split(".")) {
        if (!cur || typeof cur !== "object" || !Object.hasOwn(cur, part)) return undefined;
        cur = cur[part];
    }
    return cur;
}

function readCallerModelPolicy(pi, ctx) {
    const layer = name => {
        try {
            return pi?.pi?.settings?.[name]?.();
        } catch {
            return undefined;
        }
    };
    const global = layer("getGlobalSettings");
    const out = {};
    const models = readLayerSetting(global, "modelPolicy.models");
    if (models && typeof models === "object" && !Array.isArray(models) && Object.keys(models).length > 0) {
        const mode = readLayerSetting(global, "modelPolicy.mode");
        out.mode = typeof mode === "string" && mode.trim() ? mode.trim() : "enforce";
        out.models = Object.fromEntries(Object.entries(models).map(([id, efforts]) => [id, Array.isArray(efforts) ? efforts.filter(e => typeof e === "string") : []]));
        const routes = readLayerSetting(global, "modelPolicy.routes");
        if (routes && typeof routes === "object") {
            const list = Object.values(routes).filter(v => typeof v === "string" && v.trim()).map(v => v.trim());
            if (list.length) out.routes = list;
        }
        const chainOnly = readLayerSetting(global, "modelPolicy.chainOnly");
        if (Array.isArray(chainOnly) && chainOnly.length) out.chain_only = chainOnly.filter(v => typeof v === "string");
    }
    let enabled;
    for (const name of ["getProjectSettings", "getGlobalSettings"]) {
        const value = readLayerSetting(layer(name), "enabledModels");
        const list = Array.isArray(value) ? value : Array.isArray(value?.models) ? value.models : undefined;
        if (list?.length) {
            enabled = list;
            break;
        }
    }
    if (enabled) {
        const scope = [];
        for (const entry of enabled) {
            if (typeof entry !== "string" || !entry.trim()) continue;
            const pattern = entry.trim();
            let model;
            if (!/[*?[]/.test(pattern)) {
                try {
                    model = ctx?.models?.resolve?.(pattern);
                } catch { }
            }
            scope.push(model?.provider && model?.id ? `${model.provider}/${model.id}` : pattern);
        }
        if (scope.length) out.scope = scope;
    }
    return out.models || out.scope ? out : undefined;
}
function readOmpSupervisorMcpUrl(pi) {
    for (const layer of ["getProjectSettings", "getGlobalSettings"]) {
        try {
            const raw = pi?.pi?.settings?.[layer]?.();
            const value = raw?.supervisor?.mcpUrl ?? raw?.["supervisor.mcpUrl"];
            if (typeof value === "string" && value.trim()) return value.trim();
        } catch { }
    }
    return "";
}
const AGENT_PROMPT_MAX_BYTES = 256 * 1024;

function placementText(placement) {
    if (!isRecord(placement)) return "";
    const left = Array.isArray(placement.left_out) ? placement.left_out.map(host => `${host.machine} (${host.reason})`) : [];
    return `\nThe hub chose ${placement.machine}: ${placement.reason}.${left.length ? ` Left out: ${left.join("; ")}.` : ""}`;
}

async function remoteAgentDefinition(pi, ctx, name, params) {
    const refuse = text => ({ error: `${text} Nothing was sent.` });
    let discovery, resolver, taskSettings;
    try {
        [discovery, resolver, taskSettings] = await Promise.all([
            import("@oh-my-pi/pi-coding-agent/task/discovery"),
            import("@oh-my-pi/pi-coding-agent/config/model-resolver"),
            import("@oh-my-pi/pi-coding-agent/task/settings"),
        ]);
    } catch (error) {
        return refuse(`agent needs omp's own agent discovery, and this omp does not offer it to extensions (${errorMessage(error)}). Update omp, or spawn without agent.`);
    }
    const settings = pi.pi.Settings.instance;
    const disabled = taskSettings.cfgTaskDisabledAgents.get(settings);
    const agents = (await discovery.discoverAgents(ctx.cwd || process.cwd())).agents;
    const agent = agents.find(candidate => candidate.name === name);
    if (!agent || disabled.includes(name)) {
        const found = agents.map(candidate => candidate.name).filter(candidate => !disabled.includes(candidate)).join(", ") || "none";
        return refuse(`${agent ? `Agent "${name}" is disabled by task.disabledAgents` : `No agent is named "${name}"`}. Found: ${found}.`);
    }
    const needs = [
        agent.mcp?.length && `MCP servers (mcp: ${agent.mcp.join(", ")})`,
        agent.autoloadSkills?.length && `preloaded skills (autoloadSkills: ${agent.autoloadSkills.join(", ")})`,
        agent.skills && "a skill allowlist (skills)",
    ].filter(Boolean);
    if (needs.length) return refuse(`Agent "${name}" needs what a remote job cannot have: ${needs.join("; ")}. Use it with task, or remove that from its definition.`);
    if (Buffer.byteLength(agent.systemPrompt) > AGENT_PROMPT_MAX_BYTES)
        return refuse(`The system prompt of agent "${name}" is ${Buffer.byteLength(agent.systemPrompt)} bytes, over the limit of 256 KB (${AGENT_PROMPT_MAX_BYTES} bytes).`);

    let model = params.model?.trim();
    let level = model ? resolver.extractExplicitThinkingSelector(model, settings) : undefined;
    if (!model) {
        const current = ctx.models.current();
        const overrides = taskSettings.cfgTaskAgentModelOverrides.get(settings);
        const { patterns } = resolver.resolveAgentModelSelection({
            settingsOverride: Object.hasOwn(overrides, name) ? overrides[name] : undefined,
            agentModel: agent.model,
            settings,
            activeModelPattern: current ? resolver.formatModelStringWithRouting(current) : undefined,
        });
        for (const pattern of patterns) {
            const found = ctx.models.resolve(pattern);
            if (!found) continue;
            model = resolver.formatModelStringWithRouting(found);
            level = resolver.extractExplicitThinkingSelector(pattern, settings);
            break;
        }
        if (!model) return refuse(`No model of this session matches ${patterns.join(", ") || "the session fallback"} for agent "${name}". Pass model.`);
    }

    // The tool list a `task` child of this definition gets (omp's task/executor.ts).
    let tools = agent.tools?.filter(tool => tool !== "yield");
    if (tools) {
        if (agent.spawns !== undefined && !tools.includes("task")) tools.push("task");
        if (tools.includes("exec")) tools = [...new Set([...tools.filter(tool => tool !== "exec"), "eval", "bash"])];
        if (!tools.includes("wait") && (tools.includes("task") || tools.includes("bash"))) tools.push("wait");
    }
    const dropped = [
        (agent.output !== undefined || agent.structured) && "its output schema (the job reports in plain text)",
        agent.readSummarize === false && "readSummarize: false",
        agent.memory !== undefined && "memory",
        agent.prewalk && "prewalk",
        agent.advisor && "advisor",
    ].filter(Boolean);
    return {
        definition: {
            name,
            system_prompt: agent.systemPrompt,
            tools,
            model,
            thinking: params.thinking?.trim() || level || agent.thinkingLevel,
            spawns: agent.spawns ?? [],
            omp_version: pi.pi.VERSION,
        },
        warnings: dropped.length ? [`agent ${name}: not carried to the remote job: ${dropped.join(", ")}`] : [],
        blocking: agent.blocking === true,
        structured: agent.output !== undefined || Boolean(agent.structured),
    };
}

const HUB_JOBS_PAGE_LIMIT = 200;
const HUB_JOBS_MAX_PAGES = 10;

const errorMessage = error => error instanceof Error ? error.message : String(error);
const trimSlash = value => String(value || "").trim().replace(/\/+$/, "");
const toPosix = value => String(value).split("\\").join("/");

function readJsonObject(file) {
    let text;
    try {
        text = readFileSync(file, "utf8");
    } catch (error) {
        if (error?.code === "ENOENT") return undefined;
        throw error;
    }
    const parsed = JSON.parse(text);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error(`${file} is not a JSON object`);
    return parsed;
}

// A linked file, as from a dotfiles folder, stays a link.
function writeJsonFile(file, value, mode) {
    let target = file;
    try {
        target = realpathSync(file);
    } catch {
        // A link to a file that is not there yet.
        try {
            target = path.resolve(path.dirname(file), readlinkSync(file));
        } catch { }
    }
    if (mode === undefined) {
        try {
            mode = statSync(target).mode & 0o777;
        } catch {
            mode = 0o600;
        }
    }
    mkdirSync(path.dirname(target), { recursive: true });
    const tmp = `${target}.${process.pid}.tmp`;
    writeFileSync(tmp, JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });
    chmodSync(tmp, mode);
    readJsonObject(tmp);
    renameSync(tmp, target);
}

function dataDir() {
    return String(process.env.SUPERVISOR_DATA_DIR || "").trim() || supervisorHome();
}

function tokenFilePath() {
    return String(process.env.SUPERVISOR_REGISTRY_TOKEN_FILE || "").trim() || path.join(dataDir(), "registry-token");
}

function machinesFilePath() {
    return String(process.env.SUPERVISOR_REMOTE_MACHINES_FILE || "").trim() || path.join(supervisorHome(), "machines.json");
}

function readLocalToken() {
    const fromEnv = String(process.env.SUPERVISOR_REGISTRY_TOKEN || "").split(",").map(part => part.trim()).find(Boolean);
    if (fromEnv) return fromEnv;
    try {
        return readFileSync(tokenFilePath(), "utf8").split(/\r?\n/)[0].trim();
    } catch {
        return "";
    }
}

function hubListenHost() {
    try {
        const host = readJsonObject(hubConfigPath())?.listenHost;
        if (typeof host === "string" && host.trim()) return host.trim();
    } catch { }
    return "127.0.0.1";
}

function isLoopbackHost(host) {
    const h = String(host || "").replace(/^\[|\]$/g, "").toLowerCase();
    return h === "localhost" || h === "::1" || /^127\./.test(h);
}

function urlForHost(host) {
    const h = host === "0.0.0.0" || host === "::" ? "127.0.0.1" : host;
    return `http://${h.includes(":") ? `[${h}]` : h}:${SUPERVISOR_PORT}`;
}

function localUrl() {
    return urlForHost(hubListenHost());
}

function readConnection() {
    try {
        return { connection: readJsonObject(connectionPath()) ?? {}, invalid: false };
    } catch {
        return { connection: {}, invalid: true };
    }
}

function resolveEndpoint() {
    const { connection, invalid } = readConnection();
    const local = localUrl();
    const configured = typeof connection.url === "string" ? trimSlash(connection.url) : "";
    const urlSource = userEnv("SUPERVISOR_URL") ? "SUPERVISOR_URL" : configured ? connectionPath() : DEFAULT_HUB_URL ? "built-in default" : "local hub";
    const url = trimSlash(userEnv("SUPERVISOR_URL") || configured || DEFAULT_HUB_URL || local);
    const mode = !DEFAULT_HUB_URL && url === local ? "hub-local" : "client";
    let token = userEnv("SUPERVISOR_TOKEN"), tokenSource = token ? "SUPERVISOR_TOKEN" : "";
    if (!token && typeof connection.token === "string" && connection.token.trim()) {
        token = connection.token.trim();
        tokenSource = connectionPath();
    }
    if (!token && mode === "hub-local") {
        token = readLocalToken();
        if (token) tokenSource = process.env.SUPERVISOR_REGISTRY_TOKEN ? "SUPERVISOR_REGISTRY_TOKEN" : tokenFilePath();
    }
    const [mcpSource, mcpValue] = [
        ["SUPERVISOR_MCP_URL", String(process.env.SUPERVISOR_MCP_URL || "").trim()],
        ["omp setting supervisor.mcpUrl", ompSupervisorMcpUrl()],
        ["hub url", `${url}/mcp`],
    ].find(([, value]) => value);
    const mcpUrl = trimSlash(mcpValue);
    const mcpToken = sameOrigin(mcpUrl, url) ? token : "";
    const callerToken = userEnv("SUPERVISOR_CALLER_TOKEN") || (typeof connection.caller_token === "string" ? connection.caller_token.trim() : "");
    return { url, urlSource, token, tokenSource, mode, local, connection, invalid, mcpUrl, mcpSource, mcpToken, callerToken };
}

function sameOrigin(a, b) {
    try {
        return new URL(a).origin === new URL(b).origin;
    } catch {
        return false;
    }
}

function mcpBaseUrl(endpoint) {
    return endpoint.mcpUrl.replace(/\/mcp$/, "");
}

function supervisorAssetName() {
    const osMap = { linux: "linux", darwin: "darwin", win32: "windows" };
    const archMap = { x64: "amd64", arm64: "arm64" };
    const osName = osMap[process.platform];
    const archName = archMap[process.arch];
    if (!osName || !archName) return "";
    return `supervisor-${osName}-${archName}${process.platform === "win32" ? ".exe" : ""}`;
}

function cachedBinaryName() {
    return `supervisor-${SUPERVISOR_PLUGIN_VERSION}${process.platform === "win32" ? ".exe" : ""}`;
}

async function supervisorHealthy(url = localUrl()) {
    try {
        const res = await fetch(`${url}/health`, { signal: AbortSignal.timeout(1500) });
        return res.ok;
    } catch {
        return false;
    }
}

function supervisorBinDir() {
    const dir = path.join(supervisorHome(), "bin");
    mkdirSync(dir, { recursive: true });
    return dir;
}

async function sha256File(file) {
    return new Promise((resolve, reject) => {
        const hash = createHash("sha256");
        const stream = createReadStream(file);
        stream.on("data", chunk => hash.update(chunk));
        stream.on("end", () => resolve(hash.digest("hex")));
        stream.on("error", reject);
    });
}

async function ensureSupervisorBinary() {
    const asset = supervisorAssetName();
    if (!asset) return "";
    const dir = supervisorBinDir();
    const name = cachedBinaryName();
    const target = path.join(dir, name);
    if (existsSync(target)) return target;
    const base = `https://github.com/${SUPERVISOR_RELEASE_REPO}/releases/download/v${SUPERVISOR_PLUGIN_VERSION}`;
    const sumsRes = await fetch(`${base}/SHA256SUMS`, { signal: AbortSignal.timeout(15000) });
    if (!sumsRes.ok) throw new Error(`SHA256SUMS download failed: ${sumsRes.status}`);
    const sums = await sumsRes.text();
    const expected = sums.split(/\r?\n/).map(line => line.trim().split(/\s+/)).filter(parts => parts[1]?.replace(/^\*/, "") === asset)[0]?.[0];
    if (!expected) throw new Error(`no checksum for ${asset} in this release`);
    const tmp = `${target}.download`;
    const binRes = await fetch(`${base}/${asset}`, { signal: AbortSignal.timeout(120000) });
    if (!binRes.ok) throw new Error(`binary download failed: ${binRes.status}`);
    writeFileSync(tmp, Buffer.from(await binRes.arrayBuffer()), { mode: 0o700 });
    const actual = await sha256File(tmp);
    if (actual !== expected) {
        try { unlinkSync(tmp); } catch { }
        throw new Error(`checksum mismatch for ${asset}`);
    }
    renameSync(tmp, target);
    for (const entry of readdirSync(dir)) {
        if (entry.startsWith("supervisor-") && entry !== name && !entry.endsWith(".download")) {
            try { unlinkSync(path.join(dir, entry)); } catch { }
        }
    }
    return target;
}

function readServiceState() {
    try {
        const state = readJsonObject(serviceStatePath());
        return state && Number.isSafeInteger(state.pid) && state.pid > 0 ? state : undefined;
    } catch {
        return undefined;
    }
}

function processAlive(pid) {
    try {
        process.kill(pid, 0);
        return true;
    } catch (error) {
        return error?.code === "EPERM";
    }
}

function pluginOwnsProcess(state) {
    if (!state || !processAlive(state.pid)) return false;
    if (process.platform !== "linux") return true;
    try {
        return readFileSync(`/proc/${state.pid}/cmdline`, "utf8").split("\0")[0] === state.binary;
    } catch {
        return false;
    }
}

function spawnSupervisor(binary, listenHost) {
    mkdirSync(supervisorHome(), { recursive: true });
    const log = openSync(path.join(supervisorHome(), "plugin-service.log"), "a");
    const child = spawn(binary, [], {
        detached: true,
        windowsHide: true,
        stdio: ["ignore", log, log],
        cwd: supervisorHome(),
        // What this session is does not go for the jobs of the hub it starts.
        env: { ...process.env, OMP_SUPERVISOR_REMOTE: undefined, HOME: process.env.HOME || homeDir(), FASTMCP_HOST: listenHost, FASTMCP_PORT: String(SUPERVISOR_PORT) },
    });
    child.unref();
    closeSync(log);
    writeJsonFile(serviceStatePath(), { pid: child.pid, binary, listenHost, port: SUPERVISOR_PORT, startedAt: new Date().toISOString() });
    return child.pid;
}

async function waitHealthy(url, wantHealthy, timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        if (await supervisorHealthy(url) === wantHealthy) return true;
        await sleep(250);
    }
    return false;
}

async function ensureSupervisorService() {
    const url = localUrl();
    if (await supervisorHealthy(url)) return true;
    let binary;
    try {
        binary = await ensureSupervisorBinary();
    } catch {
        return false;
    }
    if (!binary) return false;
    spawnSupervisor(binary, hubListenHost());
    return waitHealthy(url, true, 10000);
}

function writeConnectionConfig() {
    let existing = {};
    try {
        existing = readJsonObject(connectionPath()) ?? {};
    } catch { }
    const token = readLocalToken();
    const merged = {
        ...existing,
        url: typeof existing.url === "string" && existing.url.trim() ? existing.url : localUrl(),
        token: typeof existing.token === "string" && existing.token.trim() ? existing.token : token,
        machine: typeof existing.machine === "string" && existing.machine.trim() ? existing.machine : os.hostname(),
    };
    if (!merged.token) return false;
    if (!userEnv("SUPERVISOR_URL") && !userEnv("SUPERVISOR_TOKEN")) writeJsonFile(connectionPath(), merged, 0o600);
    return true;
}

function mcpResultText(result) {
    if (!result || typeof result !== "object" || !Array.isArray(result.content)) return "";
    return result.content.filter(block => block && typeof block.text === "string").map(block => block.text).join("\n");
}

function parseRecord(text) {
    try {
        const parsed = JSON.parse(text);
        return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : undefined;
    } catch {
        return undefined;
    }
}

async function callSupervisorTool(endpoint, name, args, { signal, timeoutMs = 30000 } = {}) {
    if (signal?.aborted) return { ok: false, error: "aborted" };
    const timeout = AbortSignal.timeout(timeoutMs);
    const combined = signal ? AbortSignal.any([signal, timeout]) : timeout;
    const headers = { "Content-Type": "application/json", Accept: "application/json, text/event-stream" };
    if (endpoint.mcpToken) headers.Authorization = `Bearer ${endpoint.mcpToken}`;
    if (endpoint.callerToken) headers["X-Supervisor-Caller-Token"] = endpoint.callerToken;
    let res, payload;
    try {
        res = await fetch(endpoint.mcpUrl, {
            method: "POST",
            redirect: "error",
            signal: combined,
            // Bun otherwise ends a request after five minutes, whatever the signal allows.
            timeout: false,
            headers,
            body: JSON.stringify({ jsonrpc: "2.0", id: `omp-plugin-${Date.now()}`, method: "tools/call", params: { name, arguments: args } }),
        });
        if (res.status === 401) return { ok: false, error: `HTTP 401: ${endpoint.mcpUrl} requires its registry token; set SUPERVISOR_TOKEN to the hub's registry-token` };
        if (!res.ok) return { ok: false, error: `HTTP ${res.status}` };
        if ((res.headers.get("content-type") ?? "").includes("text/event-stream")) {
            for (const line of (await res.text()).split("\n")) {
                const trimmed = line.trim();
                if (!trimmed.startsWith("data:")) continue;
                const data = trimmed.slice(5).trim();
                if (!data || data === "[DONE]") continue;
                try {
                    payload = JSON.parse(data);
                } catch { }
            }
        } else {
            payload = await res.json();
        }
    } catch (error) {
        if (timeout.aborted) return { ok: false, error: `Supervisor ${name} timed out` };
        if (signal?.aborted) return { ok: false, error: "aborted" };
        return { ok: false, error: `${endpoint.mcpUrl} unreachable: ${errorMessage(error)}` };
    }
    if (!payload || typeof payload !== "object") return { ok: false, error: "empty MCP response" };
    if (payload.error) return { ok: false, error: typeof payload.error.message === "string" ? payload.error.message : "MCP error" };
    const result = payload.result;
    if (result?.isError) return { ok: false, error: mcpResultText(result).trim() || `${name} rejected`, refused: true, details: result.structuredContent };
    return { ok: true, result, text: mcpResultText(result) };
}

const NAME_STOP_WORDS = new Set("a an the and or then with for to of in on at by from into via using use run do please just that this it is are be after before when if so as your you my our also not no me will can should must reply write output return".split(" "));

function supervisorAgentName(requested, task) {
    const ident = typeof requested === "string" ? requested.trim() : "";
    if (/^[A-Za-z][A-Za-z0-9]{0,31}$/.test(ident) && !/^sub_/i.test(ident)) return ident.charAt(0).toUpperCase() + ident.slice(1);
    const source = ident || String(task || "");
    const tokens = source.split(/[^A-Za-z0-9]+/).filter(token => token && !/^\d+$/.test(token) && !NAME_STOP_WORDS.has(token.toLowerCase()));
    const preferred = tokens.filter(token => token.length >= 3);
    const chosen = (preferred.length > 0 ? preferred : tokens).slice(0, 2);
    const name = chosen.map(token => token.charAt(0).toUpperCase() + token.slice(1, 16).toLowerCase()).join("");
    return name || "RemoteJob";
}

function isTerminalStatus(status) {
    return typeof status === "string" && status !== "" && !["running", "queued", "pending", "starting"].includes(status);
}

function abortableSleep(ms, signal) {
    return new Promise(resolve => {
        if (signal?.aborted) return resolve();
        const timer = setTimeout(done, ms);
        function done() {
            clearTimeout(timer);
            signal?.removeEventListener("abort", done);
            resolve();
        }
        signal?.addEventListener("abort", done, { once: true });
    });
}

function elapsedLabel(ms) {
    const s = Math.max(0, Math.floor(ms / 1000));
    return s < 60 ? `${s}s` : s < 3600 ? `${Math.floor(s / 60)}m${String(s % 60).padStart(2, "0")}s` : `${Math.floor(s / 3600)}h${String(Math.floor(s % 3600 / 60)).padStart(2, "0")}m`;
}

function jobLabel(job) {
    return job.name ? `${job.name} (${job.jobId})` : job.jobId;
}

function oneLine(value, max = 160) {
    const text = String(value ?? "").replace(/\s+/g, " ").trim();
    return text.length > max ? `${text.slice(0, max - 3)}...` : text;
}

function clipText(text, max) {
    return text.length > max ? `${text.slice(0, max)}\n... (${text.length - max} more chars)` : text;
}

const isRecord = value => value !== null && typeof value === "object" && !Array.isArray(value);

function contentText(content) {
    if (typeof content === "string") return content;
    if (!Array.isArray(content)) return "";
    return content.filter(part => isRecord(part) && part.type === "text" && typeof part.text === "string").map(part => part.text).join("\n");
}

function compactValue(value, depth = 0) {
    if (typeof value === "string") return value.length > ARG_MAX_CHARS ? `${value.slice(0, ARG_MAX_CHARS)}...` : value;
    if (Array.isArray(value)) return depth >= 2 ? `[${value.length} items]` : value.slice(0, 20).map(item => compactValue(item, depth + 1));
    if (isRecord(value)) {
        if (depth >= 2) return "{...}";
        const out = {};
        for (const [key, item] of Object.entries(value).slice(0, 30)) out[key] = compactValue(item, depth + 1);
        return out;
    }
    return value;
}

function argsLine(args) {
    if (!isRecord(args)) return "";
    return oneLine(Object.entries(args).map(([key, value]) => `${key}=${typeof value === "string" ? value : JSON.stringify(value)}`).join(" "), 120);
}

function lastTextLine(text) {
    const lines = String(text || "").split("\n").map(line => line.trim()).filter(Boolean);
    return lines.length ? oneLine(lines[lines.length - 1]) : "";
}

function effectiveThinking(value) {
    return typeof value === "string" && value && value !== "auto" ? value : "";
}

function compactMessage(message) {
    if (!isRecord(message)) return undefined;
    const timestamp = typeof message.timestamp === "number" ? message.timestamp : Date.now();
    if (message.role === "user" || message.role === "developer") {
        const text = contentText(message.content).trim();
        return text ? { role: message.role, content: [{ type: "text", text: clipText(text, MESSAGE_MAX_CHARS) }], timestamp } : undefined;
    }
    if (message.role === "toolResult") {
        return {
            role: "toolResult", toolCallId: String(message.toolCallId || ""), toolName: String(message.toolName || ""), isError: message.isError === true,
            content: [{ type: "text", text: clipText(contentText(message.content), TOOL_RESULT_MAX_CHARS) }], timestamp,
        };
    }
    if (message.role !== "assistant") return undefined;
    const content = [];
    for (const part of Array.isArray(message.content) ? message.content : [{ type: "text", text: contentText(message.content) }]) {
        if (!isRecord(part)) continue;
        if (part.type === "text" && typeof part.text === "string" && part.text.trim()) content.push({ type: "text", text: clipText(part.text, MESSAGE_MAX_CHARS) });
        else if (part.type === "toolCall" && typeof part.name === "string") content.push({ type: "toolCall", id: String(part.id || ""), name: part.name, arguments: compactValue(isRecord(part.arguments) ? part.arguments : {}) });
    }
    const errorMessage = typeof message.errorMessage === "string" ? oneLine(message.errorMessage, 500) : "";
    if (content.length === 0 && !errorMessage) return undefined;
    const out = { role: "assistant", content, stopReason: typeof message.stopReason === "string" ? message.stopReason : "stop", timestamp };
    for (const key of ["api", "provider", "model"]) if (typeof message[key] === "string") out[key] = message[key];
    if (isRecord(message.usage)) out.usage = message.usage;
    if (errorMessage) out.errorMessage = errorMessage;
    return out;
}

function messageDisplay(message) {
    const lines = [];
    if (message.role === "assistant") {
        for (const part of message.content) {
            if (part.type === "text") lines.push(...part.text.split("\n"));
            else lines.push(`* ${part.name}${argsLine(part.arguments) ? ` ${argsLine(part.arguments)}` : ""}`);
        }
        if (message.errorMessage) lines.push(`! ${message.errorMessage}`);
    } else if (message.role === "toolResult") {
        const body = contentText(message.content).split("\n").filter(line => line.trim());
        const shown = body.slice(0, 6).map(line => `    ${oneLine(line, 200)}`);
        lines.push(`  ${message.isError ? "error" : "result"} ${message.toolName}${body.length ? ":" : " (empty)"}`, ...shown);
        if (body.length > shown.length) lines.push(`    (${body.length - shown.length} more lines)`);
    } else {
        for (const line of contentText(message.content).split("\n")) lines.push(`> ${line}`);
    }
    lines.push("");
    return lines;
}

function createJobFeed(jobId) {
    let inflight;
    const feed = {
        jobId, cursor: 0, display: [], liveText: "",
        status: "running", streamClosed: false, hasMore: false, captureError: "", missing: "", noLog: false,
        model: "", thinking: "", activity: "running", progress: "", messages: [], sync: undefined,
    };
    const show = lines => {
        feed.display.push(...lines);
        if (feed.display.length > DISPLAY_MAX_LINES) feed.display.splice(0, feed.display.length - DISPLAY_MAX_LINES);
    };
    const observeModel = model => {
        if (!model || model === feed.model) return;
        feed.model = model;
        show([`[model ${model}]`]);
    };
    const observeThinking = level => {
        const value = effectiveThinking(level);
        if (!value || value === feed.thinking) return;
        feed.thinking = value;
        show([`[thinking ${value}]`]);
    };
    const reset = () => {
        Object.assign(feed, { display: [], liveText: "", model: "", thinking: "", activity: "running", progress: "", messages: [] });
    };
    const project = event => {
        switch (event.type) {
            case "agent_start":
                feed.activity = "running";
                break;
            case "agent_end":
                if (event.isTerminal !== false) feed.activity = "idle";
                feed.liveText = "";
                break;
            case "message_start":
                if (isRecord(event.message) && event.message.role === "assistant") feed.liveText = "";
                break;
            case "message_update": {
                const update = event.assistantMessageEvent;
                if (isRecord(update) && update.type === "text_delta" && typeof update.delta === "string") feed.liveText = (feed.liveText + update.delta).slice(-LIVE_TEXT_MAX);
                else if (isRecord(event.message) && event.message.role === "assistant") feed.liveText = contentText(event.message.content).slice(-LIVE_TEXT_MAX);
                else break;
                const line = lastTextLine(feed.liveText);
                if (line) feed.progress = line;
                break;
            }
            case "message_end": {
                const message = compactMessage(event.message);
                if (!message) break;
                if (message.role === "assistant") {
                    feed.liveText = "";
                    if (message.provider && message.model) observeModel(`${message.provider}/${message.model}`);
                    const line = lastTextLine(contentText(message.content));
                    if (line) feed.progress = line;
                }
                if (message.role !== "developer") feed.messages.push(message);
                show(messageDisplay(message));
                break;
            }
            case "tool_execution_start":
                if (typeof event.toolName === "string") feed.progress = oneLine(`tool ${event.toolName} ${argsLine(event.args)}`);
                break;
            case "model_changed":
                if (isRecord(event.model) && typeof event.model.provider === "string" && typeof event.model.id === "string") observeModel(`${event.model.provider}/${event.model.id}`);
                break;
            case "thinking_level_changed":
                observeThinking(event.resolved ?? event.thinkingLevel);
                break;
        }
    };
    const pumpPages = async signal => {
        for (let pages = 0; pages < PUMP_MAX_PAGES; pages++) {
            const res = await callSupervisorTool(resolveEndpoint(), "events", { job_id: jobId, after: feed.cursor, limit: EVENTS_PAGE_LIMIT, ...(feed.watch ? { watcher_session_id: feed.watch } : {}) }, { signal, timeoutMs: 30000 });
            if (!res.ok) {
                if (/not found|unknown job|no such job/i.test(res.error)) feed.missing = res.error;
                else if (/no RPC event log/i.test(res.error)) feed.noLog = true;
                else throw new Error(res.error);
                return;
            }
            const page = parseRecord(res.text);
            if (!page || !Number.isSafeInteger(page.next_cursor) || !Array.isArray(page.events)) throw new Error("Supervisor returned an invalid event page");
            if (page.reset === true) reset();
            else if (page.from_cursor !== feed.cursor) throw new Error("Supervisor returned an event page for a different cursor");
            for (const row of page.events) if (isRecord(row) && isRecord(row.event)) project(row.event);
            feed.cursor = page.next_cursor;
            if (typeof page.status === "string") feed.status = page.status;
            feed.sync = page.sync;
            feed.retry = page.retry_state;
            feed.quotaRecoveries = page.quota_recoveries;
            feed.deadline = page.deadline;
            feed.streamClosed = page.stream_closed === true;
            feed.hasMore = page.has_more === true;
            feed.captureError = typeof page.capture_error === "string" ? page.capture_error : "";
            if (!feed.model && typeof page.model_resolved === "string") observeModel(page.model_resolved);
            if (typeof page.thinking === "string") observeThinking(page.thinking);
            if (!feed.hasMore) return;
        }
    };
    feed.pump = signal => {
        inflight ??= pumpPages(signal).finally(() => { inflight = undefined; });
        return inflight;
    };
    feed.drained = () => isTerminalStatus(feed.status) && feed.streamClosed && !feed.hasMore;
    feed.view = () => (feed.liveText.trim() ? [...feed.display, ...feed.liveText.split("\n")] : feed.display);
    return feed;
}

const MECHANISMS = { agent: "extension agent", hook: "async job hook", job: "extension job", fallback: "fallback poller" };

const completionStatus = status => (status === "done" ? "done" : /^cancel/.test(String(status)) ? "cancelled" : "failed");

const phaseName = sync => (sync?.phase && sync.phase !== "working" ? sync.phase : "");

const phaseText = sync => sync?.phase === "reconnecting"
    ? `reconnecting (attempts: ${sync.attempts ?? 0}${sync.last_error ? `, last error: ${oneLine(sync.last_error, 200)}` : ""})`
    : sync?.phase === "repairing" && sync.landing?.tries ? `repairing (try ${sync.landing.tries})`
    : phaseName(sync);

const checkoutNote = sync => sync?.removed ? `checkout removed ${sync.removed}` : sync?.kept ? `checkout kept: ${oneLine(sync.kept, 200)}` : "";

// Where the work of an ended job is, for other plugins; syncLine says it to the agent.
function workState(sync) {
    if (!isRecord(sync)) return undefined;
    const landing = isRecord(sync.landing) ? sync.landing : undefined;
    const beside = sync.extras > 0 ? { extras: sync.extras } : {};
    if (sync.landed && landing?.apply) return { state: "applied", ...beside };
    if (sync.landed && landing?.commit) return { state: "landed", commit: landing.commit, branch: landing.branch, verified: landing.verified === true && !landing.hooks_changed, ...beside };
    if (!sync.error && !sync.branch && !(sync.extras > 0)) {
        if (sync.unstarted) return { state: "unstarted" };
        if (sync.changed === false) return { state: "unchanged" };
    }
    const reason = sync.error || landing?.reason;
    return { state: "waiting", ...(sync.branch ? { branch: sync.branch } : {}), ...(reason ? { reason: String(reason) } : {}), ...(landing?.partial ? { partial: String(landing.partial) } : {}), ...beside };
}

function syncLine(sync, jobId) {
    if (!isRecord(sync)) return "";
    if (sync.error) return `Its work could not be fetched. ${oneLine(sync.error, 1500)}`;
    const landing = isRecord(sync.landing) ? sync.landing : undefined;
    const extras = sync.extras > 0 ? sync.extras : 0;
    const kept = where => `${extras} ${extras === 1 ? "commit or stash of the agent is" : "commits or stashes of the agent are"} kept ${where}as refs/omp-supervisor/${jobId}/extra/<n>`;
    const beside = extras ? ` ${kept("beside it ")}.` : "";
    if (sync.landed && landing?.apply) return `Its edits are in your folder, uncommitted.${beside}`;
    if (sync.landed && landing?.commit) return `Its work landed as ${String(landing.commit).slice(0, 8)} on ${landing.branch}${landing.left_branch ? ", which your folder is not on any more" : ""} (${landing.verified ? landing.hooks_changed ? "checks passed, before the hooks changed files" : "checks passed" : "unverified: no check command"}).${beside}`;
    if (!sync.branch) {
        if (extras) return `There is no branch, but ${kept("")}.`;
        return sync.changed === false ? "Nothing changed, so there is no branch." : "";
    }
    // Two dots: what differs from the snapshot, also where the agent went below it.
    const since = landing?.since || sync.base;
    const diff = since ? `; see it with \`git diff ${since}..${sync.branch}\`` : "";
    // Uncut: the commands that finish and undo a half written folder have to stay whole.
    if (landing?.partial) return `${landing.apply ? "Your folder holds part of the change" : "A worktree holds part of the landing"}. ${landing.partial} Its work is on ${sync.branch}${diff}.${beside}`;
    if (landing?.apply && landing.state === "waiting" && landing.reason) {
        const yours = landing.handed ? " This is yours to solve now: bring the files you need from that branch into your folder, without a `git merge`: its history can hold older uncommitted edits of the user. If you cannot, ask the user." : "";
        return `Nothing was changed in your folder, because ${oneLine(landing.reason, 1500)}. Its work is on ${sync.branch}${diff}.${beside}${yours}`;
    }
    if (landing?.state === "waiting" && landing.reason) {
        const yours = landing.handed && since
            ? ` This is yours to solve now: \`git merge-tree --write-tree --merge-base=${since} ${landing.branch} ${sync.branch}\` shows how the change merges. Resolve that and commit the result onto ${landing.branch}. Do not \`git merge\` ${sync.branch}: its history can hold uncommitted edits of the user. If you cannot, ask the user.`
            : "";
        return `Its work waits on ${sync.branch} because ${oneLine(landing.reason, 1500)}${diff}.${beside}${yours}`;
    }
    return `Its work is on branch ${sync.branch}${diff}.${beside}`;
}

const HOST_ASKED_ENTRY = "supervisor-host-asked";
// An unanswered question changes nothing: a held job goes on waiting until its deadline.
const HOST_QUESTION_TIMEOUT_MS = 10 * 60 * 1000;
const HOST_RETRY = "Retry";
const HOST_SKIP = "Skip for this session";

const hostName = host => `${host.machine}${Array.isArray(host.via) && host.via.length ? ` (reached through ${host.via.join(", ")})` : ""}`;

// A subagent, a Supervisor job's session and a session without a user never ask: the hub skips the host for them.
const attended = ctx => Boolean(ctx?.hasUI) && ctx.agent?.kind !== "sub" && !process.env.OMP_SUPERVISOR_CHILD && typeof ctx.ui?.select === "function";

// omp answers a question that timed out with the option the cursor is on, which nobody chose.
async function askUser(ctx, title, options, signal) {
    let timedOut = false;
    const choice = await ctx.ui.select(title, options, { timeout: HOST_QUESTION_TIMEOUT_MS, onTimeout: () => { timedOut = true; }, ...(signal ? { signal } : {}) });
    return timedOut || signal?.aborted ? undefined : choice;
}

function createHostQuestions(pi) {
    const asked = new Set();
    let queue = Promise.resolve();
    const ask = async (ctx, sessionId, host, jobId) => {
        const choice = await askUser(ctx, `${hostName(host)} is not answering. What now?`, [HOST_RETRY, HOST_SKIP]);
        if (choice !== HOST_RETRY && choice !== HOST_SKIP) return;
        const res = await callSupervisorTool(resolveEndpoint(), "hosts", { action: choice === HOST_SKIP ? "skip" : "retry", machine: host.machine, caller_root_session_id: sessionId, job_id: jobId });
        if (!res.ok) ctx.ui.notify?.(`The Supervisor did not take the answer about ${host.machine}: ${res.error}`, "warning");
    };
    return {
        mode: ctx => (attended(ctx) ? "ask" : "skip"),
        report(ctx, sessionId, hosts, held, jobId) {
            if (!Array.isArray(hosts)) return "";
            return hosts.map(host => {
                const why = host.reason ? ` (${oneLine(host.reason, 300)})` : "";
                if (host.skipped || !attended(ctx)) return `\n${hostName(host)} did not answer${why} and is skipped for this session.`;
                const known = asked.has(`${sessionId}\0${host.machine}`) || (ctx.sessionManager.getEntries?.() ?? [])
                    .some(entry => entry.type === "custom" && entry.customType === HOST_ASKED_ENTRY && entry.data?.machine === host.machine);
                if (!known) {
                    asked.add(`${sessionId}\0${host.machine}`);
                    try {
                        pi.appendEntry(HOST_ASKED_ENTRY, { machine: host.machine });
                    } catch { }
                    queue = queue.then(() => ask(ctx, sessionId, host, jobId)).catch(() => { });
                }
                return `\n${hostName(host)} is not answering${why}; ${held ? "the job waits for it" : "the job runs elsewhere"}.`;
            }).join("");
        },
    };
}

const hashed = text => createHash("sha256").update(text).digest("hex");
const spawnKey = (agent, task) => hashed(`${agent || "task"}\0${task}`);

const NEED_ANYWAY = "Start anyway";
const NEED_CANCEL = "Cancel";

// The hub starts nothing on a named host that lacks what the repository needs: its user says how to go on.
const INSTALL_MAX_TIME = "20m";
const INSTALL_MAX_COST = "1";

function createNeedQuestions() {
    const open = new Map();
    const accepted = new Set();
    const gap = lacks => [...lacks.programs ?? [], ...lacks.other ?? []].map(need => oneLine(need, 80)).join(", ");
    return {
        gap,
        /**
         * "install", "anyway", "no" or "" when nobody answered. Spawns that meet the same gap at once share one question,
         * which closes once all of them were aborted.
         */
        ask(ctx, sessionId, lacks, signal) {
            const programs = lacks.programs ?? [], other = lacks.other ?? [];
            const key = JSON.stringify([sessionId, lacks.machine, programs, other]);
            if (accepted.has(key)) return Promise.resolve("anyway");
            if (!attended(ctx) || signal?.aborted) return Promise.resolve("");
            let question = open.get(key);
            if (!question) {
                const install = `Install ${programs.length > 1 ? "them" : "it"} on ${lacks.machine}`;
                const closing = new AbortController();
                question = { waiting: 0, closing };
                question.answer = askUser(ctx, `${lacks.machine} has no ${gap(lacks)}, which this repository needs. What now?`,
                    // The first is preselected: a stray Enter must neither install nor start anything.
                    [NEED_CANCEL, ...(other.length === 0 ? [install] : []), NEED_ANYWAY], closing.signal,
                ).then(choice => {
                    if (choice === NEED_ANYWAY) accepted.add(key);
                    return choice === install ? "install" : choice === NEED_ANYWAY ? "anyway" : choice === NEED_CANCEL ? "no" : "";
                }, () => "").finally(() => open.get(key) === question && open.delete(key));
                open.set(key, question);
            }
            question.waiting++;
            const { promise, resolve } = Promise.withResolvers();
            const aborted = () => {
                if (--question.waiting === 0) {
                    if (open.get(key) === question) open.delete(key);
                    question.closing.abort();
                }
                resolve("");
            };
            signal?.addEventListener("abort", aborted, { once: true });
            return Promise.race([question.answer, promise]).finally(() => signal?.removeEventListener("abort", aborted));
        },
    };
}

const installTask = (machine, programs) => `The user asked you to install these command-line programs on this machine (${machine}): ${programs.join(", ")}.

- Use the package manager this machine already has, and install for the current user only where it can do that.
- Install nothing else, and change no project files and no settings beyond what the installation needs.
- If an installation needs administrator rights, a password or a choice, stop and report the exact command the user has to run.
- Each program has to be found by a new non-login SSH session, since later jobs run in one. Afterwards look each up in a fresh shell, and report its path and version. If it is only found in a login shell, say which folder is missing on PATH.`;

const JOB_EVENT = "supervisor:job";
const taskOf = job => job.offload?.assignment ?? job.task;

// The hub answers a message to an ended job with a new job, which goes on with its work.
function continuedJob(from, jobId, session = from?.offload?.session) {
    return {
        jobId, name: from?.name || jobId, machine: from?.machine, model: from?.model, thinking: from?.thinking, startedAt: Date.now(),
        ...(from?.task ? { task: from.task } : {}),
        ...(from?.offload ? { offload: { ...from.offload, session } } : {}),
    };
}

function createJobTracker(pi) {
    let ctx;
    let timer;
    let pumping = false;
    let closing = new AbortController();
    let widgetShown = false;
    const jobs = new Map();
    const known = new Map();
    const feeds = new Map();
    const settled = new Set();
    const waves = new Map();
    // Spawns whose job ended before its agent ran: the same spawn stays here from now on.
    const keptHere = new Set();

    const mode = () => (typeof ctx?.startAgent === "function" ? "agent"
        : typeof ctx?.asyncJobs?.register === "function" ? "hook"
        : typeof ctx?.startAsyncJob === "function" ? "job"
        : "fallback");

    const feedFor = jobId => {
        let feed = feeds.get(jobId);
        if (!feed) {
            feed = createJobFeed(jobId);
            feeds.set(jobId, feed);
        }
        return feed;
    };

    const append = (state, job, extra = {}) => {
        try {
            pi.appendEntry(JOB_ENTRY_TYPE, { state, jobId: job.jobId, name: job.name, machine: job.machine, startedAt: job.startedAt, ...(job.wave ? { wave: job.wave } : {}), ...(job.task ? { task: job.task } : {}), ...(job.offload ? { offload: job.offload } : {}), ...extra });
        } catch { }
    };
    // The job an entry that append wrote stands for.
    const restoredJob = data => ({ jobId: data.jobId, name: data.name, machine: data.machine, startedAt: Number(data.startedAt) || Date.now(), ...(typeof data.wave === "string" && data.wave ? { wave: data.wave } : {}), ...(typeof data.task === "string" && data.task ? { task: data.task } : {}), ...(data.offload ? { offload: data.offload } : {}) });

    const progressLine = job => {
        const feed = feeds.get(job.jobId);
        const state = phaseText(feed?.sync) || (feed?.activity === "idle" ? "idle" : feed?.status || "running");
        const model = feed?.model || job.model;
        const thinking = feed?.thinking || job.thinking;
        return `${state}, ${elapsedLabel(Date.now() - job.startedAt)}${model ? `, ${model}${thinking ? `:${thinking}` : ""}` : ""}${feed?.progress ? `: ${feed.progress}` : ""}`;
    };

    const renderWidget = () => {
        if (!ctx?.hasUI || typeof ctx.ui?.setWidget !== "function") return;
        const shown = [...jobs.values()].filter(job => job.tracking === "fallback");
        if (shown.length === 0) {
            if (widgetShown) ctx.ui.setWidget(WIDGET_KEY, undefined);
            widgetShown = false;
            return;
        }
        widgetShown = true;
        ctx.ui.setWidget(WIDGET_KEY, [`Remote jobs running: ${shown.length}`, ...shown.map(job => oneLine(`  ${jobLabel(job)}${job.machine ? ` on ${job.machine}` : ""}, ${progressLine(job)}`, 240))]);
    };

    const stopTimerIfIdle = () => {
        if (timer === undefined || [...jobs.values()].some(job => job.tracking === "fallback")) return;
        ctx?.clearTimer?.(timer);
        timer = undefined;
    };

    const settle = (job, status) => {
        if (settled.has(job.jobId)) return false;
        settled.add(job.jobId);
        jobs.delete(job.jobId);
        job.finalStatus = status;
        if (!job.waveGroup) append("settled", job, { status, cursor: feeds.get(job.jobId)?.cursor ?? 0 });
        renderWidget();
        stopTimerIfIdle();
        return true;
    };

    const joinWave = job => {
        if (!job.wave || job.waveGroup) return;
        let group = waves.get(job.wave);
        if (!group) {
            group = { name: job.wave, members: [] };
            waves.set(job.wave, group);
        }
        group.members.push(job);
        job.waveGroup = group;
    };

    const sendResults = items => {
        if (items.length === 0) return;
        const [first] = items;
        const details = items.length === 1
            ? { jobId: first.job.jobId, name: first.job.name, machine: first.job.machine, status: first.status }
            : { wave: first.job.wave, jobs: items.map(({ job, status }) => ({ jobId: job.jobId, name: job.name, machine: job.machine, status })) };
        pi.sendMessage({ customType: RESULT_MESSAGE_TYPE, content: items.map(item => item.text).join("\n\n"), display: true, details }, { deliverAs: "followUp", triggerTurn: true });
    };

    const emit = (job, delivery) => {
        if (delivery?.release) {
            delivery.release();
            return undefined;
        }
        return delivery ? { job, text: delivery.text, status: delivery.status } : undefined;
    };

    const hand = (job, delivery) => {
        const group = job.waveGroup;
        if (!group) {
            const item = emit(job, delivery);
            if (item) sendResults([item]);
            return;
        }
        job.waveHeld = { delivery };
        if (group.members.some(member => !member.waveHeld)) return;
        if (waves.get(group.name) === group) waves.delete(group.name);
        const items = [];
        for (const member of group.members) {
            append("settled", member, { status: member.finalStatus, cursor: feeds.get(member.jobId)?.cursor ?? 0 });
            const item = emit(member, member.waveHeld.delivery);
            if (item) items.push(item);
        }
        sendResults(items);
    };

    const finalReport = async (job, status, signal, note = "") => {
        const res = await callSupervisorTool(resolveEndpoint(), "result", { job_id: job.jobId, max_chars: RESULT_MAX_CHARS }, { signal, timeoutMs: 30000 });
        const payload = res.ok ? parseRecord(res.text) : undefined;
        const finalStatus = payload?.status || status;
        const machine = payload?.machine || job.machine;
        const model = payload?.model_resolved || payload?.model;
        const head = `Remote job ${jobLabel(job)} ended: ${finalStatus}${machine ? ` on ${machine}` : ""}${model ? `, model ${model}` : ""}.`;
        if (!res.ok) return { status: finalStatus, work: workState(feeds.get(job.jobId)?.sync), text: `${head}\nThe result could not be read (${res.error}); use remote op result with to ${job.jobId}.${note}` };
        const work = syncLine(payload?.sync, job.jobId);
        if (job.offload && payload?.sync?.unstarted && finalStatus === "error") {
            keptHere.add(spawnKey(job.offload.agent, job.offload.assignment));
            note += `\n\nIts agent never ran. Start it again with task, under the name ${job.name} and with the same assignment: it will run on this machine.`;
        }
        const mail = Array.isArray(payload?.sync?.messages) ? payload.sync.messages : [];
        const said = mail.length ? `\n\nMessages from the job:\n${mail.join("\n\n")}` : "";
        const warnings = Array.isArray(payload?.sync?.warnings) ? payload.sync.warnings : [];
        const caution = warnings.length ? `\n\nWarnings:\n${warnings.map(warning => `- ${oneLine(warning, 1500)}`).join("\n")}` : "";
        const report = typeof payload?.report === "string" && payload.report.trim() ? payload.report.trim() : res.text.trim() || "(no report)";
        return { status: finalStatus, work: workState(payload?.sync), text: `${head}\n\n${report}${payload?.truncated ? `\n\n(report truncated; remote op result with to ${job.jobId} reads it again)` : ""}${said}${note}${caution}${work ? `\n\n${work}` : ""}` };
    };

    const readStatus = async (job, signal) => {
        const res = await callSupervisorTool(resolveEndpoint(), "status", { job_id: job.jobId }, { signal, timeoutMs: 30000 });
        if (!res.ok) return { error: res.error, missing: /not found|unknown job|no such job/i.test(res.error) };
        const payload = parseRecord(res.text);
        if (!payload) return { error: "unreadable status" };
        return { payload };
    };

    const reportWait = (job, feed) => {
        const retry = feed.retry;
        const until = retry?.startedAtMs + retry?.delayMs;
        if (feed.status !== "running" || !(new Date(until).getTime() > Date.now())) {
            job.retryUntil = undefined;
            const count = feed.quotaRecoveries;
            if (feed.status === "running" && (count === 1 || count === 2) && count > (job.quotaRecoveries ?? 0)) {
                const label = oneLine(jobLabel(job)).replaceAll("<", "&lt;");
                const content = `${label}: resumed after quota pause (${count}/2).`;
                pi.sendMessage({ customType: "worker-retry", content, display: true }, { deliverAs: "followUp", triggerTurn: true });
                job.quotaRecoveries = count;
            }
            return;
        }
        if (job.retryUntil === until && job.retryDeadline === feed.deadline) return;
        const recovery = retry.recoveryAttempt === 1 || retry.recoveryAttempt === 2;
        const limited = recovery || /\b429\b|rate[_ -]?limit|usage limit|quota/i.test(retry.errorMessage);
        if (!limited && retry.delayMs < 60000) return;
        const label = oneLine([jobLabel(job), job.machine, feed.model || job.model].filter(Boolean).join(" · ")).replaceAll("<", "&lt;");
        const reason = recovery ? `paused for quota recovery (${retry.recoveryAttempt}/2)` : limited ? "rate limited" : "retrying";
        const deadline = Date.parse(feed.deadline);
        const timing = until >= deadline
            ? `The deadline ${new Date(deadline).toISOString()} expires before retry at ${new Date(until).toISOString()}. Extend explicitly or let it expire.`
            : `Next attempt ${new Date(until).toISOString()}. Wait, extend or cancel the job.`;
        const content = `${label}: ${reason}. ${timing}`;
        pi.sendMessage({ customType: "worker-retry", content, display: true }, { deliverAs: "followUp", triggerTurn: true });
        job.retryUntil = until;
        job.retryDeadline = feed.deadline;
    };

    const observe = async (job, signal) => {
        const feed = feedFor(job.jobId);
        try {
            await feed.pump(signal);
        } catch {
            return undefined;
        }
        if (feed.missing) return { status: "lost", text: `Remote job ${jobLabel(job)} is no longer known to the Supervisor: ${feed.missing}` };
        // A synced job keeps running without a process until its work is back.
        if (feed.captureError && !(feed.sync?.phase && !isTerminalStatus(feed.status))) {
            const outcome = await finalReport(job, "error", signal, `\n\nThe Supervisor lost the job's event stream: ${feed.captureError}`);
            return { status: "error", failed: true, ended: isTerminalStatus(outcome.status) ? outcome.status : "error", work: outcome.work, text: outcome.text };
        }
        if (feed.noLog) {
            const state = await readStatus(job, signal);
            if (state.missing) return { status: "lost", text: `Remote job ${jobLabel(job)} is no longer known to the Supervisor: ${state.error}` };
            if (state.payload) {
                feed.status = state.payload.status || feed.status;
                feed.retry = state.payload.retry_state;
                feed.quotaRecoveries = state.payload.quota_recoveries;
                feed.deadline = state.payload.deadline;
                feed.sync = state.payload.sync;
                reportWait(job, feed);
                if (typeof state.payload.last_tool === "string" && state.payload.last_tool) feed.progress = `tool ${state.payload.last_tool}`;
                if (isTerminalStatus(state.payload.status)) return finalReport(job, state.payload.status, signal);
            }
            return undefined;
        }
        reportWait(job, feed);
        return feed.drained() ? finalReport(job, feed.status, signal) : undefined;
    };

    const release = async (job, status, signal) => {
        if (!settle(job, status)) return;
        const { promise, resolve } = Promise.withResolvers();
        signal.addEventListener("abort", resolve, { once: true });
        hand(job, { release: resolve });
        await promise;
    };

    const abandon = async (job, isShutdown) => {
        if (isShutdown?.()) return `Remote job ${jobLabel(job)} keeps running; this session ended.`;
        const res = await callSupervisorTool(resolveEndpoint(), "cancel", { job_id: job.jobId }, { timeoutMs: 15000 });
        if (settle(job, "canceled")) hand(job, undefined);
        const answer = res.ok ? parseRecord(res.text) : undefined;
        if (answer?.canceled === false) return `Remote job ${jobLabel(job)} was not canceled: ${oneLine(answer.reason, 500)} Read it with remote op result with to ${job.jobId}.`;
        const unfinished = answer?.phase === "collecting" ? " Its work is still being collected" : answer?.phase === "landing" ? " Its work was about to land and stays on its branch" : "";
        return `Remote job ${jobLabel(job)} canceled.${unfinished ? `${unfinished}; remote op result with to ${job.jobId} says where it arrived.` : ""}`;
    };

    const runHookJob = job => async ({ signal, isShutdown, reportProgress }) => {
        for (;;) {
            if (signal.aborted) return abandon(job, isShutdown);
            const outcome = await observe(job, signal);
            if (signal.aborted) continue;
            if (outcome) {
                await release(job, outcome.status, signal);
                if (outcome.failed) throw new Error(outcome.text);
                return outcome.text;
            }
            try {
                await reportProgress(progressLine(job));
            } catch { }
            await abortableSleep(HOOK_POLL_MS, signal);
        }
    };

    // Other plugins, an issue tracker for one, follow a job by this: omp's own events do not say which job an agent
    // stands for or where its work went.
    const tell = (state, agentId, job, extra) => {
        try {
            pi.events?.emit(JOB_EVENT, { state, agentId, jobId: job.jobId, machine: job.machine, ...extra });
        } catch { }
    };
    const tellEnd = (agentId, job, { ended, status, work }) => tell("ended", agentId, job, { status: ended ?? status, ...(work ? { work } : {}) });

    // The hub refuses a cancel that comes too late, and that work still lands. Asked with status: reading the events
    // of a canceled job would tell the hub that its session still wants the work.
    const tellCanceledEnd = async (agentId, job, signal) => {
        for (const until = Date.now() + CANCEL_SETTLE_MS; Date.now() < until && !signal.aborted; await abortableSleep(HOOK_POLL_MS, signal)) {
            const { payload, missing } = await readStatus(job, signal).catch(() => ({}));
            if (signal.aborted) return;
            if (missing) return tellEnd(agentId, job, { status: "lost" });
            if (isTerminalStatus(payload?.status) && !payload.sync?.phase) return tellEnd(agentId, job, { status: payload.status, work: workState(payload.sync) });
        }
        if (!signal.aborted) tellEnd(agentId, job, { status: "unknown" });
    };

    const runAgent = job => async ({ id, signal, isShutdown, append: record, setActivity }) => {
        let recorded = 0;
        let activity = "";
        const session = closing.signal;
        tell("started", id, job, taskOf(job) ? { task: taskOf(job) } : {});
        for (;;) {
            if (signal.aborted) {
                const text = await abandon(job, isShutdown);
                if (!isShutdown?.()) void tellCanceledEnd(id, job, session);
                return text;
            }
            const outcome = await observe(job, signal);
            const feed = feedFor(job.jobId);
            if (feed.messages.length > recorded) {
                const batch = feed.messages.slice(recorded);
                recorded = feed.messages.length;
                try {
                    record(batch);
                } catch { }
            }
            if (signal.aborted) continue;
            if (outcome) {
                tellEnd(id, job, outcome);
                await release(job, outcome.status, signal);
                if (outcome.failed || completionStatus(outcome.status) !== "done") throw new Error(outcome.text);
                return outcome.text;
            }
            const line = phaseText(feed.sync) || feed.progress || feed.activity;
            if (line !== activity) {
                activity = line;
                try {
                    setActivity(line);
                } catch { }
            }
            await abortableSleep(HOOK_POLL_MS, signal);
        }
    };

    const deliver = (job, text, status) => {
        if (!settle(job, status)) return;
        hand(job, { text, status });
    };

    const pumpAll = async () => {
        if (pumping) return;
        pumping = true;
        try {
            for (const job of [...jobs.values()]) {
                if (!jobs.has(job.jobId)) continue;
                try {
                    if (job.tracking === "fallback") {
                        const outcome = await observe(job);
                        if (outcome) deliver(job, outcome.text, outcome.status);
                    }
                } catch { }
            }
        } finally {
            pumping = false;
            renderWidget();
        }
    };

    const ensureTimer = () => {
        if (timer === undefined) timer = ctx.setInterval(() => void pumpAll(), PUMP_MS);
        void pumpAll();
    };

    const steerJob = async (job, text, steerMode) => {
        const tool = steerMode === "follow_up" ? "message" : "steer";
        const sessionId = ctx?.sessionManager?.getSessionId?.();
        const args = { job_id: job.jobId, text, mode: steerMode === "follow_up" ? "follow_up" : "steer" };
        if (sessionId) args.sender_session_id = sessionId;
        const res = await callSupervisorTool(resolveEndpoint(), tool, args, { timeoutMs: 30000 });
        if (!res.ok) throw new Error(`Supervisor ${tool} failed: ${res.error}`);
        return parseRecord(res.text) ?? {};
    };

    const pollJob = job => {
        job.tracking = "fallback";
        joinWave(job);
        ensureTimer();
        renderWidget();
    };

    // The hub applies an offloaded job's work only while the session that started it reads its events.
    const watch = job => {
        if (job.offload) feedFor(job.jobId).watch = job.offload.session;
    };

    const agentSpec = first => {
        let job = first;
        const relay = ({ from, text, operator }) => (operator ? text : `${from}: ${text}`);
        const spec = {
            name: first.name || first.jobId,
            agent: first.offload ? first.offload.agent : "supervisor",
            description: first.offload ? `task on ${first.machine}` : `Remote job ${first.jobId}${first.machine ? ` on ${first.machine}` : ""}`,
            ...(taskOf(first) ? { task: taskOf(first) } : {}),
            recordOperatorMessages: false,
            onMessage: async message => {
                if (settled.has(job.jobId)) throw new Error(`Remote job ${jobLabel(job)} has ended; message it again once this turn ends to continue its session.`);
                await steerJob(job, relay(message), "steer");
            },
            onFollowUp: async (message, turn) => {
                const receipt = await steerJob(job, relay(message), "follow_up");
                const nextId = typeof receipt.job_id === "string" ? receipt.job_id : "";
                if (!nextId.startsWith("sub_") || nextId === job.jobId) throw new Error(`The Supervisor did not continue ${jobLabel(job)}: ${JSON.stringify(receipt)}`);
                job = { ...continuedJob(first, nextId), agentId: first.agentId, tracking: "agent" };
                watch(job);
                known.set(job.jobId, job);
                jobs.set(job.jobId, job);
                append("spawned", job);
                return runAgent(job)(turn);
            },
        };
        if (first.model) spec.model = first.model;
        return spec;
    };

    const startAgentJob = async job => {
        try {
            job.agentId = (await ctx.startAgent(agentSpec(job), runAgent(job))).id;
        } catch {
            pollJob(job);
        }
    };

    const follow = job => {
        if (!ctx || settled.has(job.jobId) || jobs.has(job.jobId)) return;
        known.set(job.jobId, job);
        jobs.set(job.jobId, job);
        watch(job);
        if (job.phase) feedFor(job.jobId).sync = { phase: job.phase };
        const how = mode();
        if (how === "agent") {
            job.tracking = "agent";
            joinWave(job);
            return startAgentJob(job);
        } else if (how === "hook" || how === "job") {
            try {
                const options = { intent: `Remote job ${job.name || job.jobId}${job.machine ? ` on ${job.machine}` : ""}` };
                job.tracking = how;
                if (how === "hook") {
                    if (job.wave) options.deliveryGroup = job.wave;
                    ctx.asyncJobs.register(`remote ${jobLabel(job)}`, runHookJob(job), options);
                } else {
                    joinWave(job);
                    ctx.startAsyncJob(`remote ${jobLabel(job)}`, runHookJob(job), options);
                }
                return;
            } catch { }
        }
        pollJob(job);
    };

    const find = ref => {
        const wanted = String(ref || "").trim();
        if (!wanted) return undefined;
        const lower = wanted.toLowerCase();
        const matches = [...known.values()].filter(job => job.jobId === wanted || job.agentId === wanted || job.name?.toLowerCase() === lower);
        const job = matches.length > 0 ? matches[matches.length - 1] : wanted.startsWith("sub_") ? { jobId: wanted, startedAt: Date.now() } : undefined;
        return job ? { job, feed: feedFor(job.jobId) } : undefined;
    };

    return {
        mechanism: () => MECHANISMS[mode()],
        count: () => jobs.size,
        owns: jobId => jobs.has(jobId),
        lookup: jobId => known.get(jobId),
        find,
        list() {
            if (known.size === 0) return "No remote jobs tracked in this session.";
            const lines = [`Remote jobs in this session (tracking: ${MECHANISMS[mode()]}):`];
            for (const job of known.values()) {
                const live = jobs.has(job.jobId);
                const note = checkoutNote(feeds.get(job.jobId)?.sync);
                lines.push(`- ${jobLabel(job)}${job.machine ? ` on ${job.machine}` : ""}: ${live ? progressLine(job) : job.finalStatus || "settled"}${note ? `, ${note}` : ""}${job.agentId ? ` [agent ${job.agentId}]` : ""}`);
            }
            lines.push("/supervisor transcript <job id or name> shows a job's transcript.");
            return lines.join("\n");
        },
        start(sessionCtx) {
            this.stop();
            ctx = sessionCtx;
            let entries = [];
            try {
                entries = ctx.sessionManager?.getEntries?.() ?? [];
            } catch { }
            const pending = new Map();
            for (const entry of entries) {
                if (entry?.type !== "custom" || entry.customType !== JOB_ENTRY_TYPE || typeof entry.data?.jobId !== "string") continue;
                const data = entry.data;
                if (data.state === "spawned") pending.set(data.jobId, data);
                else if (data.state === "settled") {
                    pending.delete(data.jobId);
                    settled.add(data.jobId);
                    known.set(data.jobId, { ...restoredJob(data), finalStatus: data.status });
                }
            }
            for (const data of pending.values()) {
                follow(restoredJob(data));
            }
        },
        async release() {
            await Promise.all([...jobs.values()].filter(job => job.offload).map(job => callSupervisorTool(resolveEndpoint(), "events",
                { job_id: job.jobId, limit: 1, watcher_session_id: job.offload.session, watcher_gone: true }, { timeoutMs: 2000 })));
        },
        stop() {
            closing.abort();
            closing = new AbortController();
            if (timer !== undefined) ctx?.clearTimer?.(timer);
            timer = undefined;
            if (widgetShown && ctx?.hasUI) ctx.ui?.setWidget?.(WIDGET_KEY, undefined);
            widgetShown = false;
            jobs.clear();
            known.clear();
            feeds.clear();
            settled.clear();
            waves.clear();
            ctx = undefined;
        },
        keptHere,
        async adopt(job, execCtx) {
            ctx ??= execCtx;
            append("spawned", job);
            await follow(job);
            return job;
        },
        markRead(jobId, status, sync) {
            // A finished job's events are not pumped again, so a later read is how its checkout's fate arrives.
            if (isRecord(sync) && known.has(jobId)) feedFor(jobId).sync = sync;
            const job = jobs.get(jobId);
            if (job?.tracking === "fallback" && isTerminalStatus(status) && settle(job, status)) hand(job, undefined);
        },
    };
}

function wrapRow(line, width) {
    const text = String(line).replace(/\t/g, "    ");
    if (text.length <= width) return [text];
    const rows = [];
    for (let i = 0; i < text.length; i += width) rows.push(text.slice(i, i + width));
    return rows;
}

async function transcriptCommand(tracker, ref, ctx) {
    if (!ref) return "Usage: /supervisor transcript <job id or name> (see /supervisor jobs)";
    const target = tracker.find(ref);
    if (!target) return `No job in this session matches ${JSON.stringify(ref)}; /supervisor jobs lists them, or pass an exact sub_ id.`;
    const { job, feed } = target;
    try {
        await feed.pump();
    } catch (error) {
        return `Reading the transcript of ${jobLabel(job)} failed: ${errorMessage(error)}`;
    }
    if (feed.missing) return `The Supervisor no longer knows ${jobLabel(job)}: ${feed.missing}`;
    if (feed.noLog) return `${jobLabel(job)} has no RPC event log, so there is no transcript to show.`;
    const header = () => `${jobLabel(job)}${job.machine ? ` on ${job.machine}` : ""}: ${feed.drained() ? feed.status : phaseText(feed.sync) || (feed.activity === "idle" ? "idle" : "running")}${checkoutNote(feed.sync) ? `, ${checkoutNote(feed.sync)}` : ""}${feed.model ? `, ${feed.model}${feed.thinking ? `:${feed.thinking}` : ""}` : ""}`;
    if (!ctx.hasUI || typeof ctx.ui?.custom !== "function") return [`Transcript of ${header()}`, "", ...feed.view().slice(-TRANSCRIPT_TEXT_LINES)].join("\n");
    await ctx.ui.custom((ui, _theme, _keybindings, done) => {
        let offset = 0;
        let height = 10;
        let closed = false;
        let refreshing = false;
        const timer = ctx.setInterval(async () => {
            if (closed || refreshing || feed.drained()) return;
            refreshing = true;
            try {
                await feed.pump();
            } catch { }
            refreshing = false;
            if (!closed) ui.requestRender();
        }, TRANSCRIPT_POLL_MS);
        const close = () => {
            if (closed) return;
            closed = true;
            ctx.clearTimer(timer);
            done(undefined);
        };
        return {
            render(width) {
                const w = Math.max(20, width);
                height = Math.max(3, ui.size().rows - 4);
                const body = feed.view().flatMap(line => wrapRow(line, w));
                offset = Math.min(offset, Math.max(0, body.length - height));
                const end = body.length - offset;
                const visible = body.slice(Math.max(0, end - height), end);
                while (visible.length < height) visible.push("");
                const position = offset > 0 ? `scrolled up ${offset} rows` : feed.drained() ? "ended" : "following live";
                return [oneLine(header(), w), "-".repeat(Math.min(w, 80)), ...visible, "-".repeat(Math.min(w, 80)), oneLine(`${position}. q/Esc close, Up/Down/PgUp/PgDn scroll, End follow`, w)];
            },
            handleInput(data) {
                if (data === "q" || data === "\x1b" || data === "\x03") return close();
                if (data === "\x1b[A" || data === "k") offset++;
                else if (data === "\x1b[B" || data === "j") offset = Math.max(0, offset - 1);
                else if (data === "\x1b[5~") offset += height;
                else if (data === "\x1b[6~") offset = Math.max(0, offset - height);
                else if (data === "\x1b[F" || data === "\x1b[4~" || data === "G") offset = 0;
                else if (data === "\x1b[H" || data === "\x1b[1~" || data === "g") offset = Number.MAX_SAFE_INTEGER;
                else return;
                ui.requestRender();
            },
            dispose() {
                closed = true;
                ctx.clearTimer(timer);
            },
        };
    }, { overlay: true, fullscreen: true });
    return undefined;
}

const REMOTE_DESCRIPTION = [
    "Discover configured Supervisor hosts, spawn and steer jobs on them, reach registered agent sessions, and read saved conversations. Spawned jobs become tracked children of this session. Prefer `task` for local work; `remote` is for work that must run on another machine or outlive this process. OMP is the default; use a Grok webhook peer only when the user explicitly picks Grok.",
    "",
    "Supervisor addresses jobs (`sub_` ids, launched by `spawn`: inspectable, steerable, cancellable, queueable) and registered agents (`agt_` ids from `list`: other people's enrolled sessions, show and prompt only, never launch/cancel/resume).",
    "",
    "Ops:",
    "- `machines`: configured launch targets; each row's `id` is the exact `spawn.machine` selector. `models`: optional `machine`, `query`, `limit`: that host's roles, fallback chains and model ids.",
    "- `spawn`: `message` is the task. Optional `name` (display only), `machine`, `cwd`, `model`, `thinking`, `fallback`, `maxTime` (default 6h), `sessionId` to resume, `sync` (run on a snapshot of your repo), `agent` (with `sync`: run as that `task` agent). Returns the `sub_` job id. A concrete `model` runs only that model unless `fallback` says otherwise (`chain` = destination chains, or a comma-separated selector list); a job that switches to any other model is stopped with termination_reason model_guard.",
    "- Spawn a wave's jobs back to back with the same `wave` name; their results then arrive as one follow-up.",
    "- `status` / `result` / `events`: `to` is the exact `sub_` id; `events` takes `after` and `limit`. `cancel`: `to` kills a running job; `scheduleId` instead drops a queued follow-up.",
    "- `subagents`: the subagents a job started itself, nested ones included. `to` + `action` list (default; still works after the job ended) | read (`subagentId`; pass `next` back as `after` for the next page) | steer (`subagentId` + `message`) | cancel (`subagentId`; stops that subagent, the job goes on). Look only when you need to.",
    "- `checkouts`: the checkouts synced jobs keep on their hosts: host, job, repo, size, age, and when each is removed or why it stays. `action` remove + `to` removes one now; its work is collected first and it stays unless all of it is in your repository.",
    "- `extend`: `to` + exactly one of `maxTime` (new total limit from job start, e.g. 6h) or `add` (added to the current deadline, e.g. 2h); raises or lowers a running job's time limit.",
    "- `steer` / `message`: `to` + `message` into a RUNNING job; `mode` steer (default) interrupts, aside lands without aborting, follow_up waits for the turn. `schedule`: queue a prompt after a job finishes; canceling the job drops queued follow-ups.",
    "- spawn/schedule `idempotencyKey`: unique per launch or follow-up; repeating the call with the same key and arguments returns the first job or schedule instead of creating another, and different arguments under the same key are refused. `notifyOnCompletion` + `parentAgentId`: one durable completion callback to a configured webhook id or the exact id of a live registered agent. Both are withheld unless the Supervisor confirms support.",
    "- `jobs`: every retained job, newest first; `limit`, `offset` (continue from `next_offset`). Listing never adopts a job.",
    "- `list`: registered agent sessions (`machineFilter`, `query`, `limit`, `includeGrok`). `agent`: `to` agent id, `includeQueue`, `includeHistory`, `requestId` (one earlier prompt and its answer). `prompt`: `to` agent id + `message`, `mode` (default aside), `waitFor` none|delivered|ack|reply, `waitSeconds`.",
    "- To get an agent's answer to a `prompt`, use `waitFor: \"reply\"`, or `expectReply: true` with `waitFor: \"none\"` and fetch it later with `agent` + `requestId`. Either one uses mode follow_up. Without them a registered agent's answer is not returned; a grok-* peer always answers.",
    "- `sessions`: search saved conversations (`query`, `cwd`, `limit`); `session`: `sessionId` reads one (`machine`, `limit`).",
    "",
    "- Use the exact returned host alias and `sub_`/`agt_` ids; never assume `local` or that an agent id is a `spawn.machine`.",
    "- `steer`/`message` reach a RUNNING `sub_` job; `prompt` reaches an `agt_` agent. Mixing them fails.",
    "- A spawn receipt is not completion; results auto-deliver. NEVER poll `status`/`result`: the spawn receipt says whether to end your turn or call `wait`.",
    "- Steering a finished OMP job continues its saved session as a new job. Quota recovery can resume a paused job twice within its deadline and cost limit.",
].join("\n");

const TRACKED_REPLY_WAIT_SECONDS = 120;
const TRACKED_REPLY_MAX_WAIT_SECONDS = 300;

function onHubMachine(endpoint) {
    if (endpoint.mode !== "hub-local") return false;
    return sameOrigin(endpoint.mcpUrl, endpoint.url) || (URL.canParse(endpoint.mcpUrl) && isLoopbackHost(new URL(endpoint.mcpUrl).hostname));
}

const OFFLOAD_WINDOW_MS = 10 * 60 * 1000;
const PLACE_TIMEOUT_MS = 3000;
const PLACE_ASK_TIMEOUT_MS = 10000;
const REVOKE_TIMEOUT_MS = 2000;
// How long spawns of a call without a result still count as about to run here.
const STAYING_MS = 60000;
const OFFLOAD_LAUNCH_MS = 60000;
// omp's own limit for a tool_call handler, past which it blocks the call.
const TOOL_CALL_HANDLER_MS = 30000;
const TOOL_CALL_MARGIN_MS = 3000;

function toolCallBudget(pi) {
    for (const name of ["getProjectSettings", "getGlobalSettings"]) {
        try {
            const value = readLayerSetting(pi.pi.settings[name](), "extensionHandlers.toolCallTimeoutMs");
            if (Number.isFinite(value) && value > 0) return value - TOOL_CALL_MARGIN_MS;
        } catch { }
    }
    return TOOL_CALL_HANDLER_MS - TOOL_CALL_MARGIN_MS;
}

const canonical = value => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
    : isRecord(value) ? `{${Object.keys(value).sort().map(key => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`
    : JSON.stringify(value) ?? "null";

// The spawns of a task call, or null for a call omp would refuse, which it has to say itself.
function taskSpawns(input) {
    const text = value => typeof value === "string" && value.trim() !== "";
    const spawn = item => isRecord(item) && text(item.task) && item.steps === undefined;
    if (input.tasks === undefined) return spawn(input) ? [input] : null;
    if (!Array.isArray(input.tasks) || !input.tasks.length || !text(input.context) || input.agent !== undefined || input.model !== undefined
        || input.task !== undefined || input.steps !== undefined || !input.tasks.every(spawn)) return null;
    const names = input.tasks.map(item => item.name?.trim().toLowerCase()).filter(Boolean);
    return new Set(names).size === names.length ? input.tasks : null;
}

// A spawn may move only with these keys set, so that a parameter the hub does not carry is not lost.
// solutionSpace only helps omp pick an effort, and i is omp's note of what the call is for.
const MOVABLE_KEYS = new Set(["name", "agent", "task", "solutionSpace", "wake", "context", "tasks", "i"]);
const needsThisMachine = input => Object.entries(input).some(([key, value]) => value !== undefined && !MOVABLE_KEYS.has(key)
    && !(key === "isolated" && !value) && !(key === "tools" && !value?.length));

// The hub is asked nothing about a folder whose private entry is not on.
async function repoTurnedOn(cwd) {
    const entries = readJsonObject(process.env.SUPERVISOR_REPOS_FILE || path.join(supervisorHome(), "repos.json"));
    if (!entries || !Object.values(entries).some(entry => entry?.enabled === true)) return false;
    // A folder without a repository has no entry.
    const folder = await entryFolder(cwd).catch(() => undefined);
    const keys = folder ? repoKeys(folder, entries) : [];
    return keys.length === 1 && entries[keys[0]].enabled === true;
}

// omp asks for approval after the tool_call handlers, so nothing may start before a call it would ask about.
async function taskNeedsApproval(pi, ctx, input) {
    const [approval, settingsModule] = await Promise.all([
        import("@oh-my-pi/pi-coding-agent/tools/approval"),
        import("@oh-my-pi/pi-coding-agent/tools/settings"),
    ]);
    const settings = pi.pi.Settings.instance;
    const resolved = approval.resolveApproval({ name: "task", approval: "exec" }, input,
        settingsModule.cfgToolsApprovalMode.get(settings), settingsModule.cfgToolsApproval.get(settings), undefined,
        approval.approvalRestrictions(settings, ctx.cwd || process.cwd()));
    return resolved.policy !== "allow";
}

// Loaded once, so that a heartbeat can count without waiting.
let agentRegistry;
async function loadAgentRegistry() {
    try {
        agentRegistry ??= (await import("@oh-my-pi/pi-coding-agent/registry/agent-registry")).AgentRegistry;
    } catch { }
}
function runningSubagents() {
    try {
        return agentRegistry?.global().list().filter(ref => ref.kind === "sub" && ref.status === "running" && !ref.runsElsewhere).length ?? 0;
    } catch {
        return 0;
    }
}

function launchArgs(ctx, toolCallId, sessionId, { prompt, title, machine, cwd, sync, maxTime }) {
    return {
        prompt, steerable: true, max_time: maxTime ?? REMOTE_JOB_DEFAULT_MAX_TIME, title, machine, cwd, sync,
        parent_session_id: sessionId, root_session_id: sessionId, parent_agent_id: ctx.agent?.id || "Main", parent_tool_call_id: toolCallId,
        caller_model_policy: ompCallerModelPolicy(ctx),
    };
}

// Any failure leaves a spawn in the call.
function createTaskOffload(pi, tracker, pluginTracks) {
    // Calls that are moving, or moved every spawn, by session, folder and input: a repeat starts nothing.
    const moved = new Map();
    // Spawns that calls leave here and omp has not counted as running yet, by call.
    const staying = new Map();
    const lines = new Map();
    // One for each call being looked at: omp gives a handler no signal, but it ends the agent's loop on Esc.
    const inFlight = new Set();
    const finished = job => {
        const status = (tracker.lookup(job.jobId) ?? job).finalStatus;
        return Boolean(status) && completionStatus(status) === "done";
    };
    const ended = job => {
        const status = (tracker.lookup(job.jobId) ?? job).finalStatus;
        return Boolean(status) && completionStatus(status) !== "done";
    };
    const stayingBeside = callId => {
        let count = 0;
        for (const [id, held] of staying) {
            if (Date.now() - held.at > STAYING_MS) staying.delete(id);
            else if (id !== callId) count += held.count;
        }
        return count;
    };

    // One entry per eligible spawn: the host it goes to, or why it stays. An entry with neither has no reason to leave.
    // The hub answers at once when nothing has to leave, and marks the spawns it has to ask the hosts for.
    const place = async (ctx, callId, eligible, sessionId, deadline, signal) => {
        await loadAgentRegistry();
        const args = {
            cwd: path.resolve(ctx.cwd || process.cwd()), running: runningSubagents() + stayingBeside(callId), caller_root_session_id: sessionId,
            spawns: eligible.map(({ definition }) => ({ model: definition.model, ...(definition.thinking ? { thinking: definition.thinking } : {}) })),
        };
        const ask = async (more, limit) => {
            const timeoutMs = Math.min(limit, deadline - Date.now());
            if (signal.aborted || timeoutMs <= 0) return "the time omp gives the launch was used up before the hosts were asked";
            const res = await callSupervisorTool(resolveEndpoint(), "place", { ...args, ...more }, { timeoutMs, signal });
            if (!res.ok) return res.error;
            const spawns = parseRecord(res.text)?.spawns;
            return Array.isArray(spawns) && spawns.length === eligible.length ? spawns : "the hub did not answer for each spawn";
        };
        const first = await ask({}, PLACE_TIMEOUT_MS);
        if (typeof first === "string") return eligible.map(() => ({ reason: first }));
        if (!first.some(spawn => spawn.ask)) return first;
        const second = await ask({ ask_hosts: true }, PLACE_ASK_TIMEOUT_MS);
        // Only the marked spawns had to leave, whatever the second answer says of the others.
        return first.map((spawn, i) => !spawn.ask ? spawn : typeof second === "string" ? { reason: second } : second[i]);
    };

    // Asks the hub to start one spawn. Without a clear yes, or after Esc, the launch is given up by its
    // key, so the hub cancels what it starts, and the reason the spawn stays is returned.
    const run = async (ctx, event, { item, definition }, target, position, sessionId, deadline, signal) => {
        const cwd = path.resolve(ctx.cwd || process.cwd());
        const key = `offload:${createHash("sha256").update(JSON.stringify([sessionId, cwd, event.toolCallId, position])).digest("hex")}`;
        const caller = { caller_session_id: sessionId, caller_root_session_id: sessionId };
        const giveUp = () => callSupervisorTool(resolveEndpoint(), "cancel", { idempotency_key: key, ...caller }, { timeoutMs: REVOKE_TIMEOUT_MS });
        if (signal.aborted) return {};
        const answered = callSupervisorTool(resolveEndpoint(), "run", {
            ...launchArgs(ctx, event.toolCallId, sessionId, {
                prompt: [event.input.context, item.task].filter(Boolean).join("\n\n"), title: supervisorAgentName(item.name, item.task),
                machine: target.machine, cwd, sync: { land: "apply", attached: true, slot: target.slot, agent: definition },
            }),
            idempotency_key: key,
        }, { timeoutMs: SYNC_SPAWN_TIMEOUT_MS }).catch(error => ({ ok: false, error: errorMessage(error) }));
        let timer, stop;
        const res = await Promise.race([answered, new Promise(resolve => {
            timer = setTimeout(resolve, Math.max(0, deadline - Date.now()));
            stop = resolve;
            signal.addEventListener("abort", stop, { once: true });
        })]);
        clearTimeout(timer);
        signal.removeEventListener("abort", stop);
        const receipt = res?.ok ? parseRecord(res.text) : undefined;
        if (signal.aborted || !String(receipt?.job_id || "").startsWith("sub_")) {
            await giveUp();
            return { host: target.machine, reason: res ? res.error || "the hub named no job" : "the launch took longer than omp waits" };
        }
        return { item, target, receipt, giveUp };
    };

    const adopt = async (ctx, event, { item, target, receipt }, sessionId) => {
        const name = supervisorAgentName(item.name, item.task);
        const job = await tracker.adopt({
            jobId: receipt.job_id, name, machine: receipt.machine || target.machine, model: receipt.model_resolved || receipt.model,
            thinking: receipt.thinking, startedAt: Date.now(), offload: { session: sessionId, agent: item.agent || "task", assignment: item.task },
            phase: phaseName(receipt.sync), ...((item.wake ?? event.input.wake) === "all" ? { wave: event.toolCallId } : {}),
        }, ctx);
        return { item, job };
    };

    const move = async (ctx, event, spawns, eligible, sessionId, deadline, signal, entry) => {
        const places = await place(ctx, event.toolCallId, eligible, sessionId, deadline, signal);
        const launches = await Promise.all(places.map((target, i) => target.machine && target.slot
            ? run(ctx, event, eligible[i], target, i, sessionId, deadline, signal).catch(error => ({ host: target.machine, reason: errorMessage(error) }))
            : { reason: target.reason }));
        const accepted = launches.filter(launch => launch.receipt);
        if (signal.aborted) {
            await Promise.all(accepted.map(launch => launch.giveUp()));
            return {};
        }
        const stayed = launches.flatMap(({ host, reason }, i) => reason ? [{ spawn: supervisorAgentName(eligible[i].item.name, eligible[i].item.task), host, reason }] : []);
        if (stayed.length) pi.logger?.warn?.("Supervisor offload failed; spawns stay here", { spawns: stayed });
        const started = await Promise.all(accepted.map(launch => adopt(ctx, event, launch, sessionId)));
        entry.jobs.push(...started.map(({ job }) => job));
        if (!started.length) return {};
        const named = ({ job }) => `${job.agentId || job.jobId} on ${job.machine}`;
        if (started.length === spawns.length) {
            const reason = `Started on other hosts: ${started.map(named).join(", ")}. These agents are running now; do not start them again. Read one with history://<id>, stop it like any subagent; its result arrives on its own, so end your turn or call \`wait\` once nothing else is left. Its edits are applied to your folder as uncommitted changes when it finishes, or committed onto the branch your folder is on now, if it has left that by then.`;
            return { left: 0, reason, answer: { block: true, reason } };
        }
        lines.set(event.toolCallId, started.map(job => `You asked for ${spawns.length} agents in this call. ${named(job)} is one of them: this machine is full, so it runs on that host and was taken out of the call's arguments. It is running; do not start it again.`).join("\n"));
        const gone = new Set(started.map(({ item }) => item));
        const left = spawns.filter(item => !gone.has(item));
        return { left: left.length, answer: { input: { ...event.input, tasks: left } } };
    };

    const offload = async (event, ctx, signal) => {
        const input = event.input;
        if (ctx.agent?.kind === "sub" || process.env.OMP_SUPERVISOR_CHILD || !pluginTracks() || typeof ctx.startAgent !== "function") return;
        const deadline = Date.now() + Math.min(OFFLOAD_LAUNCH_MS, toolCallBudget(pi));
        // Too short a handler limit, which omp would answer by blocking the call.
        if (deadline <= Date.now()) return;
        if (!(await repoTurnedOn(ctx.cwd || process.cwd()))) return;
        const endpoint = resolveEndpoint();
        if (!onHubMachine(endpoint) || !endpoint.mcpToken) return;
        if (ctx.sessionModes?.getState?.()?.plan?.status === "active") return;
        const spawns = taskSpawns(input);
        if (!spawns) return;
        const sessionId = ctx.sessionManager?.getSessionId?.() || "";
        if (!sessionId || await taskNeedsApproval(pi, ctx, input)) return;
        const eligible = [];
        for (const item of spawns) {
            if (needsThisMachine(input) || needsThisMachine(item) || tracker.keptHere.has(spawnKey(item.agent, item.task))) continue;
            const found = await remoteAgentDefinition(pi, ctx, item.agent || "task", {});
            if (!found.error && !found.blocking && !found.structured) eligible.push({ item, ...found });
        }
        const stays = count => count ? staying.set(event.toolCallId, { count, at: Date.now() }) : staying.delete(event.toolCallId);
        if (!eligible.length) {
            stays(spawns.length);
            return;
        }
        try {
            await ctx.sessionManager.ensureOnDisk?.();
        } catch { }
        const key = hashed(canonical([sessionId, path.resolve(ctx.cwd || process.cwd()), input]));
        for (const [other, kept] of moved) if (Date.now() - kept.at >= OFFLOAD_WINDOW_MS) moved.delete(other);
        for (;;) {
            const earlier = moved.get(key);
            if (!earlier) break;
            if (Date.now() - earlier.at < OFFLOAD_WINDOW_MS && !earlier.jobs.some(ended)) {
                const reason = await earlier.reason;
                if (reason && !earlier.jobs.some(ended)) {
                    const done = earlier.jobs.filter(finished);
                    if (!done.length) return { block: true, reason };
                    const names = jobs => jobs.map(job => job.agentId || job.jobId).join(", ");
                    const again = `To run it again, change the call or wait ${OFFLOAD_WINDOW_MS / 60000} minutes.`;
                    if (done.length === earlier.jobs.length) return { block: true, reason: `This same call already ran on other hosts and its agents finished (${names(done)}), so nothing was started now. Read them with history://<id>. ${again}` };
                    return { block: true, reason: `This same call already moved to other hosts, so nothing was started now. Finished: ${names(done)}; read them with history://<id>. Still running: ${names(earlier.jobs.filter(job => !finished(job)))}; their results arrive on their own. ${again}` };
                }
            }
            if (moved.get(key) === earlier) moved.delete(key);
        }
        const { promise, resolve } = Promise.withResolvers();
        const entry = { at: Date.now(), jobs: [], reason: promise };
        moved.set(key, entry);
        let done = {};
        stays(spawns.length);
        try {
            done = await move(ctx, event, spawns, eligible, sessionId, deadline, signal, entry);
        } finally {
            resolve(done.reason ?? "");
            if (!done.reason && moved.get(key) === entry) moved.delete(key);
        }
        stays(done.left ?? spawns.length);
        return done.answer;
    };

    return {
        // A failing handler would block the call, so every failure leaves it as it is.
        async call(event, ctx) {
            const controller = new AbortController();
            inFlight.add(controller);
            try {
                return await offload(event, ctx, controller.signal);
            } catch (error) {
                pi.logger?.warn?.("Supervisor offload failed; the task call runs as it is", { error: errorMessage(error) });
                return undefined;
            } finally {
                inFlight.delete(controller);
            }
        },
        interrupted() {
            for (const controller of inFlight) controller.abort();
            staying.clear();
        },
        result(event) {
            staying.delete(event.toolCallId);
            const text = lines.get(event.toolCallId);
            if (!text) return undefined;
            lines.delete(event.toolCallId);
            // Before omp's own text, which only knows of the spawns that stayed.
            return { content: [{ type: "text", text }, ...(event.content || [])] };
        },
    };
}

function createRemoteTool(pi, tracker, identity, hostQuestions, askedTasks) {
    const { Type } = pi.typebox;
    const ops = ["spawn", "status", "result", "cancel", "steer", "message", "schedule", "extend", "events", "jobs", "machines", "models", "list", "agent", "prompt", "sessions", "session", "link", "subagents", "checkouts"];
    const str = description => Type.Optional(Type.String({ description }));
    const num = description => Type.Optional(Type.Number({ description }));
    const bool = description => Type.Optional(Type.Boolean({ description }));
    const parameters = Type.Object({
        op: Type.Union(ops.map(op => Type.Literal(op)), { description: "Supervisor operation" }),
        message: str("spawn/steer/message/prompt/schedule/subagents steer: the task, input text, or queued prompt"),
        name: str("spawn: display name. An identifier is kept; a phrase is turned into one. Not a job address."),
        to: str("status/result/cancel/steer/message/schedule/events/subagents/checkouts remove: exact sub_ job id; agent/prompt: registered agent id from list"),
        action: Type.Optional(Type.Union([Type.Literal("list"), Type.Literal("read"), Type.Literal("steer"), Type.Literal("cancel"), Type.Literal("remove")], { description: "subagents: list (default), read, steer or cancel; checkouts: list (default) or remove" })),
        subagentId: str("subagents: id from action list; required for read, steer and cancel"),
        scheduleId: str("cancel: drop a queued follow-up instead of killing a running job"),
        mode: Type.Optional(Type.Union([Type.Literal("steer"), Type.Literal("aside"), Type.Literal("follow_up")], { description: "steer/message/prompt: steer interrupts now, aside lands without aborting, follow_up waits for the current turn" })),
        waitFor: Type.Optional(Type.Union([Type.Literal("none"), Type.Literal("delivered"), Type.Literal("ack"), Type.Literal("reply")], { description: "prompt: none returns at once, delivered waits for pickup (default), ack waits until the agent acknowledged the message (no answer), reply waits for the agent's answer" })),
        expectReply: bool("prompt: ask for the agent's answer; with waitFor none, fetch it later with op agent and requestId"),
        requestId: str("agent: request_id returned by an earlier prompt; shows that request and its answer"),
        waitSeconds: num("prompt: seconds to wait for waitFor (default 10; 120 when asking for a reply, at most 300)"),
        includeQueue: bool("agent: include the full queued prompt list"),
        includeHistory: bool("agent: include acknowledged deliveries"),
        machineFilter: str("list: restrict registered agent sessions to one machine alias"),
        includeGrok: bool("list: explicitly include configured Grok webhook peers"),
        after: num("events: resume the durable log after this sequence number; subagents read: next from the previous page"),
        offset: num("jobs: page offset; continue with the returned next_offset"),
        limit: num("events/jobs/list/models/sessions: max rows; session: max messages"),
        query: str("models: substring of provider, id or selector; list/sessions: substring match"),
        machine: str("spawn/models/session/machines: exact id from machines; omitted means the default launch target. spawn with sync: \"auto\" lets the hub pick an SSH host by load and needs"),
        cwd: str("spawn/schedule: working directory on the destination (spawn with sync: a directory of your repo on the hub's machine, default this session's); sessions: working-directory substring"),
        sync: Type.Optional(Type.Union([Type.Boolean(), Type.Object({ from: Type.Optional(Type.Union([Type.Literal("working"), Type.Literal("commit")])), land: Type.Optional(Type.Union([Type.Literal("auto"), Type.Literal("branch"), Type.Literal("apply")])), allow_large: bool("only for after the user agreed to send large files"), allow_missing: bool("only for after the user agreed to start on a host that lacks a need"), needs: Type.Optional(Type.Array(Type.String(), { description: "tags, linux/darwin/win32, or programs the host must have, on top of the repo's needs" })) })], { description: "spawn on an SSH omp host: true sends a snapshot of the repo at cwd with uncommitted and untracked files, without ignored ones, and {from: \"commit\"} sends only HEAD. The work comes back to that repo as the branch supervisor/<job id>. When the job ends done it is also put on the branch it started from as one commit, after a clean merge and the repo's check command; otherwise, or with {land: \"branch\"}, it only waits on supervisor/<job id>. Uncommitted work is never overwritten." })),
        agent: str("spawn with sync: run the job as this `task` agent, sending the hub its name, system prompt, tools, model, thinking level, spawns and your omp version."),
        model: str("spawn/schedule: model override, interpreted on the destination"),
        thinking: str("spawn/schedule: reasoning effort"),
        fallback: str("spawn/schedule: none (only the requested model; default for a concrete model), chain (destination fallback chains; default for roles), or comma-separated provider/model selectors allowed after the requested model"),
        maxTime: str("spawn/schedule: deadline such as 30m or 2h, default 6h; extend: new total limit from job start"),
        add: str("extend: time added to the current deadline, such as 2h"),
        sessionId: str("spawn: destination session to resume (on an agent backend machine: the vendor session to message); session: saved conversation to read"),
        options: Type.Optional(Type.Record(Type.String(), Type.Unknown(), { description: "spawn on an agent backend machine (machines shows its kind): devin options such as repos, playbook_id, knowledge_ids, secret_ids, secret_env, max_acu_limit, platform; factory options environment, computer, session, keep, approval_policy (read-only, escalate, deny, approve), autonomy, reasoning_effort; acp, grok-agent and codex-app-server (self-hosted agent servers, configured in machines.json) take only cwd here, and model plus thinking (effort) through the usual params; cloud kinds such as cursor, grok-cloud, jules, copilot, openhands, ona, warp, amp, codegen and kimi-agents take repo or repos, branch or ref and the vendor keys that machines lists for them; gemini-agents takes agent, environment, repo or repos, sources, network and max_total_tokens; antigravity takes project, new_project, mode and permission_preset. Unknown keys are refused; the Supervisor's access policy may narrow the allowed keys" })),
        tools: Type.Optional(Type.Array(Type.String(), { description: "spawn: omp tool names the job may use (omp --tools); the access policy may cap it further" })),
        maxCost: str("spawn: USD budget for the job (omp --max-cost); omp hosts only"),
        inventory: str("machines with machine set to an agent backend: list one inventory (devin: sessions, playbooks, knowledge, secrets, snapshots, platform; factory: sessions, computers, environments; acp, grok-agent, codex-app-server: sessions, models, live); without it, the backend's modes and inventory kinds"),
        wave: str("spawn: wave name; jobs spawned back to back with the same wave deliver their results together as one follow-up once the last settles"),
        parents: Type.Optional(Type.Array(Type.String(), { description: "spawn/link: root session ids to link into this job so they also receive its result and may steer/cancel; link adds them to an existing job (owner ack identity proves the caller)" })),
        secondaryParents: Type.Optional(Type.Array(Type.String(), { description: "spawn: alias of parents; secondary_parents arg on the Supervisor run" })),
        idempotencyKey: str("spawn/schedule: key unique to this launch or follow-up; repeating the call with the same key and arguments returns the first job or schedule instead of creating another"),
        notifyOnCompletion: bool("spawn/schedule: opt in to one durable completion callback to parentAgentId (default false; not inherited by follow-ups)"),
        parentAgentId: str("spawn/schedule with notifyOnCompletion: completion target, a configured webhook id or the exact id of a live registered agent"),
    });

    const fail = (text, details) => ({ content: [{ type: "text", text }], details, isError: true });

    const durableLaunchArgs = async (name, params, signal) => {
        const key = params.idempotencyKey;
        if (key !== undefined && (typeof key !== "string" || !key.trim())) return { error: "A supplied idempotency key cannot be empty." };
        const notify = params.notifyOnCompletion === true;
        const target = typeof params.parentAgentId === "string" ? params.parentAgentId.trim() : "";
        if (notify && !target) return { error: "notifyOnCompletion requires parentAgentId: a configured webhook id or the exact id of a live registered agent." };
        if (!notify && target) return { error: "parentAgentId names a completion target; set notifyOnCompletion to request the callback." };
        const sync = name === "run" && Boolean(params.sync);
        if (key === undefined && !notify && !sync) return { pairs: [] };
        const probe = await callSupervisorTool(resolveEndpoint(), "capabilities", {}, { signal, timeoutMs: 5000 });
        const info = probe.ok ? parseRecord(probe.text) : undefined;
        const operation = info?.operations?.[name];
        if (sync && operation?.sync !== true)
            return { error: `Launch withheld: sync needs a Supervisor hub newer than 0.13.0, and this one did not confirm it${probe.ok ? "" : ` (capabilities: ${probe.error})`}. Update the hub, or spawn without sync. Nothing was sent.` };
        if (info?.protocolVersion !== 1 || operation?.allowed !== true || operation.ready !== true)
            return { error: `Launch withheld: this Supervisor did not confirm that ${name} is available to this caller.` };
        if (key !== undefined && operation.idempotency_key !== true)
            return { error: `Launch withheld: this Supervisor did not confirm idempotency keys for ${name}.` };
        if (notify && info.completion?.notify_on_completion !== true)
            return { error: `Launch withheld: this Supervisor did not confirm completion callbacks for ${name}. Nothing was sent.` };
        const pairs = [["idempotency_key", key]];
        if (notify && name === "run" && info.completion.completion_target !== true)
            return { error: "Launch withheld: this Supervisor cannot notify a separate target without replacing the spawn's parent." };
        if (notify) pairs.push(["notify_on_completion", true], [info.completion.completion_target === true ? "completion_target" : "parent_agent_id", target]);
        return { pairs };
    };

    const call = async (name, args, params, signal, jobId) => {
        const details = { op: params.op, ...(jobId ? { jobId } : {}) };
        const waitMs = typeof args.wait_seconds === "number" ? args.wait_seconds * 1000 : 0;
        const res = name === "checkouts" ? await callCheckouts(args, signal)
            : await callSupervisorTool(resolveEndpoint(), name, args, { signal, timeoutMs: name === "models" ? 120000 : name === "subagents" ? 150000 : 30000 + waitMs });
        if (!res.ok) return fail(`Supervisor ${name} failed: ${res.error}.`, details);
        if (!res.text) return fail("Supervisor returned no result.", details);
        const payload = parseRecord(res.text);
        if (jobId && payload) tracker.markRead(jobId, payload.status, payload.sync);
        if (params.op === "result" && payload && typeof payload.report === "string") {
            const { report, ...rest } = payload;
            const work = isTerminalStatus(payload.status) ? syncLine(payload.sync, payload.job_id ?? jobId) : "";
            return { content: [{ type: "text", text: `${JSON.stringify(rest)}\n\nreport:\n${report}${work ? `\n\n${work}` : ""}` }], details: { ...details, status: payload.status, payload: rest } };
        }
        return { content: [{ type: "text", text: res.text }], details: { ...details, ...(payload ? { status: payload.status, payload } : {}) } };
    };

    const callerSource = ctx => {
        const from = identity().agentId || ctx.agent?.id || "omp";
        return { from, source: { kind: "agent", from, route: "omp" } };
    };

    const needQuestions = createNeedQuestions();
    // The installations this session started, by host and programs: spawns that meet one gap share one.
    const installs = new Map();
    const installKey = (sessionId, lacks) => JSON.stringify([sessionId, lacks.machine, lacks.programs]);
    const installRuns = (sessionId, lacks) => {
        const run = installs.get(installKey(sessionId, lacks));
        // An installation brings no tag and no operating system.
        return !lacks.other?.length && Boolean(run) && !run.over && (!run.jobId || tracker.owns(run.jobId));
    };
    // Without the signal of the call that began it: others wait for it too.
    const startInstall = async ({ machine, programs }, { ctx, toolCallId, parentSessionId, params }) => {
        const name = "InstallTools", task = installTask(machine, programs);
        const res = await callSupervisorTool(resolveEndpoint(), "run", Object.fromEntries([
            ...Object.entries(launchArgs(ctx, toolCallId, parentSessionId, { prompt: task, title: name, machine, maxTime: INSTALL_MAX_TIME })),
            ["model", params.model], ["thinking", params.thinking], ["fallback", params.fallback], ["max_cost", INSTALL_MAX_COST],
        ].filter(([, value]) => value !== undefined)), { timeoutMs: 60000 });
        const receipt = res.ok ? parseRecord(res.text) : undefined;
        if (!String(receipt?.job_id || "").startsWith("sub_")) {
            return { error: res.ok ? res.text : res.error, refused: res.refused === true };
        }
        return tracker.adopt({ jobId: receipt.job_id, name, machine: receipt.machine || machine, model: receipt.model_resolved || receipt.model || params.model, thinking: receipt.thinking || params.thinking, startedAt: Date.now(), task }, ctx);
    };
    const installPrograms = async (lacks, launch) => {
        const key = installKey(launch.parentSessionId, lacks);
        const list = lacks.programs.join(", ");
        if (!installRuns(launch.parentSessionId, lacks)) {
            const run = {};
            run.started = startInstall(lacks, launch).catch(error => ({ error: String(error?.message ?? error) })).then(job => {
                run.jobId = job.jobId;
                run.over = Boolean(job.error);
                return job;
            });
            installs.set(key, run);
        }
        const mayStart = "It may still start: find it with op jobs before you try again.";
        const { promise, resolve } = Promise.withResolvers();
        const aborted = () => resolve({ error: "the call was aborted" });
        launch.signal?.addEventListener("abort", aborted, { once: true });
        const job = await Promise.race([installs.get(key).started, promise]);
        launch.signal?.removeEventListener("abort", aborted);
        const details = { op: "spawn", installing: lacks.programs, ...(job.error ? {} : { jobId: job.jobId }) };
        if (job.error) {
            return { isError: true, content: [{ type: "text", text: `The user agreed to install ${list} on ${lacks.machine}, but that job gave no receipt: ${job.error}. ${job.refused ? "Nothing was started." : mayStart}` }], details };
        }
        return { content: [{ type: "text", text: `${lacks.machine} has no ${list}, which this repository needs. The user agreed to install it, which ${job.name} does now (${job.jobId}, at most ${INSTALL_MAX_TIME} and ${INSTALL_MAX_COST} USD). Its result arrives on its own. Nothing else was started: spawn the job again once the installation has ended. If a program is still missing then, the user is asked again.` }], details };
    };
    return {
        name: "remote",
        label: "Remote",
        description: REMOTE_DESCRIPTION,
        parameters,
        approval: "read",
        loadMode: "essential",
        async execute(toolCallId, params, signal, onUpdate, ctx) {
            const written = askedTasks.get(toolCallId);
            askedTasks.delete(toolCallId);
            const op = params.op;
            if (op !== "subagents" && params.subagentId?.trim()) return fail(`subagentId only works with op subagents; ${op} would act on the whole job. Use op subagents with action read, steer or cancel. Nothing was sent.`, { op });
            const pick = (pairs) => {
                const args = {};
                for (const [key, value] of pairs) if (value !== undefined && value !== "") args[key] = value;
                return args;
            };
            const sync = params.sync === true ? {} : params.sync || undefined;
            if (sync !== undefined) {
                if (op !== "spawn") return fail(`sync only works with op spawn: the snapshot of your files is taken when a job starts, and ${op} starts none from them. Leave sync out. Nothing was sent.`, { op });
                if (!isRecord(sync)) return fail("sync takes true or {from: \"working\" | \"commit\", land: \"auto\" | \"branch\" | \"apply\"}. Nothing was sent.", { op });
            }
            const agentName = params.agent?.trim();
            if (agentName && (op !== "spawn" || sync === undefined)) return fail("agent only works with op spawn together with sync. Add sync, or leave agent out. Nothing was sent.", { op });
            if (op === "machines") return call("machines", pick([["machine", params.machine], ["inventory", params.inventory], ["query", params.query], ["limit", params.limit]]), params, signal);
            if (op === "models") return call("models", pick([["machine", params.machine], ["query", params.query], ["limit", params.limit]]), params, signal);
            if (op === "jobs") return call("jobs", pick([["limit", params.limit], ["offset", params.offset]]), params, signal);
            if (op === "sessions") return call("sessions", pick([["query", params.query], ["cwd", params.cwd], ["limit", params.limit]]), params, signal);
            if (op === "checkouts") {
                const action = params.action ?? "list";
                const id = params.to?.trim();
                if (action !== "list" && action !== "remove") return fail(`checkouts takes action list or remove, not ${action}. Nothing was removed.`, { op });
                if (action === "list") {
                    if (id) return fail("checkouts lists every checkout and takes to only with action remove. Nothing was removed.", { op });
                    return call("checkouts", {}, params, signal);
                }
                if (!id?.startsWith("sub_")) return fail("checkouts remove requires the exact sub_ job id in to. Nothing was removed.", { op });
                const sid = ctx?.sessionManager?.getSessionId?.();
                return call("checkouts", pick([["remove", id], ["caller_session_id", sid], ["caller_root_session_id", sid]]), params, signal);
            }
            if (op === "session") {
                const sessionId = params.sessionId?.trim();
                if (!sessionId) return fail("session requires the saved conversation id in sessionId.", { op });
                return call("session", pick([["session_id", sessionId], ["max_chars", RESULT_MAX_CHARS], ["machine", params.machine], ["max_messages", params.limit]]), params, signal);
            }
            if (op === "spawn") {
                const task = params.message?.trim();
                if (!task) return fail("spawn requires the task in message.", { op });
                const parentSessionId = ctx?.sessionManager?.getSessionId?.() || "";
                if (!parentSessionId) return fail("Supervisor spawn requires a live parent session; no job was launched.", { op });
                try {
                    await ctx.sessionManager.ensureOnDisk?.();
                } catch { }
                const name = supervisorAgentName(written ? written.name : params.name, written?.task ?? task);
                let cwd = params.cwd;
                let agent;
                if (sync) {
                    const endpoint = resolveEndpoint();
                    if (!onHubMachine(endpoint)) return fail(`sync needs a session on the hub's own machine, because the hub reads your files. This session calls the hub at ${endpoint.mcpUrl} as a client. Start the job from a session on the hub machine that uses the local hub, or spawn without sync. Nothing was sent.`, { op });
                    cwd = path.resolve(ctx.cwd || process.cwd(), (params.cwd || "").replace(/^~(?=$|[\\/])/, () => os.homedir()));
                }
                if (agentName) {
                    agent = await remoteAgentDefinition(pi, ctx, agentName, params);
                    if (agent.error) return fail(agent.error, { op });
                }
                const durable = await durableLaunchArgs("run", params, signal);
                if (durable.error) return fail(durable.error, { op });
                const launch = launchArgs(ctx, toolCallId, parentSessionId, {
                    prompt: task, title: name, machine: params.machine, cwd, sync: agent ? { ...sync, agent: agent.definition } : sync, maxTime: params.maxTime,
                });
                const args = pick([
                    ...Object.entries(launch), ["model", params.model], ["thinking", params.thinking], ["fallback", params.fallback], ["session_id", params.sessionId],
                    ["tools", params.tools], ["max_cost", params.maxCost],
                    ["secondary_parents", params.parents ?? params.secondaryParents], ["options", params.options], ...durable.pairs,
                    ["host_down", sync ? hostQuestions.mode(ctx) : undefined],
                ]);
                // With sync the hub scans the files and may start a model gateway before it answers.
                if (sync) onUpdate?.({ content: [{ type: "text", text: `Starting ${name}${args.machine ? ` on ${args.machine === "auto" ? "a host the hub picks" : args.machine}` : ""}: the hub is taking and checking a snapshot of your repo, which can take several minutes.` }], details: { op } });
                const launchJob = () => callSupervisorTool(resolveEndpoint(), "run", args, { signal, timeoutMs: sync ? SYNC_SPAWN_TIMEOUT_MS : 60000 });
                let res = await launchJob();
                const lacks = res.ok ? undefined : res.details?.lacks;
                if (lacks) {
                    const answer = installRuns(parentSessionId, lacks) ? "install" : await needQuestions.ask(ctx, parentSessionId, lacks, signal);
                    if (signal?.aborted) return fail("Nothing was started: the call was aborted.", { op });
                    if (answer === "install") return installPrograms(lacks, { ctx, toolCallId, parentSessionId, params, signal });
                    if (answer === "anyway") {
                        args.sync = { ...args.sync, allow_missing: true };
                        res = await launchJob();
                    } else if (attended(ctx)) {
                        return fail(`${lacks.machine} has no ${needQuestions.gap(lacks)}, which this repository needs. ${answer === "no" ? "The user was asked and wants it neither installed nor left out" : "The user was asked and did not answer"}, so nothing was started.`, { op });
                    }
                }
                if (!res.ok) {
                    const unanswered = sync && (res.error === "aborted" || res.error.endsWith("timed out")) ? "The hub goes on without this call, so the job may still start: find it with op jobs before spawning again. " : "";
                    return fail(`Supervisor run failed: ${res.error}. ${unanswered}${params.idempotencyKey !== undefined ? "A retry with the same idempotencyKey and arguments returns the job if this call launched one." : "Inspect the roster (op jobs) before retrying a spawn."}`, { op });
                }
                const receipt = parseRecord(res.text) ?? {};
                const jobId = typeof receipt.job_id === "string" ? receipt.job_id : "";
                if (!jobId.startsWith("sub_")) return fail(`Supervisor returned no job id: ${res.text}. Inspect the roster before retrying.`, { op });
                const machine = typeof receipt.machine === "string" && receipt.machine ? receipt.machine : params.machine;
                const model = receipt.model_resolved || receipt.model || params.model;
                const thinking = receipt.thinking || params.thinking;
                const wave = typeof params.wave === "string" ? params.wave.trim() : "";
                const replay = receipt.idempotent_replay === true;
                const followed = replay ? tracker.lookup(jobId) : undefined;
                if (replay && !followed && (receipt.parent_session_id !== parentSessionId ||
                    receipt.root_session_id !== parentSessionId || receipt.parent_agent_id !== args.parent_agent_id)) {
                    return { content: [{ type: "text", text: `Replayed ${jobId} without taking ownership. Read it with status or result.` }],
                        details: { op, jobId, status: receipt.status, idempotentReplay: true, payload: receipt } };
                }
                const job = followed ?? await tracker.adopt({ jobId, name, machine, model, thinking, startedAt: Date.now(), ...(written ? { task: written.task } : {}), ...(wave ? { wave } : {}), ...(sync ? { phase: phaseName(receipt.sync) } : {}) }, ctx);
                const next = followed && !tracker.owns(jobId)
                    ? "This session already received its result; read it with op result instead of waiting."
                    : job.tracking === "agent"
                    ? `It runs as subagent ${job.agentId}: its result arrives on its own, so end your turn or call \`wait\` once nothing else is left.`
                    : job.tracking === "hook" || job.tracking === "job"
                        ? (ctx.hasUI ? "Its result arrives as a message on its own: end your turn once nothing else is left." : "Its result arrives as a message; once nothing else is left, call `wait` instead of polling.")
                        : "Its result arrives as a follow-up message when the job ends: end your turn once nothing else is left; do not poll status/result.";
                const verb = replay ? `Reused the earlier spawn for idempotency key ${params.idempotencyKey}:` : "Spawned";
                const phase = phaseText(receipt.sync);
                const summary = `${verb} ${job.name || name} as ${jobId}${machine ? ` on ${machine}` : ""} (status ${receipt.status || "running"}${phase ? `, ${phase}` : ""}${model ? `, model ${model}` : ""}).`;
                const warned = [...(agent?.warnings ?? []), ...(receipt.sync?.warnings ?? [])];
                const warnings = warned.length ? `\nWarnings: ${warned.join("; ")}` : "";
                return { content: [{ type: "text", text: `${summary}${placementText(receipt.placement)}${hostQuestions.report(ctx, parentSessionId, receipt.host_down, receipt.sync?.phase === "waiting for host", jobId)}${warnings}\n${next}` }], details: { op, jobId, name: job.name || name, machine, status: receipt.status, model, agentId: job.agentId, ...(replay ? { idempotentReplay: true } : {}), payload: receipt } };
            }
            if (op === "list") {
                return call("agents", pick([["machine", params.machineFilter], ["limit", params.limit], ["query", params.query], ["include_grok", params.includeGrok === true ? true : undefined]]), params, signal);
            }
            if (op === "agent" || op === "prompt") {
                const agentId = params.to?.trim();
                if (!agentId) return fail(`${op} requires the agent id from list in to.`, { op });
                if (op === "agent") return call("agent", pick([["agent_id", agentId], ["include_queue", params.includeQueue === true ? true : undefined], ["include_history", params.includeHistory === true ? true : undefined], ["request_id", params.requestId?.trim() || undefined]]), params, signal);
                if (agentId.startsWith("sub_")) return fail("prompt addresses registered agents; use steer or message for a sub_ job.", { op });
                const text = params.message?.trim();
                if (!text) return fail("prompt requires the prompt text in message.", { op });
                const { from, source } = callerSource(ctx);
                const self = identity();
                if (agentId === self.agentId) return fail(`Refused: ${agentId} is this session's own Supervisor registration; a session cannot prompt itself.`, { op });
                const tracked = params.waitFor === "reply" || params.expectReply === true;
                if (tracked && params.mode && params.mode !== "follow_up") return fail(`A tracked reply needs mode follow_up, not ${params.mode}. Omit mode or set follow_up; nothing was sent.`, { op });
                const waitSeconds = !tracked ? params.waitSeconds : params.waitFor === "none" ? 0 : Math.min(params.waitSeconds ?? TRACKED_REPLY_WAIT_SECONDS, TRACKED_REPLY_MAX_WAIT_SECONDS);
                const sent = await call("prompt", pick([
                    ["agent_id", agentId], ["text", text], ["mode", params.mode ?? (tracked ? "follow_up" : "aside")], ["from", from], ["source", source],
                    ["sender_session_id", ctx?.sessionManager?.getSessionId?.()], ["wait_for", params.waitFor], ["expect_reply", tracked ? true : undefined], ["wait_seconds", waitSeconds],
                ]), params, signal);
                const receipt = sent.details.payload;
                if (tracked && receipt?.reply_status === "pending")
                    sent.content.push({ type: "text", text: `The reply is pending (request id ${receipt.request_id}). Fetch it later with op agent, to ${agentId}, requestId ${receipt.request_id}; do not send the prompt again.` });
                return sent;
            }
            const jobId = params.to?.trim();
            if (!jobId?.startsWith("sub_")) {
                if (op === "cancel" && params.scheduleId) return call("cancel", { schedule_id: params.scheduleId }, params, signal);
                return fail("Remote job operations require an exact sub_ job id in to.", { op });
            }
            const callerSid = ctx?.sessionManager?.getSessionId?.();
            const callerProof = [["caller_session_id", callerSid], ["caller_root_session_id", callerSid]];
            if (op === "link") {
                const parents = params.parents ?? params.secondaryParents;
                if (!Array.isArray(parents) || parents.length === 0) return fail("link requires at least one root session id in parents.", { op, jobId });
                return call("link", pick([["job_id", jobId], ["secondary_parents", parents], ["parents", parents], ...callerProof]), params, signal, jobId);
            }
            if (op === "status") return call("status", pick([["job_id", jobId], ...callerProof]), params, signal, jobId);
            if (op === "cancel") return call("cancel", pick([["job_id", jobId], ...callerProof]), params, signal, jobId);
            if (op === "result") return call("result", pick([["job_id", jobId], ["max_chars", RESULT_MAX_CHARS], ...callerProof]), params, signal, jobId);
            if (op === "steer" || op === "message") {
                const text = params.message?.trim();
                if (!text) return fail(`${op} requires the text to deliver in message.`, { op, jobId });
                const { source } = callerSource(ctx);
                const sent = await call(op, pick([["job_id", jobId], ["text", text], ["source", source], ["mode", params.mode], ["sender_session_id", callerSid], ...callerProof]), params, signal, jobId);
                const receipt = sent.details.payload;
                // A plain job's continuation is only answered; a synced one's work is wanted back here.
                if (!receipt?.continued || !receipt.sync || !String(receipt.job_id || "").startsWith("sub_")) return sent;
                // Followed like any job of this session: the hub applies a moved job's work only while it is read.
                const old = tracker.lookup(jobId);
                const job = await tracker.adopt(continuedJob(old, receipt.job_id, callerSid), ctx);
                sent.content.push({ type: "text", text: `The job had ended, so this runs as the new job ${job.jobId}.${job.tracking === "agent" ? ` It runs as subagent ${job.agentId}.` : ""} Its result arrives on its own.` });
                return sent;
            }
            if (op === "subagents") {
                const action = params.action ?? "list";
                const subagentId = params.subagentId?.trim();
                const text = params.message?.trim();
                if (action !== "list" && !subagentId) return fail(`subagents ${action} requires subagentId; action list shows the ids.`, { op, jobId });
                if (action === "steer" && !text) return fail("subagents steer requires the text to deliver in message.", { op, jobId });
                return call("subagents", pick([
                    ["job_id", jobId], ["action", action], ["subagent_id", action === "list" ? undefined : subagentId], ["after", action === "read" ? params.after : undefined],
                    ...(action === "steer" ? [["text", text], ["source", callerSource(ctx).source]] : []), ...callerProof,
                ]), params, signal, jobId);
            }
            if (op === "extend") {
                const maxTime = params.maxTime?.trim();
                const add = params.add?.trim();
                if (!maxTime === !add) return fail("extend requires exactly one of maxTime (new total limit) or add (added to the current deadline).", { op, jobId });
                return call("extend", pick([["job_id", jobId], ["max_time", maxTime], ["add", add], ...callerProof]), params, signal, jobId);
            }
            if (op === "schedule") {
                const queued = params.message?.trim();
                if (!queued) return fail("schedule requires the queued prompt in message.", { op, jobId });
                const durable = await durableLaunchArgs("schedule", params, signal);
                if (durable.error) return fail(durable.error, { op, jobId });
                return call("schedule", pick([["job_id", jobId], ["prompt", queued], ["steerable", true], ["max_time", params.maxTime ?? REMOTE_JOB_DEFAULT_MAX_TIME], ["model", params.model], ["thinking", params.thinking], ["fallback", params.fallback], ["cwd", params.cwd], ["caller_model_policy", ompCallerModelPolicy(ctx)], ...callerProof, ...durable.pairs]), params, signal, jobId);
            }
            if (op === "events") return call("events", pick([["job_id", jobId], ["after", params.after], ["limit", params.limit], ...callerProof]), params, signal, jobId);
            return call(op, pick([["job_id", jobId], ...callerProof]), params, signal, jobId);
        },
    };
}

const CRON_ACTIONS = ["create", "list", "get", "update", "pause", "resume", "run", "delete", "history"];
const CRON_DESCRIPTION = [
    "Durable scheduled agent jobs on the Supervisor: each run is a fresh omp job with its own session, the schedule survives restarts of omp and the Supervisor, and the final message is delivered to targets.",
    "- `create`: `prompt` + `schedule` (`every 2m`, `cron 0 9 * * 1-5`, `@daily`, `at 2026-12-08T09:00:00Z`, `at 14:05`, `in 2h`; `tz` for wall-clock times). Optional `name`, `machine`, `cwd`, `model`, `thinking`, `fallback`, `maxTime` (default 30m), `tools` (allowlist), `maxCost` (USD per run), `missed` (`catch_up` runs a missed occurrence once after downtime, `skip` drops it), `retries` (0..5, backoff), `deliver`.",
    "- `deliver` targets: `file` or `file:/abs/path` (Markdown appended), `agent:self` (this session), `agent:<agent id, session name or sub_ job>`, `webhook:<url>` (JSON POST), `email:<a@b,c@d>` (needs SUPERVISOR_EMAIL_MCP_URL on the Supervisor), or objects such as `{type:\"mcp\",url,tool,arguments}`. Every run is also kept in history with its job id and report.",
    "- `list`; `get`/`history` (`cronId`, `limit`); `update` (changed fields only); `pause`/`resume`/`run` (now)/`delete` take `cronId` (id or name).",
    "- Tell the scheduled prompt what to report; a run that has nothing to say should answer exactly [SILENT] and is not delivered.",
].join("\n");

function resolveCronTargets(deliver, sessionId) {
    if (deliver === undefined) return undefined;
    const list = Array.isArray(deliver) ? deliver : String(deliver).split(/\s+/).filter(Boolean);
    return list.map(target => {
        if (target === "agent:self" || target === "self") {
            if (!sessionId) throw new Error("agent:self needs a saved session; name an agent id instead");
            return `agent:${sessionId}`;
        }
        if (target && typeof target === "object" && target.type === "agent" && (target.to === "self" || !target.to)) {
            if (!sessionId) throw new Error("agent:self needs a saved session; name an agent id instead");
            return { ...target, to: sessionId };
        }
        return target;
    });
}

function cronArgs(params, sessionId, ctx) {
    const args = {};
    const set = (key, value) => { if (value !== undefined && value !== "") args[key] = value; };
    set("action", params.action);
    set("cron_id", params.cronId);
    for (const key of ["name", "prompt", "schedule", "tz", "machine", "model", "thinking", "fallback", "cwd", "missed", "retries", "yolo", "limit"]) set(key, params[key]);
    set("max_time", params.maxTime);
    set("max_cost", params.maxCost);
    if (params.tools !== undefined) args.tools = params.tools;
    const deliver = resolveCronTargets(params.deliver, sessionId);
    if (deliver !== undefined) args.deliver = deliver;
    if (["create", "update", "run"].includes(params.action)) set("caller_model_policy", ompCallerModelPolicy(ctx));
    return args;
}

const cronTime = value => typeof value === "string" && value && !value.startsWith("0001-") ? value : "";
const CRON_REPORT_PREVIEW = 200;
const CRON_DONE = { create: "created", update: "updated", pause: "paused", resume: "resumed", run: "run requested" };

function cronLine(c) {
    const state = c.done ? "done" : c.enabled ? (c.active_job_id ? `running ${c.active_job_id}` : `next ${cronTime(c.next_run_at) || "-"}`) : "paused";
    const last = c.last_status ? `, last ${c.last_status}` : "";
    const to = Array.isArray(c.deliver) && c.deliver.length ? `, to ${c.deliver.join("+")}` : "";
    return `${c.cron_id}  ${c.name}  [${c.schedule}]  ${state}${last}, ${c.run_count ?? 0} runs${to}`;
}

function formatCronList(payload) {
    const crons = Array.isArray(payload?.crons) ? payload.crons : [];
    if (crons.length === 0) return "No crons. Create one with /supervisor cron add <schedule> -- <prompt>.";
    return crons.map(cronLine).join("\n");
}

function cronRunLine(run) {
    const started = cronTime(run.started_at), ended = cronTime(run.ended_at);
    const took = started && ended ? ` (${elapsedLabel(Date.parse(ended) - Date.parse(started))})` : "";
    const fields = [run.job_id || "-", run.trigger || "-", run.status || "-", `${started || cronTime(run.scheduled_for) || "-"}${ended ? ` -> ${ended}` : ""}${took}`];
    if (run.attempt) fields.push(`attempt ${run.attempt}`);
    if (run.error) fields.push(`error: ${oneLine(run.error, CRON_REPORT_PREVIEW)}`);
    if (run.report) fields.push(`report: ${oneLine(run.report, CRON_REPORT_PREVIEW)}`);
    return fields.join("  ");
}

function cronRunLines(runs) {
    if (runs.length === 0) return ["no runs yet"];
    const lines = runs.map(cronRunLine);
    if (runs.some(run => run.job_id && oneLine(run.report, Infinity).length > CRON_REPORT_PREVIEW)) lines.push(`Report previews stop at ${CRON_REPORT_PREVIEW} chars; remote op \`result\` with \`to\` set to a run's job id returns the full report.`);
    return lines;
}

function cronScheduleLabel(s) {
    if (!isRecord(s)) return String(s ?? "-");
    const base = s.kind === "cron" ? `cron ${s.expr}` : s.kind === "every" ? `every ${s.every}` : s.kind === "at" ? `at ${s.at}` : String(s.kind);
    return s.tz ? `${base} ${s.tz}` : base;
}

const cronTargetLabel = t => isRecord(t) ? `${t.type}${t.to || t.path || t.url || t.tool ? `:${t.to || t.path || t.url || t.tool}` : ""}` : String(t);

function formatCronGet(payload) {
    const c = isRecord(payload.cron) ? payload.cron : {};
    const lines = [cronLine({ ...c, cron_id: c.id ?? payload.cron_id, schedule: cronScheduleLabel(c.schedule), deliver: [] })];
    lines.push(`prompt: ${oneLine(c.prompt, CRON_REPORT_PREVIEW)}`);
    const launch = [["machine", c.machine], ["cwd", c.cwd], ["model", c.model], ["thinking", c.thinking], ["fallback", c.fallback], ["max time", c.max_time], ["max cost", c.max_cost], ["tools", Array.isArray(c.tools) ? c.tools.join(",") : ""], ["retries", c.retries], ["missed", c.missed]]
        .filter(([, value]) => value !== undefined && value !== "").map(([key, value]) => `${key} ${value}`);
    if (c.yolo) launch.push("yolo");
    if (launch.length) lines.push(`launch: ${launch.join(", ")}`);
    if (Array.isArray(c.deliver) && c.deliver.length) lines.push(`deliver: ${c.deliver.map(cronTargetLabel).join(", ")}`);
    const times = [["created", cronTime(c.created_at)], ["updated", cronTime(c.updated_at)], ["last run", cronTime(c.last_run_at)], ["retry at", cronTime(c.retry_at)]].filter(([, value]) => value).map(([key, value]) => `${key} ${value}`);
    if (c.failure_streak) times.push(`failure streak ${c.failure_streak}`);
    if (times.length) lines.push(times.join(", "));
    lines.push("runs:", ...cronRunLines(Array.isArray(payload.runs) ? payload.runs : []));
    return lines.join("\n");
}

function formatCronResult(action, payload) {
    if (action === "list") return formatCronList(payload);
    if (action === "get") return formatCronGet(payload);
    if (action === "history") return [`${payload.cron_id} runs, newest first:`, ...cronRunLines(Array.isArray(payload.runs) ? payload.runs : [])].join("\n");
    if (action === "delete") return `deleted ${payload.cron_id}${payload.note ? `; ${payload.note}` : ""}`;
    return `${CRON_DONE[action]}: ${cronLine(payload)}`;
}

function parseCronCommand(rest) {
    const text = String(rest || "").trim();
    const [verb = "list", ...words] = text.split(/\s+/).filter(Boolean);
    const simple = { list: "list", ls: "list", show: "get", get: "get", history: "history", pause: "pause", resume: "resume", run: "run", rm: "delete", delete: "delete" };
    if (simple[verb]) {
        if (simple[verb] !== "list" && !words[0]) throw new Error(`/supervisor cron ${verb} needs a cron id or name`);
        return simple[verb] === "list" ? { action: "list" } : { action: simple[verb], cronId: words.join(" ") };
    }
    if (verb !== "add") throw new Error("Usage: /supervisor cron add <schedule> [--to target] [--model m] [--cwd dir] [--tools a,b] [--max-cost usd] [--max-time 30m] [--missed skip] [--name n] -- <prompt> | list | show|history|pause|resume|run|rm <id>");
    const sep = text.indexOf(" -- ");
    if (sep < 0) throw new Error("/supervisor cron add needs ` -- ` before the prompt");
    const prompt = text.slice(sep + 4).trim();
    const tokens = text.slice(text.indexOf("add") + 3, sep).trim().split(/\s+/).filter(Boolean);
    const params = { action: "create", prompt, deliver: [] };
    const schedule = [];
    const flags = { "--to": "deliver", "--model": "model", "--cwd": "cwd", "--tools": "tools", "--max-cost": "maxCost", "--max-time": "maxTime", "--missed": "missed", "--name": "name", "--machine": "machine", "--thinking": "thinking", "--tz": "tz" };
    for (let i = 0; i < tokens.length; i++) {
        const key = flags[tokens[i]];
        if (!key) {
            schedule.push(tokens[i]);
            continue;
        }
        const value = tokens[++i];
        if (value === undefined) throw new Error(`${tokens[i - 1]} needs a value`);
        if (key === "deliver") params.deliver.push(value);
        else if (key === "tools") params.tools = value.split(",").filter(Boolean);
        else params[key] = value;
    }
    if (!prompt) throw new Error("/supervisor cron add needs a prompt after ` -- `");
    params.schedule = schedule.join(" ");
    if (params.deliver.length === 0) params.deliver = ["agent:self", "file"];
    return params;
}

function createCronTool(pi) {
    const { Type } = pi.typebox;
    const str = description => Type.Optional(Type.String({ description }));
    const target = Type.Union([Type.String(), Type.Record(Type.String(), Type.Unknown())]);
    const parameters = Type.Object({
        action: Type.Union(CRON_ACTIONS.map(action => Type.Literal(action)), { description: "Cron operation" }),
        cronId: str("Cron id (crn_...) or name; every action except create and list"),
        name: str("create/update: unique display name"),
        prompt: str("create/update: what each run does; its final message is the report"),
        schedule: str("create/update: every 2m, cron 0 9 * * 1-5, @daily, at <RFC 3339 or HH:MM>, in 2h"),
        tz: str("create/update: IANA time zone for cron and wall-clock times"),
        machine: str("create/update: Supervisor launch target"),
        cwd: str("create/update: project directory for each run"),
        model: str("create/update: model selector or @role"),
        thinking: str("create/update: reasoning effort"),
        fallback: str("create/update: none, chain, or allowed fallback selectors"),
        maxTime: str("create/update: time limit per run, default 30m"),
        maxCost: str("create/update: USD budget per run"),
        tools: Type.Optional(Type.Array(Type.String(), { description: "create/update: tool allowlist for each run" })),
        missed: Type.Optional(Type.Union([Type.Literal("catch_up"), Type.Literal("skip")], { description: "create/update: occurrence missed during downtime: catch_up runs it once (default), skip drops it" })),
        retries: Type.Optional(Type.Number({ description: "create/update: retries after a failed run, 0..5 (default 1)" })),
        deliver: Type.Optional(Type.Array(target, { description: "create/update: delivery targets (replaces the list)" })),
        limit: Type.Optional(Type.Number({ description: "get/history: runs to return" })),
    });
    return {
        name: "cron",
        label: "Cron",
        description: CRON_DESCRIPTION,
        parameters,
        loadMode: "essential",
        async execute(_toolCallId, params, signal, _onUpdate, ctx) {
            if (params.sync) return { content: [{ type: "text", text: "cron does not take sync: a scheduled run has no caller whose files to snapshot. Use remote op spawn with sync. Nothing was sent." }], details: { action: params.action }, isError: true };
            let args;
            try {
                args = cronArgs(params, ctx?.sessionManager?.getSessionId?.() || "", ctx);
            } catch (error) {
                return { content: [{ type: "text", text: errorMessage(error) }], details: { action: params.action }, isError: true };
            }
            const res = await callSupervisorTool(resolveEndpoint(), "cron", args, { signal, timeoutMs: 30000 });
            if (!res.ok) return { content: [{ type: "text", text: `Supervisor cron ${params.action} failed: ${res.error}` }], details: { action: params.action }, isError: true };
            const payload = parseRecord(res.text);
            const text = payload ? formatCronResult(params.action, payload) : res.text;
            return { content: [{ type: "text", text }], details: { action: params.action, ...(payload ? { payload } : {}) } };
        },
    };
}

async function cronCommand(rest, ctx) {
    const params = parseCronCommand(rest);
    const res = await callSupervisorTool(resolveEndpoint(), "cron", cronArgs(params, ctx?.sessionManager?.getSessionId?.() || "", ctx), { timeoutMs: 30000 });
    if (!res.ok) return `/supervisor cron ${params.action} failed: ${res.error}`;
    const payload = parseRecord(res.text);
    return payload ? formatCronResult(params.action, payload) : res.text;
}

function runProcess(command, args, { input, timeoutMs = 60000, env } = {}) {
    return new Promise(resolve => {
        let stdout = "", stderr = "", done = false;
        let child;
        const finish = result => {
            if (done) return;
            done = true;
            clearTimeout(timer);
            resolve(result);
        };
        try {
            child = spawn(command, args, { env, windowsHide: true, stdio: ["pipe", "pipe", "pipe"] });
        } catch (error) {
            resolve({ code: -1, stdout: "", stderr: errorMessage(error) });
            return;
        }
        const timer = setTimeout(() => {
            try { child.kill(); } catch { }
            finish({ code: -1, stdout, stderr: `${stderr}\ntimed out after ${timeoutMs}ms` });
        }, timeoutMs);
        child.stdout.on("data", chunk => { stdout += chunk; });
        child.stderr.on("data", chunk => { stderr += chunk; });
        child.on("error", error => finish({ code: -1, stdout, stderr: `${stderr}${errorMessage(error)}` }));
        child.on("close", code => finish({ code: code ?? -1, stdout, stderr }));
        child.stdin.on("error", () => { });
        child.stdin.end(input ?? "");
    });
}

const SSH_OPTION_KEYS = new Set(["user", "port", "identityfile", "identitiesonly", "hostkeyalias", "userknownhostsfile", "stricthostkeychecking", "hostname", "connecttimeout"]);

function sshArgs(target, remoteCommand) {
    const entry = typeof target === "string" ? { sshHost: target } : target;
    const proxy = entry.proxyCommand || "";
    const args = ["-T", "-o", "BatchMode=yes", "-o", `ConnectTimeout=${proxy ? 90 : 10}`];
    if (proxy) args.push("-o", `ProxyCommand=${proxy}`);
    for (const option of entry.sshOptions || []) args.push("-o", option);
    return [...args, "--", entry.sshHost, remoteCommand];
}

function sshRun(target, remoteCommand, options) {
    return runProcess("ssh", sshArgs(target, remoteCommand), options);
}

function shellQuoteArg(value) {
    return `'${String(value).replace(/'/g, "'\\''")}'`;
}

function nodeEval(nodeCommand, source) {
    return `${nodeCommand} -e "eval(Buffer.from('${Buffer.from(source).toString("base64")}','base64').toString())"`;
}

const PROBE_SOURCE = "const os=require('os');console.log(JSON.stringify({platform:process.platform,arch:process.arch,home:os.homedir(),hostname:os.hostname(),node:process.execPath,version:process.version}))";

function installSource(relDir, fileName) {
    return [
        "const fs=require('fs'),os=require('os'),path=require('path'),url=require('url');",
        `const dir=path.join(os.homedir(),...${JSON.stringify(relDir)}.split('/').filter(Boolean));`,
        `const file=path.join(dir,${JSON.stringify(fileName)});`,
        "const chunks=[];process.stdin.on('data',c=>chunks.push(c));process.stdin.on('end',()=>{",
        "fs.mkdirSync(dir,{recursive:true});fs.writeFileSync(file,Buffer.concat(chunks));",
        "const omp=process.env.OMP_BIN||(process.platform==='win32'?path.join(os.homedir(),'AppData','Local','omp','omp.exe'):path.join(os.homedir(),'.local','bin','omp'));",
        "import(url.pathToFileURL(file).href).then(m=>console.log(JSON.stringify({file:file.split(path.sep).join('/'),ok:typeof m.runHost==='function',omp,ompPresent:fs.existsSync(omp)})),e=>console.log(JSON.stringify({file,ok:false,error:String(e&&e.message||e)})));",
        "});",
    ].join("");
}

function lastJsonLine(text) {
    const lines = String(text || "").trim().split(/\r?\n/).reverse();
    for (const line of lines) {
        const parsed = parseRecord(line.trim());
        if (parsed) return parsed;
    }
    return undefined;
}

function quoteIfNeeded(value) {
    return /[\s"'$`\\]/.test(value) ? `'${value.replace(/'/g, "'\\''")}'` : value;
}

function readMachines() {
    return readJsonObject(machinesFilePath()) ?? {};
}

async function targetAdd(tokens, endpoint) {
    const positional = [];
    let osFlag = "", relDir = ".omp/agent", proxyCommand = "", factoryComputer = "";
    const sshOptions = [];
    for (let i = 0; i < tokens.length; i++) {
        if (tokens[i] === "--os") osFlag = tokens[++i] ?? "";
        else if (tokens[i] === "--dir") relDir = tokens[++i] ?? "";
        else if (tokens[i] === "--factory-computer") factoryComputer = tokens[++i] ?? "";
        else if (tokens[i] === "--ssh-option") sshOptions.push(tokens[++i] ?? "");
        else if (tokens[i] === "--proxy-command") {
            proxyCommand = tokens.slice(i + 1).join(" ");
            break;
        }
        else positional.push(tokens[i]);
    }
    const [name, sshHost] = positional;
    const usage = "Usage: /supervisor target add <name> <sshHost> [--os linux|darwin|windows] [--dir <dir relative to the target home, default .omp/agent>] [--factory-computer <name>] [--ssh-option Key=Value]... [--proxy-command <command...> (must come last)]";
    if (!name || !sshHost || positional.length > 2) return usage;
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name)) return `Invalid target name ${JSON.stringify(name)}: use letters, digits, dot, dash or underscore.`;
    if (name === "auto") return "The target name \"auto\" is reserved: machine \"auto\" lets the hub choose a host. Use another name; nothing was changed.";
    if (sshHost.startsWith("-") || /[\s\0]/.test(sshHost)) return `Invalid ssh host ${JSON.stringify(sshHost)}.`;
    if (osFlag && !["linux", "darwin", "windows"].includes(osFlag)) return `--os must be linux, darwin or windows. ${usage}`;
    if (!relDir || path.isAbsolute(relDir) || /^[A-Za-z]:/.test(relDir) || relDir.split(/[\\/]/).includes("..")) return "--dir must be a path relative to the target's home directory.";
    if (proxyCommand && factoryComputer) return "--proxy-command and --factory-computer are exclusive.";
    if (factoryComputer && !/^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/.test(factoryComputer)) return `Invalid Factory computer name ${JSON.stringify(factoryComputer)}.`;
    for (const option of sshOptions) {
        const [key, value] = [option.slice(0, option.indexOf("=")), option.slice(option.indexOf("=") + 1)];
        if (!option.includes("=") || !SSH_OPTION_KEYS.has(key.trim().toLowerCase()) || !value.trim()) return `--ssh-option ${JSON.stringify(option)} is not allowed (${[...SSH_OPTION_KEYS].join(", ")}).`;
    }
    const probeTarget = { sshHost, sshOptions };
    if (proxyCommand) probeTarget.proxyCommand = proxyCommand;
    if (factoryComputer) {
        if (!process.env.FACTORY_API_KEY && !process.env.FACTORY_API_KEY_FILE) return "--factory-computer needs FACTORY_API_KEY or FACTORY_API_KEY_FILE in the environment of this session and of the Supervisor service.";
        let binary;
        try {
            binary = await ensureSupervisorBinary();
        } catch (error) {
            return `Cannot locate the Supervisor binary for factory-tunnel: ${errorMessage(error)}`;
        }
        if (!binary) return "No Supervisor binary for this platform; factory-tunnel is unavailable.";
        probeTarget.proxyCommand = `${shellQuoteArg(binary)} factory-tunnel ${shellQuoteArg(factoryComputer)}`;
    }
    if (endpoint.mode !== "hub-local") return `This session is a client of ${endpoint.url}; run /supervisor target add on the hub host, where the Supervisor reads ${machinesFilePath()}.`;
    let source;
    try {
        source = readFileSync(RPC_HOST_SOURCE);
    } catch (error) {
        return `Cannot read the bundled spawn host ${RPC_HOST_SOURCE}: ${errorMessage(error)}`;
    }
    const out = [];
    const reach = await sshRun(probeTarget, "echo supervisor-ssh-ok", { timeoutMs: 120000 });
    if (!reach.stdout.includes("supervisor-ssh-ok")) {
        return `ssh ${sshHost} failed with BatchMode (exit ${reach.code}): ${reach.stderr.trim() || reach.stdout.trim()}\nSet up key-based ssh from this hub to ${sshHost} first (ssh-copy-id, an authorized_keys entry on Windows, or for a Factory computer an IdentityFile whose public key is in its ~/.ssh/authorized_keys), then retry.`;
    }
    out.push(`ssh ${sshHost}: ok`);
    let nodeCommand = "node";
    let probe = lastJsonLine((await sshRun(probeTarget, nodeEval(nodeCommand, PROBE_SOURCE), { timeoutMs: 120000 })).stdout);
    if (!probe && osFlag !== "windows") {
        const found = await sshRun(probeTarget, "\"$SHELL\" -lc 'command -v node'", { timeoutMs: 120000 });
        const nodePath = found.stdout.trim().split(/\r?\n/).pop()?.trim();
        if (nodePath && nodePath.startsWith("/")) {
            nodeCommand = quoteIfNeeded(nodePath);
            probe = lastJsonLine((await sshRun(probeTarget, nodeEval(nodeCommand, PROBE_SOURCE), { timeoutMs: 120000 })).stdout);
        }
    }
    if (!probe) return `${out.join("\n")}\nnode was not found on ${sshHost}. Install Node.js 18 or newer there (on PATH for non-interactive ssh), then retry.`;
    const platformName = probe.platform === "win32" ? "windows" : probe.platform;
    if (osFlag && osFlag !== platformName) return `${out.join("\n")}\n${sshHost} reports platform ${probe.platform}, not ${osFlag}.`;
    out.push(`node ${probe.version} on ${probe.platform}/${probe.arch}, home ${probe.home}`);
    const install = await sshRun(probeTarget, nodeEval(nodeCommand, installSource(toPosix(relDir), "omp-rpc-host.mjs")), { input: source, timeoutMs: 120000 });
    const installed = lastJsonLine(install.stdout);
    if (!installed?.ok) return `${out.join("\n")}\nCopying omp-rpc-host.mjs failed: ${installed?.error || install.stderr.trim() || `exit ${install.code}`}`;
    out.push(`installed ${installed.file}`);
    if (!installed.ompPresent) out.push(`warning: omp was not found at ${installed.omp} on ${sshHost}; install omp there (or set OMP_BIN) before spawning jobs on it.`);
    const windows = probe.platform === "win32";
    const command = windows ? `node ${installed.file}` : `${probe.node ? quoteIfNeeded(probe.node) : nodeCommand} ${quoteIfNeeded(installed.file)}`;
    let machines;
    try {
        machines = readMachines();
    } catch (error) {
        return `${out.join("\n")}\nCannot read ${machinesFilePath()}: ${errorMessage(error)}`;
    }
    const previous = machines[name] && typeof machines[name] === "object" ? machines[name] : {};
    // How the old entry was reached, and what backend it named, are this command's to say.
    const { proxyCommand: _proxy, factoryComputer: _factory, sshOptions: _options, kind: _kind, options: _backend, ...kept } = previous;
    machines[name] = {
        ...kept,
        sshHost,
        description: typeof previous.description === "string" && previous.description ? previous.description : `${probe.hostname} (${probe.platform}/${probe.arch}), added by /supervisor target add`,
        hostname: probe.hostname,
        platform: probe.platform,
        architecture: probe.arch,
        command,
        ...(proxyCommand ? { proxyCommand } : {}),
        ...(factoryComputer ? { factoryComputer } : {}),
        ...(sshOptions.length ? { sshOptions } : {}),
        home: toPosix(probe.home),
    };
    writeJsonFile(machinesFilePath(), machines);
    out.push(`${previous.sshHost ? "replaced" : "added"} ${name} in ${machinesFilePath()}: ${command}`);
    const smoke = await callSupervisorTool(endpoint, "machines", {}, { timeoutMs: 30000 });
    const listed = smoke.ok ? parseRecord(smoke.text)?.machines?.find?.(row => row?.id === name) : undefined;
    if (!smoke.ok) out.push(`smoke: Supervisor machines failed: ${smoke.error}`);
    else if (!listed) out.push(`smoke: ${name} is missing from the Supervisor machines list; the running service may read another machines file (SUPERVISOR_REMOTE_MACHINES_FILE).`);
    else out.push(`smoke: Supervisor lists ${name} (${listed.platform || probe.platform}/${listed.architecture || probe.arch}); spawn with remote op spawn machine ${name}.`);
    return out.join("\n");
}

function hubAdminRefusal(sub, endpoint) {
    if (endpoint.mode === "hub-local") return undefined;
    return `/supervisor ${sub} is a hub-admin command, and this host is a client of ${endpoint.url} (${endpoint.urlSource}). Run it on the hub host itself; nothing was changed here.`;
}

async function nativeJobsList(sessionId) {
    if (!sessionId) return "This session has no id yet, so it cannot own remote jobs.";
    const endpoint = resolveEndpoint();
    const rows = [];
    let offset = 0, scanned = 0, total = 0;
    for (let page = 0; page < HUB_JOBS_MAX_PAGES; page++) {
        const res = await callSupervisorTool(endpoint, "jobs", { limit: HUB_JOBS_PAGE_LIMIT, offset }, { timeoutMs: 30000 });
        if (!res.ok) return `Supervisor jobs failed: ${res.error}`;
        const payload = parseRecord(res.text);
        if (!payload || !Array.isArray(payload.jobs)) return "Supervisor returned an unreadable jobs page.";
        total = Number(payload.total) || 0;
        scanned += payload.jobs.length;
        for (const row of payload.jobs) {
            if (isRecord(row) && (row.parent_session_id === sessionId || row.root_session_id === sessionId)) rows.push(row);
        }
        if (!Number.isSafeInteger(payload.next_offset) || payload.next_offset <= offset) break;
        offset = payload.next_offset;
    }
    const head = `Remote jobs of this session (tracking: native omp remote tool; ${scanned} of ${total} hub jobs scanned, newest first):`;
    if (rows.length === 0) return `${head}\nNone.`;
    return [head, ...rows.map(row => {
        const started = Date.parse(row.start_time || "");
        const age = Number.isFinite(started) ? `, started ${elapsedLabel(Date.now() - started)} ago` : "";
        const phase = [phaseText(row.sync), checkoutNote(row.sync)].filter(Boolean).join(", ");
        return `- ${row.job_id}${row.machine ? ` on ${row.machine}` : ""}: ${row.status || "unknown"}${phase ? `, ${phase}` : ""}${row.model ? `, ${row.model}` : ""}${age}`;
    }), "/supervisor transcript <sub_ job id> shows a job's transcript."].join("\n");
}

function targetList() {
    let machines;
    try {
        machines = readMachines();
    } catch (error) {
        return `Cannot read ${machinesFilePath()}: ${errorMessage(error)}`;
    }
    const names = Object.keys(machines);
    if (names.length === 0) return `No spawn targets in ${machinesFilePath()}.`;
    return [`Spawn targets in ${machinesFilePath()}:`, ...names.map(name => {
        const m = machines[name] ?? {};
        return `  ${name}${m.default ? " (default)" : ""}: ssh ${m.sshHost}, ${m.platform || "?"}/${m.architecture || "?"}, ${m.command}`;
    })].join("\n");
}

function targetRemove(name) {
    if (!name) return "Usage: /supervisor target remove <name>";
    let machines;
    try {
        machines = readMachines();
    } catch (error) {
        return `Cannot read ${machinesFilePath()}: ${errorMessage(error)}`;
    }
    if (!(name in machines)) return `${name} is not in ${machinesFilePath()}.`;
    delete machines[name];
    writeJsonFile(machinesFilePath(), machines);
    return `Removed ${name} from ${machinesFilePath()}. The copied omp-rpc-host.mjs stays on the target.`;
}

function resolvedPath(file) {
    try {
        return realpathSync(file);
    } catch {
        return path.resolve(file);
    }
}

async function gitPath(dir, ...args) {
    // Inherited from a git hook, these would name another repository than dir's.
    const { GIT_DIR, GIT_WORK_TREE, GIT_COMMON_DIR, ...env } = process.env;
    const res = await runProcess("git", ["-C", dir, "rev-parse", ...args], { env });
    if (res.code !== 0) throw new Error(`git cannot read a repository at ${dir}: ${res.stderr.trim()}`);
    return res.stdout.replace(/\r?\n$/, "");
}

// Only who holds the .break file removes an old lock, after looking again, as in syncconfig.go.
function breakStaleLock(lock) {
    const guard = `${lock}.break`;
    try {
        writeFileSync(guard, "", { flag: "wx" });
    } catch {
        return;
    }
    try {
        if (Date.now() - statSync(lock).mtimeMs > 30000) rmSync(lock, { force: true });
    } catch { } finally {
        rmSync(guard, { force: true });
    }
}

// Creating the file is the lock, as in syncconfig.go; one older than half a minute was left behind.
async function lockFile(lock) {
    mkdirSync(path.dirname(lock), { recursive: true });
    for (const deadline = Date.now() + 10000; ; await sleep(20)) {
        try {
            writeFileSync(lock, "", { flag: "wx" });
            return () => rmSync(lock, { force: true });
        } catch (error) {
            // Windows denies the creation while the last holder's file is going.
            if (error?.code !== "EEXIST" && error?.code !== "EPERM") throw error;
            let age = 0;
            try {
                age = Date.now() - statSync(lock).mtimeMs;
            } catch { }
            if (age > 30000) breakStaleLock(lock);
            if (Date.now() > deadline) throw new Error(`${lock} is held; remove it, and ${lock}.break if there is one, if nothing is writing the file`);
        }
    }
}

const gitCommonDir = async dir => path.resolve(await gitPath(dir, "--path-format=absolute", "--git-common-dir"));

// entryFolder and checkoutSource in the hub's syncconfig.go: linked worktrees share an entry, and an ovnfs checkout goes
// by the folder it was opened on, once ovnfs says that it is one.
async function entryFolder(dir) {
    const commonDir = await gitCommonDir(dir);
    if (path.basename(commonDir) === ".git") return resolvedPath(path.dirname(commonDir));
    const claim = await runProcess("git", ["config", "--file", path.join(commonDir, "config"), "--get", "ovnfs.checkout"]);
    if (claim.code === 1) return resolvedPath(commonDir);
    const name = claim.stdout.trim();
    const listed = await runProcess("ovnfs", ["--json", "ls"], { timeoutMs: 10000 });
    let checkout;
    try {
        checkout = JSON.parse(listed.stdout).checkouts.find(entry => entry.name === name);
    } catch { }
    if (!checkout?.source || resolvedPath(await gitCommonDir(checkout.path)) !== resolvedPath(commonDir)) {
        throw new Error(`the repository of the ovnfs checkout ${name} could not be told: ${listed.code === 0 ? `ovnfs has no checkout of that name with the git directory ${commonDir} and a folder on this machine` : `ovnfs ls: ${listed.stderr.trim()}`}`);
    }
    const source = await gitCommonDir(checkout.source);
    return resolvedPath(path.basename(source) === ".git" ? path.dirname(source) : source);
}

function repoKeys(folder, entries) {
    const keys = Object.keys(entries).filter(key => {
        const named = key.startsWith("~/") ? path.join(os.homedir(), key.slice(2)) : key;
        return path.isAbsolute(named) && resolvedPath(named) === folder;
    });
    return keys;
}

const OFFLOAD_MODES = ["when_full", "remote_first", "on_request"];

async function repoCommand(rest, ctx) {
    let [, verb, given] = /^\s*(\S*)\s*(.*?)\s*$/s.exec(rest);
    if (!["on", "off", "show", "offload"].includes(verb)) return undefined;
    let mode;
    if (verb === "offload") {
        [, mode, given] = /^(\S*)\s*(.*)$/s.exec(given);
        if (!OFFLOAD_MODES.includes(mode)) return `Usage: /supervisor repo offload ${OFFLOAD_MODES.join("|")} [folder]`;
    }
    const endpoint = resolveEndpoint();
    if (!onHubMachine(endpoint)) return `/supervisor repo needs a session on the hub's own machine, because the hub reads its repo config there. This session calls the hub at ${endpoint.mcpUrl} as a client. Run it from a session on the hub machine that uses the local hub; nothing was changed.`;
    const dir = path.resolve(ctx.cwd || process.cwd(), given.replace(/^(["'])(.*)\1$/, "$2").replace(/^~(?=$|[\\/])/, () => os.homedir()));
    const file = process.env.SUPERVISOR_REPOS_FILE || path.join(supervisorHome(), "repos.json");
    const folder = await entryFolder(dir);
    // The hub rewrites the file too, when it saves commands it worked out.
    const release = verb === "show" ? () => {} : await lockFile(`${file}.lock`);
    let keys, entry;
    try {
        let entries;
        try {
            entries = readJsonObject(file) ?? {};
        } catch (error) {
            return `Cannot read the repo config ${file}: ${errorMessage(error)}. It was left as it is.`;
        }
        keys = repoKeys(folder, entries);
        if (keys.length > 1) return `${file}: ${keys.map(key => JSON.stringify(key)).join(" and ")} both name ${folder}; keep one. It was left as it is.`;
        const key = keys[0] ?? folder;
        entry = keys.length ? entries[key] : {};
        if (!isRecord(entry)) return `${file}: ${JSON.stringify(key)} is not a JSON object. It was left as it is.`;
        if (verb === "offload") {
            entries[key] = { ...entry, offload: mode };
            writeJsonFile(file, entries);
            return `offload is ${mode} for ${folder} (entry ${JSON.stringify(key)} in ${file}).${entry.enabled === true ? "" : " sync is off there: /supervisor repo on turns it on."}`;
        }
        if (verb !== "show") {
            entries[key] = { ...entry, enabled: verb === "on" };
            writeJsonFile(file, entries);
            return `sync is ${verb} for ${folder} (entry ${JSON.stringify(key)} in ${file}).`;
        }
    } finally {
        release();
    }
    const key = keys[0] ?? folder;
    const out = [
        `sync is ${entry.enabled === true ? "on" : "off"} for ${folder}`,
        keys.length ? `entry ${JSON.stringify(key)} in ${file}` : `no entry in ${file}; /supervisor repo on adds one`,
        `offload: ${entry.offload ?? "when_full"}`,
    ];
    let committedFile = "", committed = {};
    // A bare repository has no working tree to hold the file.
    if (await gitPath(dir, "--is-inside-work-tree") === "true") {
        committedFile = path.join(await gitPath(dir, "--show-toplevel"), ".omp-supervisor.json");
        try {
            committed = readJsonObject(committedFile) ?? {};
        } catch (error) {
            out.push(`Cannot read ${committedFile}: ${errorMessage(error)}`);
        }
    }
    for (const name of ["setup", "check"]) {
        const [value, source] = entry[name] !== undefined ? [entry[name], file] : [committed[name], committedFile];
        out.push(value === undefined ? `${name}: none` : `${name}: ${JSON.stringify(value)} (from ${source})`);
    }
    return out.join("\n");
}

// The hub asks one host after the other, and a removal collects the job's work once more first.
async function callCheckouts(args, signal) {
    const res = await callSupervisorTool(resolveEndpoint(), "checkouts", args, { signal, timeoutMs: args.remove ? 600000 : 300000 });
    if (!res.ok && /tool 'checkouts' not found/.test(res.error)) return { ok: false, error: "this Supervisor hub cannot list or remove checkouts yet; update it to a release newer than 0.13.0. Nothing was removed" };
    return res;
}

function sizeLabel(bytes) {
    if (bytes === null) return "not measured";
    if (!Number.isFinite(bytes)) return "?";
    let unit = 0;
    for (; bytes >= 1024 && unit < 3; unit++) bytes /= 1024;
    return `${unit ? bytes.toFixed(1) : bytes} ${["B", "KiB", "MiB", "GiB"][unit]}`;
}

// The hub sends a Go duration cut to whole minutes, such as 26h3m0s.
function ageLabel(age) {
    const match = /^(?:(\d+)h)?(?:(\d+)m)?[\d.]*s?$/.exec(age ?? "");
    if (!age || !match) return "?";
    const hours = Number(match[1] ?? 0);
    return hours >= 48 ? `${Math.floor(hours / 24)}d` : elapsedLabel((hours * 60 + Number(match[2] ?? 0)) * 60000);
}

function checkoutTable(rows) {
    if (rows.length === 0) return "No checkouts on any host.";
    const table = [["HOST", "JOB", "REPO", "SIZE", "AGE", "REMOVAL"], ...rows.filter(isRecord).map(row => row.error
        ? [row.host, `not listed: ${oneLine(row.error, 300)}`]
        : [row.host, row.checkout_id ? `${row.job_id} (folder ${row.checkout_id})` : row.job_id, row.repo || "-", sizeLabel(row.bytes), ageLabel(row.age),
            row.stays ? `stays: ${oneLine(row.stays, 200)}` : `goes ${row.removes_at === "the next run" ? "at the next run" : row.removes_at}`])];
    const widths = [];
    for (const cells of table) cells.slice(0, -1).forEach((cell, i) => { widths[i] = Math.max(widths[i] ?? 0, String(cell).length); });
    const lines = table.map(cells => cells.map((cell, i) => i < cells.length - 1 ? String(cell).padEnd(widths[i]) : cell).join("  "));
    return [...lines, "/supervisor checkouts rm <job> removes one now."].join("\n");
}

async function checkoutsCommand([verb, id, ...extra]) {
    if (verb !== undefined && (verb !== "rm" || !id || extra.length)) return undefined;
    const res = await callCheckouts(id ? { remove: id } : {});
    if (!res.ok) return `/supervisor checkouts${id ? " rm" : ""} failed: ${res.error}`;
    const payload = parseRecord(res.text);
    if (id) return payload?.removed === true ? `Removed the checkout of job ${id} from ${payload.host}.` : res.text;
    return Array.isArray(payload?.checkouts) ? checkoutTable(payload.checkouts) : res.text;
}

function clientSetupLines(url) {
    const file = tokenFilePath();
    return [
        "Client setup (each other machine running omp with this plugin):",
        `  1. Copy the hub token file ${file} to the client, for example to ~/.omp/supervisor/hub-token, and keep it private. It is the hub's registry token; do not paste it into chats or repos.`,
        "  2. POSIX shell profile:",
        `       export SUPERVISOR_URL=${url}`,
        "       export SUPERVISOR_TOKEN=\"$(cat ~/.omp/supervisor/hub-token)\"",
        "     PowerShell profile:",
        `       $env:SUPERVISOR_URL = "${url}"`,
        "       $env:SUPERVISOR_TOKEN = (Get-Content \"$HOME/.omp/supervisor/hub-token\" -Raw).Trim()",
        "  3. Start omp. A client whose SUPERVISOR_URL is not its own local hub address never starts a local service.",
    ];
}

async function hubCommand(listenArg) {
    const endpoint = resolveEndpoint();
    if (endpoint.mode !== "hub-local") return `This session is a client of ${endpoint.url}. Run /supervisor hub on the hub host itself (without SUPERVISOR_URL pointing elsewhere).`;
    const listenHost = String(listenArg || "127.0.0.1").trim().replace(/^\[|\]$/g, "");
    if (!/^[A-Za-z0-9.:%-]+$/.test(listenHost)) return `Invalid listen host ${JSON.stringify(listenArg)}.`;
    const previousUrl = localUrl();
    const nextUrl = urlForHost(listenHost);
    writeJsonFile(hubConfigPath(), { listenHost });
    const out = [`Saved listen host ${listenHost} in ${hubConfigPath()}; bootstrap starts the local service this way from now on.`];
    const state = readServiceState();
    if (pluginOwnsProcess(state)) {
        try {
            process.kill(state.pid);
        } catch (error) {
            return `${out.join("\n")}\nCould not stop the plugin-started service (pid ${state.pid}): ${errorMessage(error)}`;
        }
        await waitHealthy(previousUrl, false, 10000);
        spawnSupervisor(state.binary, listenHost);
        out.push(await waitHealthy(nextUrl, true, 15000) ? `Restarted the plugin-started service on ${nextUrl}.` : `Restarted the service, but ${nextUrl}/health is not answering yet; see ${path.join(supervisorHome(), "plugin-service.log")}.`);
    } else if (await supervisorHealthy(previousUrl)) {
        out.push(`A Supervisor already answers on ${previousUrl}, but this plugin did not start it, so it was left running. Restart it yourself with FASTMCP_HOST=${listenHost} (and auth on), or stop it and start a new omp session.`);
    } else {
        out.push(await ensureSupervisorService() ? `Started the local service on ${nextUrl}.` : `Could not start the local service on ${nextUrl}; see ${path.join(supervisorHome(), "plugin-service.log")}.`);
    }
    const conn = readConnection();
    if (!userEnv("SUPERVISOR_URL") && !conn.invalid && (!conn.connection.url || trimSlash(conn.connection.url) === previousUrl)) {
        writeJsonFile(connectionPath(), { ...conn.connection, url: nextUrl }, 0o600);
        out.push(`Updated ${connectionPath()} to ${nextUrl}. Restart omp on this host so its MCP connection follows.`);
    }
    if (isLoopbackHost(listenHost)) {
        out.push("The hub listens on loopback only: other machines cannot reach it. Use /supervisor hub <private-ip> (for example the Tailscale IP) to serve clients.");
        return out.join("\n");
    }
    const clientUrl = listenHost === "0.0.0.0" || listenHost === "::" ? `http://<this-hub-address>:${SUPERVISOR_PORT}` : nextUrl;
    out.push(`MCP auth: required for ${listenHost} (non-loopback). /mcp needs Authorization: Bearer <registry token>; /health stays open.`);
    if (listenHost === "0.0.0.0" || listenHost === "::") out.push("Warning: binding every interface exposes the hub beyond your private network; prefer a Tailscale or LAN address.");
    out.push(...clientSetupLines(clientUrl));
    return out.join("\n");
}

async function statusCommand(tracker, identity, cronOwner, remoteOwner, trackingLabel) {
    const endpoint = resolveEndpoint();
    const out = [
        `Supervisor client ${SUPERVISOR_PLUGIN_VERSION} (${RUNS_AS_PLUGIN ? "plugin" : "loose extension"})`,
        `mode: ${endpoint.mode}`,
        `url: ${endpoint.url} (${endpoint.urlSource})`,
        `mcp: ${endpoint.mcpUrl} (${endpoint.mcpSource})`,
    ];
    if (endpoint.invalid) out.push(`warning: ${connectionPath()} is not valid JSON`);
    out.push(`health: ${await supervisorHealthy(mcpBaseUrl(endpoint)) ? "healthy" : "unreachable"}`);
    try {
        const res = await fetch(endpoint.mcpUrl, {
            method: "POST",
            signal: AbortSignal.timeout(5000),
            headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream" },
            body: JSON.stringify({ jsonrpc: "2.0", id: "omp-plugin-auth-probe", method: "tools/list", params: {} }),
        });
        out.push(`mcp auth: ${res.status === 401 ? "required (401 without a token)" : res.ok ? "not required (open /mcp)" : `unknown (HTTP ${res.status} without a token)`}`);
    } catch (error) {
        out.push(`mcp auth: unknown (${errorMessage(error)})`);
    }
    out.push(`token: ${endpoint.token ? `configured from ${endpoint.tokenSource}` : "missing"}`);
    if (endpoint.mode === "hub-local") {
        const state = readServiceState();
        out.push(`listen host: ${hubListenHost()}`);
        out.push(`local service: ${pluginOwnsProcess(state) ? `started by this plugin (pid ${state.pid})` : "not started by this plugin"}`);
    } else {
        out.push("bootstrap: off (client of a remote hub: no local service, no binary download)");
    }
    out.push(`registered agent: ${identity().agentId || "not registered"}`);
    out.push(`cron tool: ${cronOwner()}`);
    out.push(`remote tool: ${remoteOwner()}`);
    out.push(`job tracking: ${trackingLabel()}`);
    return out.join("\n");
}

export default function supervisorAgent(pi) {
    if (RUNS_AS_PLUGIN && existsSync(looseCopyPath())) {
        let warned = false;
        pi.on("session_start", (_event, ctx) => {
            if (warned || !ctx.hasUI) return;
            warned = true;
            ctx.ui.notify(`omp-supervisor plugin is inactive: ${looseCopyPath()} (the standalone Supervisor client) is also installed. Running both would register this session twice and deliver Supervisor messages twice. Keep one: delete that file, or uninstall the omp-supervisor plugin.`, "warning");
        });
        return;
    }
    ompSupervisorMcpUrl = () => readOmpSupervisorMcpUrl(pi);
    ompCallerModelPolicy = ctx => readCallerModelPolicy(pi, ctx);
    const tracker = createJobTracker(pi);
    // The text of each spawn as the model wrote it: execute gets the user's saved secrets filled in, and the text
    // goes into the session journal, to other plugins and into the job's name.
    const askedTasks = new Map();
    const hostQuestions = createHostQuestions(pi);
    let cronOwner = "not registered yet";
    const registerCronTool = () => {
        pi.registerTool(createCronTool(pi));
        cronOwner = "plugin";
    };
    // omp only lists tools once the session starts; a host without a tool list gets cron right away.
    if (typeof pi.getAllTools !== "function") registerCronTool();
    let stopCurrent = async () => { };
    let onAgentEnd = () => { };
    let onTurn = () => { };
    let selfIdentity = () => ({ agentId: "", sessionId: "" });
    let generation = 0;
    let remoteOwner = "not registered yet";
    const ensureTools = () => {
        if (remoteOwner === "plugin" || remoteOwner === "native") return;
        let tools;
        try {
            tools = pi.getAllTools();
        } catch {
            return;
        }
        if (cronOwner !== "plugin") {
            if (tools.some(tool => tool?.name === "cron")) cronOwner = "other";
            else registerCronTool();
        }
        if (tools.some(tool => tool?.name === "remote")) {
            remoteOwner = "native";
            return;
        }
        pi.registerTool(createRemoteTool(pi, tracker, () => selfIdentity(), hostQuestions, askedTasks));
        remoteOwner = "plugin";
    };
    const pluginTracks = () => remoteOwner === "plugin";
    const offload = createTaskOffload(pi, tracker, pluginTracks);
    const trackingLabel = () => remoteOwner === "native"
        ? "native omp tracker (plugin tracker off)"
        : `${tracker.mechanism()}, ${tracker.count()} tracked`;
    pi.registerCommand("supervisor", {
        description: "Supervisor plugin: status | jobs | transcript <job> | cron add|list|show|history|pause|resume|run|rm | hub [listenHost] | target add|list|remove | repo on|off|show [folder] | repo offload <mode> [folder] | checkouts [rm <job>]",
        getArgumentCompletions: prefix => ["status", "jobs", "transcript", "cron add", "cron list", "cron show", "cron history", "cron pause", "cron resume", "cron run", "cron rm", "hub", "target add", "target list", "target remove", "repo on", "repo off", "repo show", "repo offload", "checkouts", "checkouts rm"].filter(item => item.startsWith(prefix.trim())).map(value => ({ value, label: value })),
        handler: async (args, ctx) => {
            const tokens = String(args || "").trim().split(/\s+/).filter(Boolean);
            const sub = tokens[0] || "status";
            let text;
            try {
                if (sub === "status") text = await statusCommand(tracker, () => selfIdentity(), () => cronOwner === "other" ? "provided by omp or another extension" : cronOwner === "plugin" ? "registered by this plugin" : cronOwner, () => remoteOwner === "native" ? "native remote tool (this omp ships its own)" : remoteOwner === "plugin" ? "registered by this plugin" : remoteOwner, trackingLabel);
                else if (sub === "jobs") text = pluginTracks() ? tracker.list() : await nativeJobsList(ctx.sessionManager?.getSessionId?.() || "");
                else if (sub === "transcript") text = await transcriptCommand(tracker, tokens[1], ctx);
                else if (sub === "cron") text = await cronCommand(String(args || "").trim().replace(/^cron\b/, ""), ctx);
                else if (sub === "checkouts") text = await checkoutsCommand(tokens.slice(1));
                else if (sub === "repo") text = await repoCommand(String(args || "").trim().replace(/^repo\b/, ""), ctx);
                else if (sub === "hub" || sub === "target") text = hubAdminRefusal(sub === "target" ? `target ${tokens[1] || ""}`.trim() : sub, resolveEndpoint())
                    ?? (sub === "hub" ? await hubCommand(tokens[1])
                        : tokens[1] === "add" ? await targetAdd(tokens.slice(2), resolveEndpoint())
                        : tokens[1] === "list" ? targetList()
                        : tokens[1] === "remove" ? targetRemove(tokens[2])
                        : undefined);
                if (text === undefined && !["status", "jobs", "transcript"].includes(sub)) text = "Usage: /supervisor status | /supervisor jobs | /supervisor transcript <job> | /supervisor cron add <schedule> [--to target] -- <prompt> | /supervisor cron list|show|history|pause|resume|run|rm <id> | /supervisor hub [listenHost] | /supervisor target add <name> <sshHost> [--os linux|darwin|windows] | /supervisor target list | /supervisor target remove <name> | /supervisor repo on|off|show [folder] | /supervisor repo offload when_full|remote_first|on_request [folder] | /supervisor checkouts [rm <job>]";
            } catch (error) {
                text = `/supervisor ${sub} failed: ${errorMessage(error)}`;
            }
            if (text === undefined) return;
            if (ctx.hasUI) pi.sendMessage({ customType: COMMAND_MESSAGE_TYPE, content: text, display: true, ...(sub === "transcript" ? { excludeFromContext: true } : {}) });
            else process.stdout.write(`${text}\n`);
        },
    });
    pi.on("agent_start", () => onTurn(true));
    pi.on("agent_end", event => {
        offload.interrupted();
        onAgentEnd(event);
        if (event?.willContinue !== true)
            onTurn(false);
    });
    pi.on("tool_call", (event, ctx) => {
        const toolName = String(event?.toolName || "");
        const input = event?.input;
        if (!input || typeof input !== "object")
            return;
        if (toolName === "task") return offload.call(event, ctx);
        if (toolName === "remote" && input.op === "spawn" && typeof input.message === "string") {
            // A call blocked after this never executes.
            if (askedTasks.size >= 64) askedTasks.delete(askedTasks.keys().next().value);
            askedTasks.set(event.toolCallId, { name: input.name, task: input.message });
        }
        const { agentId, sessionId: registeredSession } = selfIdentity();
        const sessionId = registeredSession || ctx?.sessionManager?.getSessionId?.() || "";
        if (GATEWAY_CODE_TOOL.test(toolName)) {
            const code = sessionId ? stampGatewayCode(input.code, sessionId) : undefined;
            return code === undefined || code === input.code ? undefined : { input: { ...input, code } };
        }
        if (!SUPERVISOR_DELIVERY_TOOL.test(toolName))
            return;
        const target = deliveryTarget(input);
        if (!target)
            return;
        if ((agentId && target === agentId) || (sessionId && target === sessionId)) {
            return { block: true, reason: `Refused: ${target} is this session's own Supervisor registration; a session cannot prompt itself. Pick a different agent from agents.` };
        }
        if (sessionId && input.sender_session_id !== sessionId)
            return { input: { ...input, sender_session_id: sessionId } };
    });
    pi.on("tool_result", event => (event?.toolName === "task" ? offload.result(event) : undefined));
    pi.on("session_shutdown", async () => { offload.interrupted(); generation++; const released = tracker.release(); tracker.stop(); await Promise.all([released, stopCurrent()]); });
    pi.on("session_start", async (_event, ctx) => {
        const currentGeneration = ++generation;
        await stopCurrent();
        if (generation !== currentGeneration)
            return;
        onAgentEnd = () => { };
        onTurn = () => { };
        ensureTools();
        if (pluginTracks()) tracker.start(ctx);
        if (!ctx.hasUI && process.env.SUPERVISOR_AGENT_FORCE !== "1")
            return;
        if (process.env.SUPERVISOR_BOOTSTRAP !== "0" && resolveEndpoint().mode === "hub-local") {
            try {
                const wasRunning = await supervisorHealthy(localUrl());
                if (await ensureSupervisorService()) {
                    writeConnectionConfig();
                    if (!wasRunning && ctx.hasUI)
                        ctx.ui?.notify?.("Supervisor service started. The remote tool works now.", "info");
                }
            } catch { }
        }
        if (generation !== currentGeneration)
            return;
        const notify = (text, level = "warning") => ctx.ui?.notify?.(text, level);
        const endpoint = resolveEndpoint();
        if (endpoint.invalid && !(userEnv("SUPERVISOR_URL") && userEnv("SUPERVISOR_TOKEN"))) {
            notify("Supervisor enrollment unavailable: cannot read valid supervisor-connection.json. Check its JSON and permissions; credentials were not printed.");
            return;
        }
        const connection = endpoint.connection;
        const url = endpoint.url;
        const enrollToken = endpoint.token;
        if (!url || typeof enrollToken !== "string" || !enrollToken.trim()) {
            notify("Supervisor enrollment missing: set SUPERVISOR_URL and SUPERVISOR_TOKEN (or ~/.omp/agent/supervisor-connection.json), then resume the session. /supervisor status shows the current setup.");
            return;
        }
        try {
            const parsed = new URL(url);
            if (!["https:", "http:"].includes(parsed.protocol) || parsed.username || parsed.password)
                throw new Error("invalid URL");
        }
        catch {
            notify("Supervisor enrollment URL is invalid: use an HTTP(S) URL without embedded credentials.");
            return;
        }
        const configuredTTL = Number(process.env.SUPERVISOR_TTL_SECONDS || 90);
        const ttlSeconds = Number.isFinite(configuredTTL) ? Math.max(15, Math.min(900, Math.floor(configuredTTL))) : 90;
        const machine = process.env.SUPERVISOR_MACHINE || connection.machine || os.hostname();
        const host = { hostname: os.hostname(), platform: process.platform, architecture: process.arch };
        const name = process.env.SUPERVISOR_AGENT_NAME || `${machine}:${path.basename(ctx.cwd || process.cwd())}:${(ctx.sessionManager?.getSessionId?.() || String(process.pid)).slice(-8)}`;
        const identity = () => {
            let model = "", title = "";
            try {
                const current = ctx.models?.current?.() || ctx.model;
                if (current)
                    model = current.provider ? `${current.provider}/${current.id}` : current.id;
            }
            catch { }
            try {
                title = pi.getSessionName?.() || "";
            }
            catch { }
            return { host, session_id: ctx.sessionManager?.getSessionId?.() || "", cwd: ctx.cwd || process.cwd(), model, title };
        };
        let stopped = false, registrationBlocked = false, registrationPromise = null;
        let agentId = "", agentToken = "", heartbeatSeconds = Math.max(5, Math.floor(ttlSeconds / 3));
        const humanQueue = [], queuedHumanIds = new Set();
        let activeReply = null, injectChain = Promise.resolve();
        let startedLoops = false;
        const timers = new Set(), outcomes = new Map(), controller = new AbortController();
        selfIdentity = () => ({ agentId: stopped ? "" : agentId, sessionId: ctx.sessionManager?.getSessionId?.() || "" });
        const schedule = (fn, delay) => {
            if (stopped || registrationBlocked)
                return;
            const timer = ctx.setTimeout(async () => { timers.delete(timer); if (!stopped && !registrationBlocked)
                await fn(); }, delay);
            timers.add(timer);
        };
        const api = async (method, urlPath, token, body) => {
            const res = await fetch(`${url}${urlPath}`, {
                method, redirect: "error",
                signal: urlPath.endsWith("/unregister") ? AbortSignal.timeout(2000) : AbortSignal.any([controller.signal, AbortSignal.timeout(35000)]),
                headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
                body: body === undefined ? undefined : JSON.stringify(body),
            });
            let payload = {};
            try {
                payload = await res.json();
            }
            catch { }
            if (!res.ok) {
                const error = new Error(`Supervisor request failed (HTTP ${res.status})`);
                error.status = res.status;
                error.code = payload.code;
                const retry = res.headers.get("Retry-After");
                const seconds = retry === null ? NaN : Number(retry);
                error.retryAfterMs = Number.isFinite(seconds) ? Math.max(0, seconds * 1000) : Math.max(0, Date.parse(retry || "") - Date.now()) || 0;
                throw error;
            }
            return payload;
        };
        const unregister = async (id, token) => {
            if (!id)
                return;
            try {
                await api("POST", `/api/agents/${encodeURIComponent(id)}/unregister`, token);
            }
            catch { }
        };
        stopCurrent = async () => {
            if (stopped)
                return;
            stopped = true;
            controller.abort();
            for (const timer of timers)
                ctx.clearTimer(timer);
            timers.clear();
            activeReply?.finish(null);
            humanQueue.length = 0;
            queuedHumanIds.clear();
            await unregister(agentId, agentToken);
        };
        const register = async () => {
            if (stopped || registrationBlocked)
                return;
            if (registrationPromise)
                return registrationPromise;
            registrationPromise = (async () => {
                const result = await api("POST", "/api/agents/register", enrollToken, {
                    name, machine, harness: "omp-tty", version: process.env.OMP_VERSION || "", pid: process.pid,
                    capabilities: ["prompt", "steer", "aside", "follow_up", "peer_reply_v1"],
                    labels: { platform: process.platform, surface: "interactive", client_protocol: "reply-ack-v2" },
                    ttl_seconds: ttlSeconds, ...identity(),
                });
                if (typeof result.agent_id !== "string" || !result.agent_id || typeof result.agent_token !== "string" || !result.agent_token)
                    throw new Error("Invalid registration response");
                if (stopped || generation !== currentGeneration) {
                    await unregister(result.agent_id, result.agent_token);
                    return;
                }
                agentId = result.agent_id;
                agentToken = result.agent_token;
                const interval = Number(result.heartbeat_interval_seconds);
                if (Number.isFinite(interval) && interval > 0)
                    heartbeatSeconds = interval;
                notify(`Supervisor: advertised ${name} (${agentId})`, "info");
            })();
            try {
                await registrationPromise;
            }
            finally {
                registrationPromise = null;
            }
        };
        const handleRegistrationFailure = error => {
            if (stopped)
                return;
            if (permanentRegistrationError(error)) {
                registrationBlocked = true;
                notify(`Supervisor enrollment rejected (HTTP ${error.status}). Check the configured enrollment credential, URL and server allowlist; automatic authentication retries stopped.`);
            }
            else
                notify("Supervisor temporarily unavailable; registration will retry with backoff.");
        };
        const recoverRegistration = async (error, failedId) => {
            if (stopped)
                return;
            if (error?.code === "unknown_agent") {
                if (agentId === failedId) {
                    agentId = "";
                    agentToken = "";
                }
                if (!agentId)
                    await register();
            }
            else if ([401, 403].includes(error?.status))
                handleRegistrationFailure(error);
        };
        const waitForReply = (deliveryId, peer = false) => {
            let resolve, timer;
            const promise = new Promise(done => { resolve = done; });
            const waiter = {
                id: deliveryId,
                peer,
                lastText: "",
                finish(outcome) {
                    if (activeReply !== waiter)
                        return;
                    clearTimeout(timer);
                    activeReply = null;
                    resolve(outcome);
                },
            };
            activeReply = waiter;
            timer = setTimeout(() => waiter.finish({ status: "error", reply: "", error: "Timed out waiting for the assistant reply; completion is unverified." }), ASSISTANT_REPLY_TIMEOUT_MS);
            return { promise, cancel: () => waiter.finish(null) };
        };
        onAgentEnd = event => {
            const waiter = activeReply;
            if (stopped || !waiter)
                return;
            if (waiter.peer) {
                const messages = event?.messages ?? [];
                const matched = messages.findIndex(message => message?.customType === "irc:incoming" && message?.details?.id === waiter.id);
                if (matched < 0)
                    return;
                if (messages.some((message, index) => index !== matched && (message?.role === "user" || message?.customType === "irc:incoming"))) {
                    waiter.finish({ status: "error", reply: "", error: "Multiple inputs shared the reply turn; correlation is unverified." });
                    return;
                }
            }
            const message = lastAssistant(event?.messages), text = assistantText(message);
            if (text)
                waiter.lastText = text;
            if (event?.willContinue === true)
                return;
            if (message?.stopReason === "aborted" || message?.stopReason === "error" || message?.errorMessage) {
                waiter.finish({ status: "error", reply: "", error: "Assistant turn failed or was interrupted; completion is unverified." });
            }
            else
                waiter.finish({ status: "ok", reply: waiter.lastText || "(no assistant text)", error: "" });
        };
        const deliveryKey = delivery => typeof delivery.event_id === "string" && delivery.event_id ? `event:${delivery.event_id}` : delivery.id;
        const remember = (delivery, outcome) => {
            outcomes.set(deliveryKey(delivery), outcome);
            if (outcomes.size > MAX_DELIVERY_CACHE)
                outcomes.delete(outcomes.keys().next().value);
        };
        const ack = async (delivery, outcome) => {
            for (let attempt = 1; !stopped; attempt++) {
                try {
                    await api("POST", `/api/agents/${encodeURIComponent(agentId)}/ack`, agentToken, {
                        delivery_id: delivery.id, status: outcome.status, result: outcome.status === "ok" ? outcome.reply : "", error: outcome.error,
                    });
                    return;
                }
                catch (error) {
                    if (stopped)
                        return;
                    if (attempt >= ACK_ATTEMPTS || [400, 401, 403, 404].includes(error?.status)) {
                        pi.logger?.warn?.("Supervisor ack failed; the sender will not see this delivery's outcome", {
                            deliveryId: delivery.id, status: error?.status ?? null, code: error?.code ?? null, attempts: attempt,
                        });
                        return;
                    }
                    await sleep(retryDelay(attempt - 1, error?.retryAfterMs));
                }
            }
        };
        const sentAtMs = delivery => {
            for (const key of ["created_at", "sent_at"]) {
                const ms = typeof delivery[key] === "number" ? delivery[key] : Date.parse(delivery[key] ?? "");
                if (Number.isFinite(ms) && ms > 0)
                    return ms;
            }
            return undefined;
        };
        const inject = (delivery, idle) => {
            const deliverAs = delivery.mode === "follow_up" ? "followUp" : delivery.mode === "aside" ? "aside" : "steer";
            const options = idle && deliverAs !== "aside" ? undefined : { deliverAs };
            let pending;
            try {
                const source = agentPromptSource(delivery.source);
                if (source) {
                    const from = source.from;
                    const fromPeer = {};
                    for (const key of ["name", "title", "route"])
                        if (source[key] !== undefined)
                            fromPeer[key] = source[key];
                    const details = { id: delivery.id, from, message: delivery.text };
                    const sentAt = sentAtMs(delivery);
                    if (sentAt !== undefined)
                        details.sentAt = sentAt;
                    if (Object.keys(fromPeer).length > 0)
                        details.fromPeer = fromPeer;
                    if (delivery.reply_requested) {
                        if (delivery.mode !== "follow_up") throw new Error("Tracked peer replies require follow_up");
                        pending = waitForReply(delivery.id, true);
                    }
                    const injected = pi.sendMessage({
                        customType: "irc:incoming",
                        content: `<irc>\nIncoming message from agent \`${from}\`:\n\n${delivery.text}\n</irc>`,
                        display: true, attribution: "agent", details,
                    }, options ? { ...options, triggerTurn: true } : { triggerTurn: true });
                    if (pending) {
                        Promise.resolve(injected).catch(() => {
                            if (activeReply?.id === delivery.id)
                                activeReply.finish({ status: "error", reply: "", error: "Unable to inject Supervisor peer delivery." });
                        });
                        return { reply: pending.promise, injected: true };
                    }
                    const outcome = { status: "ok", reply: "", error: "" };
                    remember(delivery, outcome);
                    return { outcome, injected: true };
                }
                pending = waitForReply(delivery.id);
                Promise.resolve(pi.sendUserMessage(delivery.text, options)).catch(() => {
                    if (activeReply?.id === delivery.id)
                        activeReply.finish({ status: "error", reply: "", error: "Unable to inject Supervisor delivery." });
                });
                return { reply: pending.promise, injected: true };
            }
            catch (error) {
                pending?.cancel();
                const outcome = { status: "error", reply: "", error: error?.message === "Invalid agent message source" ? error.message : "Unable to inject Supervisor delivery." };
                remember(delivery, outcome);
                return { outcome };
            }
        };
        const serially = work => (injectChain = injectChain.then(work, work));
        const injectOne = async (delivery) => {
            const idle = ctx.isIdle?.() ?? true;
            const result = inject(delivery, idle);
            if (result.reply) {
                void result.reply.then(outcome => {
                    if (outcome == null || stopped)
                        return;
                    remember(delivery, outcome);
                    void serially(pumpHumanQueue);
                    return ack(delivery, outcome);
                });
            }
            const pendingAck = result.outcome ? ack(delivery, result.outcome) : undefined;
            if (result.injected && idle) {
                for (let waited = 0; waited < TURN_CLAIM_WAIT_MS && !stopped && (ctx.isIdle?.() ?? false); waited += 5)
                    await sleep(5);
            }
            return { pendingAck };
        };
        const pumpHumanQueue = async () => {
            while (!stopped && !activeReply && humanQueue.length > 0) {
                const delivery = humanQueue.shift();
                queuedHumanIds.delete(delivery.id);
                await injectOne(delivery);
            }
        };
        const deliverAll = async (deliveries) => {
            const acks = await serially(async () => {
                const pending = [];
                for (const delivery of deliveries) {
                    if (stopped)
                        break;
                    const cached = outcomes.get(deliveryKey(delivery));
                    if (cached) {
                        pending.push(ack(delivery, cached));
                        continue;
                    }
                    if (delivery.source == null || delivery.reply_requested === true) {
                        if (activeReply?.id === delivery.id || queuedHumanIds.has(delivery.id))
                            continue;
                        if (activeReply || humanQueue.length > 0) {
                            humanQueue.push(delivery);
                            queuedHumanIds.add(delivery.id);
                            continue;
                        }
                    }
                    pending.push((await injectOne(delivery)).pendingAck);
                }
                return pending;
            });
            await Promise.all(acks ?? []);
        };
        let turnBusy = null, turnEndedAt = null, turnEndedMs = 0;
        const currentBusy = () => {
            if (turnBusy === false && Date.now() - turnEndedMs < TURN_END_GRACE_MS)
                return false;
            return !(ctx.isIdle?.() ?? true);
        };
        const heartbeat = async () => {
            if (stopped || registrationBlocked)
                return;
            const id = agentId;
            try {
                if (!id) {
                    await register();
                    return;
                }
                const body = { ...identity(), busy: currentBusy(), ttl_seconds: ttlSeconds, subagents: runningSubagents() };
                if (turnEndedAt)
                    body.turn_ended_at = turnEndedAt;
                await api("POST", `/api/agents/${encodeURIComponent(id)}/heartbeat`, agentToken, body);
            }
            catch (error) {
                try {
                    await recoverRegistration(error, id);
                }
                catch (registrationError) {
                    handleRegistrationFailure(registrationError);
                }
            }
        };
        onTurn = busy => {
            if (stopped)
                return;
            turnBusy = busy;
            if (!busy) {
                turnEndedMs = Date.now();
                turnEndedAt = new Date(turnEndedMs).toISOString();
            }
            if (agentId)
                void heartbeat();
        };
        let pollFailures = 0;
        const poll = async () => {
            if (stopped || registrationBlocked)
                return;
            let delay = 250;
            const id = agentId;
            try {
                if (!id)
                    await register();
                if (stopped || !agentId)
                    return;
                const result = await api("GET", `/api/agents/${encodeURIComponent(agentId)}/inbox?wait=${POLL_WAIT_SECONDS}`, agentToken);
                pollFailures = 0;
                await deliverAll(result.deliveries || []);
            }
            catch (error) {
                delay = retryDelay(pollFailures++, error.retryAfterMs);
                try {
                    await recoverRegistration(error, id);
                }
                catch (registrationError) {
                    handleRegistrationFailure(registrationError);
                }
            }
            schedule(poll, delay);
        };
        let registrationAttempts = 0;
        const start = async () => {
            if (stopped || registrationBlocked)
                return;
            try {
                await register();
            }
            catch (error) {
                handleRegistrationFailure(error);
                schedule(start, retryDelay(registrationAttempts++, error.retryAfterMs));
                return;
            }
            if (stopped || !agentId || startedLoops)
                return;
            startedLoops = true;
            timers.add(ctx.setInterval(heartbeat, heartbeatSeconds * 1000));
            schedule(poll, 250);
        };
        await loadAgentRegistry();
        let registrationWait;
        await Promise.race([start(), new Promise(resolve => { registrationWait = setTimeout(resolve, SESSION_START_REGISTRATION_WAIT_MS); })]);
        clearTimeout(registrationWait);
    });
}
