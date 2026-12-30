import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { spawn, spawnSync } from "node:child_process";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { StringDecoder } from "node:string_decoder";
import { createHash, randomBytes } from "node:crypto";
export function launchOptions(input, home = os.homedir()) {
    if (!input || typeof input !== "object" || Array.isArray(input))
        throw new Error("Launch configuration must be an object");
    for (const key of ["cwd", "model", "thinking", "max_time", "session_id", "session_id_new", "parent_session_id", "tools", "max_cost", "env_file"]) {
        if (input[key] !== undefined && (typeof input[key] !== "string" || input[key].includes("\0")))
            throw new Error(`Invalid ${key}`);
    }
    for (const key of ["continue", "yolo"])
        if (input[key] !== undefined && typeof input[key] !== "boolean")
            throw new Error(`Invalid ${key}`);
    if (input.config !== undefined && (!input.config || typeof input.config !== "object" || Array.isArray(input.config)))
        throw new Error("Invalid config");
    const cwd = path.resolve(input.cwd || home);
    const args = ["--mode=rpc", `--cwd=${cwd}`];
    if (input.model)
        args.push(`--model=${input.model}`);
    if (input.thinking)
        args.push(`--thinking=${input.thinking}`);
    if (input.session_id)
        args.push("-r", input.session_id);
    else if (input.continue)
        args.push("-c");
    else {
        if (input.session_id_new)
            args.push("--session-id", input.session_id_new);
        if (input.parent_session_id)
            args.push("--parent-session-id", input.parent_session_id);
    }
    if (input.yolo === true)
        args.push("--auto-approve");
    if (input.tools)
        args.push(`--tools=${input.tools}`);
    if (input.max_cost)
        args.push(`--max-cost=${input.max_cost}`);
    if (cwd === path.resolve(home))
        args.push("--allow-home");
    const duration = input.max_time || "6h";
    const match = /^(\d+)(ms|s|m|h)$/.exec(duration);
    if (!match)
        throw new Error("max_time must use ms, s, m, or h");
    const timeout = Number(match[1]) * { ms: 1, s: 1000, m: 60000, h: 3600000 }[match[2]];
    if (!Number.isSafeInteger(timeout) || timeout < 1000 || timeout > 86400000)
        throw new Error("max_time must be 1 second to 24 hours");
    args.push(`--max-time=${duration}`);
    return { cwd, args, timeout, config: input.config };
}
export function supportsParentSessionId(binary) {
    const probe = spawnSync(binary, ["--parent-session-id", "omp:probe", "--version"], { encoding: "utf8", timeout: 10000, windowsHide: true });
    return `${probe.stdout ?? ""}${probe.stderr ?? ""}`.includes("--parent-session-id requires");
}
export function withoutParentSessionId(args) {
    const i = args.indexOf("--parent-session-id");
    return i < 0 ? args : [...args.slice(0, i), ...args.slice(i + 2)];
}
// Whether `omp --version` there names at least the given version.
function ompAtLeast(binary, wanted) {
    const run = spawnSync(binary, ["--version"], { encoding: "utf8", timeout: 10000, windowsHide: true });
    const have = /^omp\/(\d+)\.(\d+)\.(\d+)/.exec(run.stdout ?? "");
    if (!have)
        throw new HostError("omp_version", `The version of omp on this host cannot be read: \`${binary} --version\` ${run.error?.message || `answered ${JSON.stringify((run.stdout ?? "").slice(0, 100))} with exit ${run.status ?? run.signal}`}.`);
    for (let i = 0; i < 3; i++)
        if (Number(have[i + 1]) !== wanted[i])
            return Number(have[i + 1]) > wanted[i];
    return true;
}
// What omp on this host knows of a session: whether it is saved, and whether a running omp owns it.
function sessionFacts(binary, home, id, ownRunAlive) {
    const facts = { saved: Boolean(findSessionFile(path.join(home, ".omp", "agent", "sessions"), id)) };
    // An older omp takes `session lease` for a prompt, so only one that has the command is asked.
    if (!ownRunAlive && ompAtLeast(binary, [18, 14, 1]))
        facts.held = Boolean(ompJson(binary, ["session", "lease", "--json", "--", id])?.held?.includes(id));
    return facts;
}
function ompJson(binary, args) {
    const run = spawnSync(binary, args, { encoding: "utf8", timeout: 60000, maxBuffer: 64 * 1024 * 1024, windowsHide: true });
    if (run.status !== 0)
        return undefined;
    try {
        return JSON.parse(run.stdout);
    }
    catch {
        return undefined;
    }
}
export function modelInventory(binary, input) {
    const roles = ompJson(binary, ["config", "get", "modelRoles"]);
    const chains = ompJson(binary, ["config", "get", "retry.fallbackChains"]);
    const out = { type: "models", roles: roles && typeof roles === "object" ? roles : {}, fallbackChains: chains && typeof chains === "object" ? chains : {} };
    if (input.catalog === true) {
        const catalog = ompJson(binary, ["models", "--json"]);
        out.models = Array.isArray(catalog?.models) ? catalog.models : [];
    }
    return out;
}
export function modelPolicy(binary) {
    const policy = ompJson(binary, ["models", "--policy", "--json"]);
    return { type: "policy", policy: policy && typeof policy === "object" && "configured" in policy ? policy : null };
}
const SESSION_ID = /^[A-Za-z0-9-]{8,64}$/;
function messageText(content) {
    if (typeof content === "string")
        return content;
    if (!Array.isArray(content))
        return "";
    return content.filter(part => part && part.type === "text" && typeof part.text === "string" && part.text).map(part => part.text).join("\n");
}
export function findSessionFile(base, id) {
    const suffix = `_${id}.jsonl`;
    let entries;
    try {
        entries = fs.readdirSync(base, { withFileTypes: true });
    }
    catch {
        return "";
    }
    for (const entry of entries) {
        const p = path.join(base, entry.name);
        if (entry.isFile() && entry.name.endsWith(suffix))
            return p;
        if (!entry.isDirectory())
            continue;
        let kids;
        try {
            kids = fs.readdirSync(p, { withFileTypes: true });
        }
        catch {
            continue;
        }
        for (const kid of kids)
            if (kid.isFile() && kid.name.endsWith(suffix))
                return path.join(p, kid.name);
    }
    return "";
}
export async function sessionConversation(input, home = os.homedir()) {
    const id = typeof input.session_id === "string" ? input.session_id.trim().replace(/^omp:/i, "").trim() : "";
    if (!SESSION_ID.test(id))
        return { type: "session", found: false, error: "Invalid session_id" };
    const file = findSessionFile(path.join(home, ".omp", "agent", "sessions"), id);
    if (!file)
        return { type: "session", found: false };
    const maxMessages = Math.max(1, Math.min(40, Number(input.max_messages) || 20));
    const maxChars = Math.max(1, Math.min(8000, Number(input.max_chars) || 4000));
    const stat = fs.statSync(file);
    const session = { session_id: "", title: "", mtime: stat.mtime.toISOString().replace(/\.\d{3}Z$/, "Z"), size: stat.size };
    const messages = [];
    let used = 0, firstUser = "";
    const lines = createInterface({ input: fs.createReadStream(file, { encoding: "utf8" }), crlfDelay: Infinity });
    for await (const raw of lines) {
        const line = raw.trim();
        if (!line)
            continue;
        let ev;
        try {
            ev = JSON.parse(line);
        }
        catch {
            continue;
        }
        if (ev.type === "session") {
            if (typeof ev.id === "string")
                session.session_id = ev.id;
            if (typeof ev.cwd === "string")
                session.cwd = ev.cwd;
        }
        else if (ev.type === "title" && typeof ev.title === "string" && ev.title.trim())
            session.title = ev.title.trim();
        else if (ev.type === "model_change" && typeof ev.model === "string" && ev.model) {
            session.model = ev.model;
            if (typeof ev.resolvedModelIsFallback === "boolean")
                session.fallback = ev.resolvedModelIsFallback;
        }
        else if (ev.type === "thinking_level_change" && typeof ev.thinkingLevel === "string")
            session.thinking = ev.thinkingLevel;
        else if (ev.type === "message" && (ev.message?.role === "user" || ev.message?.role === "assistant")) {
            const text = messageText(ev.message.content).trim();
            if (!text)
                continue;
            if (!firstUser && ev.message.role === "user")
                firstUser = text;
            if (messages.length >= maxMessages || used >= maxChars)
                continue;
            const clipped = text.slice(0, maxChars - used);
            messages.push({ role: ev.message.role, text: clipped });
            used += clipped.length;
        }
    }
    if (session.session_id !== id)
        return { type: "session", found: false, error: `Session file header is ${session.session_id || "missing"}, not ${id}` };
    if (!session.title)
        session.title = firstUser.split("\n")[0].slice(0, 80) || id;
    return { type: "session", found: true, session, messages };
}
export function childEnv(env = process.env) {
    return { ...env, OMP_MODEL_POLICY: "enforce", OMP_SUPERVISOR_CHILD: "1" };
}
const HOST_PROTOCOL = 2;
const HOST_ID = /^[A-Za-z0-9_-]{1,80}$/;
const COMMIT_ID = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/;
// An empty core.hooksPath makes git look for hooks in the filesystem root; nothing can exist below /dev/null.
const GIT_SETTINGS = ["-c", "core.hooksPath=/dev/null", "-c", "core.longpaths=true", "-c", "maintenance.auto=false"];
const LFS_POINTERS = ["-c", "filter.lfs.smudge=", "-c", "filter.lfs.process=", "-c", "filter.lfs.required=false"];
const UNFINISHED = { MERGE_HEAD: "merge", CHERRY_PICK_HEAD: "cherry-pick", REVERT_HEAD: "revert", "rebase-merge": "rebase", "rebase-apply": "rebase" };
const EXTRA_REFS = "refs/supervisor-extra/";
const SETUP_REF = `${EXTRA_REFS}setup`;
const MAX_EXTRAS = 50;
const GATEWAY_TOKEN_ENV = "OMP_SUPERVISOR_GATEWAY_TOKEN";
// Under the hub's wait for omp's ready frame, which is held back until the gateway is confirmed.
const GATEWAY_WAIT = 60000;
const HELD_BACK_EXCEPT = /"type"\s*:\s*"(extension_ui_response|set_ask_dialog)"/;
// The extension of a job that reaches models through the hub's gateway. It is written into a file from
// its own source, so it may use nothing but what it is passed.
export function gatewayExtension(pi, { baseUrl, tokenEnv, providers }, confirm) {
    const routed = model => model?.transport === "pi-native" && model.baseUrl === baseUrl;
    const refuse = (provider, id) => {
        throw new Error(`Nothing was sent to ${provider}${id ? ` for ${provider}/${id}` : ""}: the request does not go through the Supervisor's model gateway, which this job routes only ${providers.join(", ")} through.`);
    };
    // omp asks a stream hook only for a request that does not take the gateway, so the hook sends nothing.
    const guard = provider => ({ stream: model => refuse(provider, model?.id), generateImage: async model => refuse(provider, model?.id) });
    for (const provider of providers)
        pi.registerProvider(provider, { baseUrl, apiKey: tokenEnv, transport: "pi-native", ...guard(provider), webSearch: async () => refuse(provider) });
    const guarded = new Set(providers);
    const guardOthers = ctx => {
        for (const model of [...ctx.modelRegistry.getAll(), ...ctx.modelRegistry.getAll("image")])
            if (!guarded.has(model.provider)) {
                guarded.add(model.provider);
                pi.registerProvider(model.provider, guard(model.provider));
            }
    };
    pi.on("session_start", async (_event, ctx) => {
        try {
            guardOthers(ctx);
            // A model chosen before its provider was routed still points at the provider itself.
            const chosen = ctx.model;
            if (chosen && providers.includes(chosen.provider) && !routed(chosen)) {
                const fresh = ctx.modelRegistry.find(chosen.provider, chosen.id);
                if (!routed(fresh) || !await pi.setModel(fresh))
                    throw new Error(`${chosen.provider}/${chosen.id} cannot be routed through the gateway`);
            }
            confirm("routed");
        }
        catch (error) {
            confirm(`failed: ${error.message}`);
        }
    });
    // A provider can be discovered after the session started.
    pi.on("before_agent_start", (_event, ctx) => guardOthers(ctx));
    // An agent can print the token it inherited. It is masked in what tools answer, so that omp neither
    // saves it nor shows it to the model, and in what goes out to the model, which also carries what
    // no tool_result hook sees: the output of a job that finished in the background.
    const scrub = (value, secret, depth) => {
        if (typeof value === "string")
            return value.includes(secret) ? value.replaceAll(secret, "[redacted]") : value;
        if (!value || typeof value !== "object" || ArrayBuffer.isView(value) || depth > 32)
            return value;
        let out;
        for (const key of Object.keys(value)) {
            const clean = scrub(value[key], secret, depth + 1);
            if (clean !== value[key])
                (out ??= Array.isArray(value) ? value.slice() : { ...value })[key] = clean;
        }
        return out ?? value;
    };
    const masked = value => {
        const secret = process.env[tokenEnv];
        return secret ? scrub(value, secret, 0) : value;
    };
    pi.on("tool_result", event => {
        const content = masked(event.content), details = masked(event.details);
        if (content !== event.content || details !== event.details)
            return { content, details };
    });
    pi.on("context", event => {
        const messages = masked(event.messages);
        if (messages !== event.messages)
            return { messages };
    });
    pi.on("before_subagent_spawn", event => {
        const unrouted = pattern => pattern.includes("/") && !providers.includes(pattern.slice(0, pattern.indexOf("/")));
        if (event.patterns.length && event.patterns.every(unrouted))
            return { block: true, reason: `The ${event.agent} agent asks for ${event.patterns.join(", ")}, but this job reaches only ${providers.join(", ")} through the Supervisor's model gateway.` };
    });
}
function gatewayLaunch(value) {
    const strings = list => Array.isArray(list) && list.length > 0 && list.every(item => typeof item === "string" && item && !item.includes("\0"));
    if (!value || !Number.isInteger(value.port) || value.port < 1 || value.port > 65535
        || typeof value.token !== "string" || !/^[A-Za-z0-9_-]+$/.test(value.token) || !strings(value.providers))
        throw new Error("Invalid gateway");
    return value;
}
// What a launch with a gateway writes for omp. The folder is the job's own, so that a later launch or
// removal of the job clears what a killed launcher left.
function launchDir(paths, jobId) {
    return path.join(paths.tmp, `launch-${jobId}`);
}
// The agent's prompt is stored beside the job's records: it is too large for the launch line.
const AGENT_PROMPT_LIMIT = 256 * 1024;
function promptRecord(paths, jobId) {
    return path.join(paths.root, "jobs", `${jobId}.prompt`);
}
// Puts the stored prompt the launch asks for into the launch folder.
function writeAgentPrompt(paths, jobId, agent, dir) {
    let text;
    try {
        text = fs.readFileSync(promptRecord(paths, jobId));
    }
    catch (error) {
        if (error.code !== "ENOENT")
            throw error;
    }
    if (!text || createHash("sha256").update(text).digest("hex") !== agent?.prompt_sha256)
        throw new Error("This host does not hold the agent prompt the launch names");
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    const file = path.join(dir, "agent.md");
    fs.writeFileSync(file, text, { mode: 0o600 });
    return file;
}
function writeGateway(dir, gateway) {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    const config = { baseUrl: `http://127.0.0.1:${gateway.port}`, tokenEnv: GATEWAY_TOKEN_ENV, providers: gateway.providers };
    const confirmed = path.join(dir, "routed");
    const extension = path.join(dir, "gateway.mjs");
    fs.writeFileSync(extension, `import { writeFileSync } from "node:fs";
export default function (pi) {
    (${gatewayExtension.toString()})(pi, ${JSON.stringify(config)}, outcome => writeFileSync(${JSON.stringify(confirmed)}, outcome));
}
`, { mode: 0o600 });
    return { extension, confirmed };
}
class HostError extends Error {
    constructor(code, message) {
        super(message);
        this.code = code;
    }
}
function gitEnv(env = process.env) {
    const clean = Object.fromEntries(Object.entries(env).filter(([key]) => !/^GIT_/i.test(key)));
    return { ...clean, GIT_LFS_SKIP_SMUDGE: "1", GIT_TERMINAL_PROMPT: "0" };
}
function tryGit(args, extraEnv, input) {
    holding?.beat();
    const run = spawnSync("git", [...GIT_SETTINGS, ...args], { env: { ...gitEnv(), ...extraEnv }, input, encoding: "utf8", maxBuffer: 64 * 1024 * 1024, windowsHide: true });
    if (run.error)
        throw new HostError("git_failed", `git cannot run on this host: ${run.error.message}. Install git there and put it on PATH.`);
    return run;
}
function gitFailure(args, run) {
    const command = args.filter(arg => !arg.startsWith("-") && !arg.includes("=")).slice(0, 2).join(" ");
    return `git ${command} failed on the host: ${run.stderr.trim().slice(-2000) || `exit ${run.status ?? run.signal}`}`;
}
function git(args, code = "git_failed", extraEnv, input) {
    const run = tryGit(args, extraEnv, input);
    if (run.status !== 0)
        throw new HostError(code, gitFailure(args, run));
    return run.stdout.trim();
}
function checkId(request, key) {
    const value = request[key];
    if (typeof value !== "string" || !HOST_ID.test(value))
        throw new HostError("invalid_request", `Invalid ${key}: use 1 to 80 letters, digits, '_' or '-'.`);
    return value;
}
function checkCommit(request, key) {
    const value = request[key];
    if (typeof value !== "string" || !COMMIT_ID.test(value))
        throw new HostError("invalid_request", `Invalid ${key}: use a full commit id.`);
    return value;
}
function subdirSegments(subdir = "") {
    if (typeof subdir !== "string" || subdir.includes("\0"))
        throw new HostError("invalid_request", "Invalid subdir");
    const segments = subdir === "" ? [] : subdir.split("/");
    for (const segment of segments)
        if (["", ".", ".."].includes(segment) || segment.toLowerCase() === ".git" || process.platform === "win32" && /[\\:]/.test(segment))
            throw new HostError("invalid_request", "Invalid subdir: use a relative path inside the repository.");
    return segments;
}
function hostPaths(home) {
    const root = path.join(home, ".omp", "supervisor-host");
    return {
        root,
        tmp: path.join(root, "tmp"),
        checkouts: path.join(root, "checkouts"),
        repo: key => path.join(root, "repos", `${key}.git`),
        checkout: job => path.join(root, "checkouts", job),
        marker: job => path.join(root, "jobs", `${job}.json`),
    };
}
function lstat(file) {
    return fs.lstatSync(file, { throwIfNoEntry: false });
}
function removeTree(dir) {
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 10 });
}
function makeTemp(prefix) {
    fs.mkdirSync(path.dirname(prefix), { recursive: true });
    return fs.mkdtempSync(prefix);
}
// Windows scanners, and readers of a shared file, hold it open for a moment.
function retrying(act, giveUp = () => false) {
    for (let attempt = 0;; attempt++) {
        try {
            return act();
        }
        catch (error) {
            if (process.platform !== "win32" || attempt >= 20 || !["EPERM", "EACCES", "EBUSY"].includes(error.code) || giveUp())
                throw error;
            Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
        }
    }
}
// Without overwrite a target that exists ends the wait: another process got there first.
function renameRetrying(from, to, overwrite = false) {
    retrying(() => fs.renameSync(from, to), () => !overwrite && fs.existsSync(to));
}
function readMarker(file) {
    try {
        return JSON.parse(retrying(() => fs.readFileSync(file, "utf8"))) || {};
    }
    catch (error) {
        return error.code === "ENOENT" ? undefined : {};
    }
}
function writeMarker(file, marker) {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const temp = `${file}.${process.pid}.tmp`;
    fs.writeFileSync(temp, `${JSON.stringify(marker)}\n`, { mode: 0o600 });
    renameRetrying(temp, file, true);
}
function symlinksWork(dir) {
    if (process.platform !== "win32")
        return true;
    const probe = path.join(dir, ".symlink-probe");
    try {
        fs.symlinkSync("target", probe);
        fs.unlinkSync(probe);
        return true;
    }
    catch {
        return false;
    }
}
function ensureIdentity(repo) {
    for (const [key, fallback] of [["user.name", "omp supervisor"], ["user.email", "omp-supervisor@localhost"]])
        if (tryGit([...repo, "config", "--get", key]).status !== 0)
            git([...repo, "config", key, fallback]);
}
function configureRepo(repo, symlinks) {
    for (const [key, value] of [["gc.auto", "0"], ["core.autocrlf", "false"], ["core.longpaths", "true"], ["core.symlinks", String(symlinks)], ["commit.gpgsign", "false"]])
        git([...repo, "config", key, value]);
    ensureIdentity(repo);
}
function objectFormat(commit) {
    return commit.length === 64 ? ["--object-format=sha256"] : [];
}
function managedRepo(paths, key, base, jobId) {
    const repo = paths.repo(key);
    if (fs.existsSync(repo))
        return repo;
    const temp = makeTemp(path.join(path.dirname(repo), `.new-${jobId}.`));
    try {
        git(["init", "-q", "--bare", ...objectFormat(base), temp]);
        configureRepo([`--git-dir=${temp}`], symlinksWork(temp));
        try {
            renameRetrying(temp, repo);
        }
        catch (error) {
            if (!fs.existsSync(repo))
                throw error;
        }
    }
    finally {
        removeTree(temp);
    }
    return repo;
}
// A pack that fails halfway stays behind, and gc is off: index it aside and move in only a complete one.
function unbundle(managed, bundle, quarantine) {
    const staged = path.join(quarantine, "pack"), packs = path.join(managed, "objects", "pack");
    fs.mkdirSync(staged, { recursive: true });
    git([`--git-dir=${managed}`, "bundle", "unbundle", bundle], "bundle_invalid", { GIT_OBJECT_DIRECTORY: quarantine, GIT_ALTERNATE_OBJECT_DIRECTORIES: path.join(managed, "objects") });
    // git finds a pack through its index, so the index moves last.
    for (const name of fs.readdirSync(staged).sort((a, b) => a.endsWith(".idx") - b.endsWith(".idx"))) {
        const target = path.join(packs, name);
        if (fs.existsSync(target))
            continue;
        try {
            renameRetrying(path.join(staged, name), target);
        }
        catch (error) {
            if (!fs.existsSync(target))
                throw error;
        }
    }
}
function checkoutRepo(dir, gitDir = path.join(dir, ".git")) {
    return ["-C", dir, `--git-dir=${gitDir}`, `--work-tree=${dir}`];
}
function ensureSubdir(checkout, segments) {
    let current = checkout;
    for (const segment of segments) {
        current = path.join(current, segment);
        const stat = lstat(current);
        if (!stat)
            fs.mkdirSync(current);
        else if (!stat.isDirectory())
            throw new HostError("invalid_request", `${segments.join("/")} is not a folder in the snapshot; start the job from another folder.`);
    }
}
// Puts the snapshot under HEAD, on the job's branch.
function setHead(repo, branch, base) {
    if (branch) {
        git([...repo, "symbolic-ref", "HEAD", `refs/heads/${branch}`]);
        git([...repo, "update-ref", `refs/heads/${branch}`, base]);
    }
    else
        git([...repo, "update-ref", "--no-deref", "HEAD", base]);
}
function makeCheckout(paths, managed, jobId, base, branch, segments) {
    const temp = makeTemp(path.join(paths.checkouts, `.new-${jobId}.`));
    try {
        git(["init", "-q", ...objectFormat(base), temp]);
        fs.writeFileSync(path.join(temp, ".git", "objects", "info", "alternates"), `${path.join(managed, "objects").split(path.sep).join("/")}\n`);
        const repo = checkoutRepo(temp);
        configureRepo(repo, symlinksWork(temp));
        setHead(repo, branch, base);
        git([...LFS_POINTERS, ...repo, "reset", "-q", "--hard"]);
        ensureSubdir(temp, segments);
        const checkout = paths.checkout(jobId);
        try {
            renameRetrying(temp, checkout);
        }
        catch (error) {
            if (!lstat(checkout)?.isDirectory())
                throw error;
        }
    }
    finally {
        removeTree(temp);
    }
}
// The oldest ovnfs this launcher was tried with.
const OVNFS_MINIMUM = [0, 13, 6];
const OVNFS_KEPT_CORE = /^core\.(repositoryformatversion|filemode|bare|logallrefupdates|symlinks|ignorecase|precomposeunicode|checkstat|trustctime|untrackedcache|fsmonitor)$/;
function runOvnfs(binary, args, timeout = 60000) {
    return spawnSync(binary, args, { env: gitEnv(), encoding: "utf8", timeout, maxBuffer: 16 * 1024 * 1024, windowsHide: true });
}
function ovnfs(binary, args, timeout) {
    const run = runOvnfs(binary, args, timeout);
    if (run.status !== 0) {
        const failure = new HostError("ovnfs", `ovnfs ${args.find(arg => !arg.startsWith("-"))} failed on the host: ${run.error?.message || run.stderr.trim().slice(-500) || `exit ${run.status ?? run.signal}`}`);
        failure.unanswered = run.error?.code === "ETIMEDOUT";
        throw failure;
    }
    return run.stdout;
}
// A non-interactive ssh login often lacks the folders ovnfs is installed in.
function ovnfsBinary(home) {
    for (const binary of ["ovnfs", path.join(home, ".local", "bin", "ovnfs"), path.join(home, "go", "bin", "ovnfs")]) {
        const run = runOvnfs(binary, ["version"]);
        if (run.error?.code === "ENOENT")
            continue;
        const version = /\bv(\d+)\.(\d+)\.(\d+)/.exec(run.stdout ?? "");
        if (run.status !== 0 || !version)
            throw new HostError("ovnfs", `\`${binary} version\` failed on the host.`);
        for (let i = 0; i < 3; i++) {
            if (Number(version[i + 1]) > OVNFS_MINIMUM[i])
                break;
            if (Number(version[i + 1]) < OVNFS_MINIMUM[i])
                throw new HostError("ovnfs", `The host's ovnfs ${version[0]} is older than v${OVNFS_MINIMUM.join(".")}; run \`ovnfs update\` there.`);
        }
        return binary;
    }
    throw new HostError("ovnfs", "ovnfs is not installed on the host.");
}
function ovnfsList(binary) {
    let listed;
    try {
        listed = JSON.parse(ovnfs(binary, ["--json", "ls"]));
    }
    catch (error) {
        if (error instanceof HostError)
            throw error;
        throw new HostError("ovnfs", "`ovnfs --json ls` answered something else than JSON on the host.");
    }
    return listed.checkouts ?? [];
}
function within(dir, file) {
    const relative = path.relative(dir, file);
    return relative === "" || !relative.startsWith(`..${path.sep}`) && relative !== ".." && !path.isAbsolute(relative);
}
// The host's own copy, once it is a checkout of the same repository as the snapshot. Nothing here writes to it;
// ovnfs keeps its own remotes for the checkouts of a folder there, unless git_remotes is off.
function ownCopy(folder, home, managed, base) {
    const resolved = /^~[\\/]/.test(folder) ? path.join(home, folder.slice(2)) : folder;
    if (!path.isAbsolute(resolved) || !fs.statSync(resolved, { throwIfNoEntry: false })?.isDirectory())
        throw new HostError("ovnfs", `The host's own copy ${folder} does not exist there.`);
    const copy = fs.realpathSync.native(resolved);
    const top = tryGit(["-C", copy, "rev-parse", "--show-toplevel"]);
    if (top.status !== 0 || path.relative(fs.realpathSync.native(top.stdout.trim()), copy) !== "")
        throw new HostError("ovnfs", `The host's own copy ${folder} is not the top of a git checkout.`);
    if (tryGit(["-C", copy, "config", "--get", "ovnfs.checkout"]).status === 0)
        throw new HostError("ovnfs", `The host's own copy ${folder} is itself an ovnfs checkout; name the folder it was opened on.`);
    const gitDir = `--git-dir=${managed}`;
    const history = [git([gitDir, "rev-list", "--max-count=1000", base]), git([gitDir, "rev-list", "--max-parents=0", base])].join("\n");
    // A partial clone would otherwise fetch what it is asked about.
    const found = git(["-C", copy, "cat-file", "--batch-check"], "git_failed", { GIT_NO_LAZY_FETCH: "1" }, `${history}\n`);
    if (!/^[0-9a-f]+ commit /m.test(found))
        throw new HostError("ovnfs", `The host's own copy ${folder} shares no commit with the snapshot: it is another repository.`);
    return copy;
}
// Ignored files that stayed from the host's own copy and are not part of a folder the snapshot ignores whole.
function ignoredFiles(repo) {
    const list = extra => git([...repo, "ls-files", "-z", "--others", "--ignored", "--exclude-standard", ...extra]).split("\0").filter(Boolean);
    const files = [];
    for (const entry of list(["--directory"])) {
        if (!entry.endsWith("/"))
            files.push(entry);
        // git also folds a folder that only happens to hold ignored files.
        else if (tryGit([...repo, "check-ignore", "-q", "--no-index", entry]).status !== 0)
            files.push(...list(["--", `:(literal)${entry}`]));
    }
    return files;
}
// Turns a fresh ovnfs checkout of the host's copy into the job's checkout, as a git checkout would be.
function fillOvnfsCheckout(dir, gitDir, copy, managed, base, branch, segments) {
    // With ovnfs' git_hooks this is a link into the copy, so hooks installed here would land there.
    if (lstat(path.join(gitDir, "hooks"))?.isSymbolicLink())
        fs.unlinkSync(path.join(gitDir, "hooks"));
    // A linked worktree below the copy has a .git file that still leads into the copy's repository.
    for (const line of git(["-C", copy, "worktree", "list", "--porcelain"]).split("\n")) {
        if (!line.startsWith("worktree "))
            continue;
        const relative = path.relative(copy, path.resolve(line.slice(9)));
        if (relative && within(copy, path.join(copy, relative)))
            removeTree(path.join(dir, relative));
    }
    // The copy's config, refs and excludes are not the job's.
    const config = path.join(gitDir, "config");
    const keys = git(["config", "--file", config, "--name-only", "-z", "--list"]).split("\0").filter(Boolean);
    const sections = new Set();
    for (const key of new Set(keys)) {
        const section = key.slice(0, key.lastIndexOf("."));
        if (section === "core") {
            if (!OVNFS_KEPT_CORE.test(key))
                git(["config", "--file", config, "--unset-all", key]);
        }
        else if (section !== "extensions" && section !== "ovnfs")
            sections.add(section);
    }
    for (const section of sections)
        git(["config", "--file", config, "--remove-section", section]);
    for (const file of ["info/exclude", "info/attributes", "logs", "ORIG_HEAD", "FETCH_HEAD"])
        removeTree(path.join(gitDir, file));
    fs.appendFileSync(path.join(gitDir, "objects", "info", "alternates"), `${path.join(managed, "objects").split(path.sep).join("/")}\n`);
    const repo = checkoutRepo(dir, gitDir);
    // Without no-deref a symbolic ref such as origin/HEAD would delete its target a second time.
    const refs = git([...repo, "for-each-ref", "--format=option no-deref%0adelete %(refname)"]);
    if (refs)
        git([...repo, "update-ref", "--stdin"], "git_failed", undefined, `${refs}\n`);
    configureRepo(repo, symlinksWork(dir));
    setHead(repo, branch, base);
    git([...LFS_POINTERS, ...repo, "reset", "-q", "--hard"]);
    git([...repo, "clean", "-q", "-f", "-f", "-d"]);
    ensureSubdir(dir, segments);
    return ignoredFiles(repo);
}
function ovnfsName(hubId, jobId) {
    return `sup-${jobId.toLowerCase().slice(0, 30)}-${createHash("sha256").update(`${hubId}/${jobId}`).digest("hex").slice(0, 10)}`;
}
// Removes the job's ovnfs checkout, and only that one: the name alone could be another's.
function removeOvnfsCheckout(home, record) {
    const binary = ovnfsBinary(home);
    const listed = ovnfsList(binary).find(checkout => checkout.name === record.name);
    // Without an id the checkout was opened by a request that did not finish.
    if (listed && (record.id ? listed.id === record.id : listed.source === record.copy))
        ovnfs(binary, ["rm", record.name, "--if-id", listed.id, "--force"]);
}
function openOvnfsCheckout(paths, home, folder, managed, marker, branch, segments) {
    const binary = ovnfsBinary(home);
    const copy = ownCopy(folder, home, managed, marker.base);
    const name = ovnfsName(marker.hub_id, marker.job_id);
    const record = { name, copy };
    writeMarker(paths.marker(marker.job_id), { ...marker, kind: "ovnfs", ovnfs: record, building: true });
    try {
        // --rev writes the committed bytes: without it the files stay as the copy's settings converted them.
        const { id, path: dir } = JSON.parse(ovnfs(binary, ["--json", "new", "--name", name, "--rev", "HEAD", copy], 600000)).checkout;
        record.id = id;
        const gitFile = /^gitdir: (.*)$/m.exec(readOptional(path.join(dir, ".git")))?.[1];
        const gitDir = gitFile && path.resolve(dir, gitFile);
        // Everything below writes into this git directory, so it must not be one of the copy's.
        if (!gitDir || within(copy, fs.realpathSync.native(gitDir)))
            throw new HostError("ovnfs", `ovnfs gave the checkout of ${folder} no git directory of its own.`);
        record.git_dir = gitDir;
        record.path = dir;
        const ignored = fillOvnfsCheckout(dir, gitDir, copy, managed, marker.base, branch, segments);
        const warnings = [];
        if (ignored.length) {
            const named = ignored.slice(0, 10).map(file => file.replace(/[\p{Cc}\p{Cf}\u2028\u2029]+/gu, " "));
            if (ignored.length > named.length)
                named.push(`and ${ignored.length - named.length} more`);
            warnings.push(`The job's checkout has ignored files of the host's own copy ${folder}: ${named.join(", ")}.`);
        }
        const done = { ...marker, kind: "ovnfs", ovnfs: record, warnings };
        writeMarker(paths.marker(marker.job_id), done);
        return done;
    }
    catch (error) {
        let left = error.unanswered;
        try {
            removeOvnfsCheckout(home, record);
        }
        catch (failure) {
            left = true;
            process.stderr.write(`The ovnfs checkout ${name} was not removed: ${failure.message}\n`);
        }
        // The daemon may still finish a request it did not answer, so the removal of the job looks again.
        if (!record.id || left)
            marker.leftover = record;
        if (left)
            error.message += ` The ovnfs checkout ${name} may still be on the host; it is removed with the job.`;
        writeMarker(paths.marker(marker.job_id), marker);
        throw error;
    }
}
// Where the checkout of a job is, and where its git directory has to be.
function checkoutOf(paths, home, jobId, marker) {
    if (marker?.kind !== "ovnfs") {
        const dir = paths.checkout(jobId);
        return { dir, gitDir: path.join(dir, ".git"), present: lstat(dir) };
    }
    const { name, id, git_dir: gitDir } = marker.ovnfs;
    // Listing also starts the daemon, which a restart of the host stops and without which nothing is mounted.
    const listed = ovnfsList(ovnfsBinary(home)).find(checkout => checkout.name === name && checkout.id === id);
    const dir = listed?.path ?? marker.ovnfs.path;
    return { dir, gitDir, present: listed && lstat(dir) };
}
// The git directory is the one this launcher made or recorded, not one the agent put in its place.
function ownGitDir(marker, { dir, gitDir }) {
    if (marker.kind !== "ovnfs")
        return Boolean(lstat(gitDir)?.isDirectory());
    return lstat(path.join(dir, ".git"))?.isFile() === true && /^gitdir: (.*)$/m.exec(readOptional(path.join(dir, ".git")))?.[1] === gitDir
        && Boolean(lstat(gitDir)?.isDirectory());
}
function receiveCheckout(paths, home, request, bundle, bundleBytes) {
    const repoKey = checkId(request, "repo_key"), jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    const base = checkCommit(request, "base");
    const segments = subdirSegments(request.subdir);
    const branch = request.branch || "";
    if (typeof branch !== "string" || branch && tryGit(["check-ref-format", `refs/heads/${branch}`]).status !== 0)
        throw new HostError("invalid_request", "Invalid branch name");
    const folder = request.host_copy ?? "";
    if (typeof folder !== "string" || folder.includes("\0"))
        throw new HostError("invalid_request", "Invalid host_copy");
    const checkout = paths.checkout(jobId), markerFile = paths.marker(jobId);
    const expected = { hub_id: hubId, job_id: jobId, repo_key: repoKey, base };
    let existing = readMarker(markerFile);
    if (existing && (existing.hub_id !== hubId || existing.repo_key !== repoKey || existing.base !== base))
        throw new HostError("job_exists", `This host already has job ${jobId} from another hub, repository or snapshot. Start a new job.`);
    notRemoving(existing, jobId);
    const present = lstat(checkout);
    if (present && (!existing || existing.kind === "ovnfs" || !present.isDirectory()))
        throw new HostError("not_owned", `${checkout} exists and is not this job's checkout. Move it away, then start the job again.`);
    const symlinks = symlinksWork(paths.tmp);
    const reply = (kind, dir, warnings = []) => ({
        type: "sync_receive", checkout: dir, cwd: path.join(dir, ...segments), kind,
        warnings: [...warnings, ...symlinks ? [] : ["This host cannot create symlinks, so they are plain files in the checkout. Turn on Developer Mode there to keep them."]],
    });
    if (present) {
        ensureSubdir(checkout, segments);
        return reply("git", checkout, existing.warnings);
    }
    if (existing?.kind === "ovnfs") {
        if (!existing.building) {
            const made = checkoutOf(paths, home, jobId, existing);
            if (made.present) {
                ensureSubdir(made.dir, segments);
                return reply("ovnfs", made.dir, existing.warnings);
            }
        }
        removeOvnfsCheckout(home, existing.ovnfs);
        const { kind, ovnfs, building, warnings, ...plain } = existing;
        existing = plain;
    }
    const marker = existing || { ...expected, created: new Date().toISOString() };
    writeMarker(markerFile, marker);
    const jobRef = `refs/jobs/${jobId}/base`;
    let made;
    try {
        const managed = managedRepo(paths, repoKey, base, jobId);
        const gitDir = `--git-dir=${managed}`;
        if (bundleBytes > 0)
            unbundle(managed, bundle, path.join(path.dirname(bundle), "objects"));
        if (tryGit([gitDir, "cat-file", "-e", `${base}^{commit}`]).status !== 0)
            throw new HostError(bundleBytes > 0 ? "bundle_invalid" : "base_missing", `The host does not have the snapshot ${base}. Start the job again so the snapshot is sent.`);
        git([gitDir, "update-ref", jobRef, base]);
        let warnings = [];
        if (folder) {
            try {
                made = openOvnfsCheckout(paths, home, folder, managed, marker, branch, segments);
            }
            catch (error) {
                warnings = [`ovnfs was not used, the job runs in a git checkout. ${error.message}`];
            }
        }
        if (!made) {
            makeCheckout(paths, managed, jobId, base, branch, segments);
            // A concurrent request for this job that failed may have removed the marker.
            writeMarker(markerFile, { ...marker, warnings });
            return reply("git", checkout, warnings);
        }
    }
    catch (error) {
        if (!existing && !lstat(checkout) && !marker.leftover) {
            if (fs.existsSync(paths.repo(repoKey)))
                tryGit([`--git-dir=${paths.repo(repoKey)}`, "update-ref", "-d", jobRef]);
            fs.rmSync(markerFile, { force: true });
        }
        throw error;
    }
    return reply("ovnfs", made.ovnfs.path, made.warnings);
}
function readOptional(file) {
    try {
        return fs.readFileSync(file, "utf8");
    }
    catch (error) {
        if (error.code === "ENOENT")
            return "";
        throw error;
    }
}
// The worktrees the agent added to the checkout; the first entry is the checkout itself.
function addedWorktrees(repo) {
    return git([...repo, "worktree", "list", "--porcelain"]).split("\n\n").slice(1)
        .map(entry => ({ dir: /^worktree (.*)$/m.exec(entry)[1], head: /^HEAD (.*)$/m.exec(entry)?.[1] ?? "" }));
}
// The newest-first tips of what the checkout's refs, stashes and worktrees hold that neither the result
// nor the snapshot reaches.
function extraCommits(repo, gitDir, worktrees, commit, base, setup) {
    const refs = git([...repo, "for-each-ref", "--format=%(objectname) %(refname)"]).split("\n").filter(Boolean)
        .map(line => line.split(" ")).filter(([, name]) => !name.startsWith(EXTRA_REFS));
    const candidates = [...refs.map(([id]) => id), ...worktrees.map(({ head }) => head)];
    if (refs.some(([, name]) => name === "refs/stash"))
        candidates.push(...git([...repo, "log", "-g", "--no-show-signature", "--format=%H", "refs/stash"]).split("\n"));
    const added = path.join(gitDir, "worktrees");
    for (const own of [gitDir, ...(fs.existsSync(added) ? fs.readdirSync(added).map(name => path.join(added, name)) : [])])
        for (const file of ["rebase-merge/autostash", "rebase-apply/autostash", "MERGE_AUTOSTASH"])
            candidates.push(readOptional(path.join(own, file)).trim());
    const revisions = [...new Set(candidates)].filter(id => COMMIT_ID.test(id) && !/^0+$/.test(id));
    const input = [...revisions, `^${commit}`, `^${base}`, ...setup ? [`^${setup}`] : [], ""].join("\n");
    const unreached = git([...repo, "log", "--no-show-signature", "--ignore-missing", "--date-order", "--format=%H%x00%P%x00%s", "--stdin"], "git_failed", undefined, input)
        .split("\n").filter(Boolean).map(line => line.split("\0"));
    const reached = new Set(unreached.flatMap(([, parents]) => parents.split(" ")));
    return unreached.filter(([id]) => !reached.has(id)).map(([id, , subject]) => ({ id, subject }));
}
function extraWarning(found, checkout) {
    const kept = Math.min(found.length, MAX_EXTRAS), named = Math.min(kept, 10);
    const list = found.slice(0, named).map(({ id, subject }, i) => `extra/${i + 1} ${id.slice(0, 8)} ${subject.replace(/[\p{Cc}\p{Cf}\u2028\u2029]+/gu, " ").slice(0, 100)}`);
    if (kept > named)
        list.push(`and ${kept - named} more`);
    const dropped = found.length > kept ? ` Only the newest ${kept} were brought back; the others are only in ${checkout}.` : "";
    return `Commits or stashes of the agent that the result does not reach: ${found.length}. They are kept as extra refs of this job: ${list.join("; ")}.${dropped}`;
}
// What a setup that passed left becomes a commit of its own before omp starts, so that only what comes
// after it counts as the job's work.
function commitSetup(paths, home, jobId) {
    const marker = readMarker(paths.marker(jobId));
    const { dir, gitDir } = checkoutOf(paths, home, jobId, marker);
    const repo = checkoutRepo(dir, gitDir);
    const add = tryGit([...repo, "add", "-A", "--ignore-errors"]);
    if (add.status !== 0 && add.status !== 1)
        throw new HostError("git_failed", gitFailure([...repo, "add"], add));
    if (git([...repo, "write-tree"]) !== git([...repo, "rev-parse", "HEAD^{tree}"])) {
        ensureIdentity(repo);
        git([...repo, "commit", "-q", "--no-verify", "--no-gpg-sign", "-m", `Setup of ${jobId}`]);
    }
    const head = git([...repo, "rev-parse", "HEAD"]);
    const { setup: _, ...plain } = marker;
    writeMarker(paths.marker(jobId), head === marker.base ? plain : { ...plain, setup: head });
}
// Returns the collect header; a bundle is written to bundleFile when bytes is above 0.
function collectCheckout(paths, home, request, bundleFile) {
    const repoKey = checkId(request, "repo_key"), jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    const base = checkCommit(request, "base");
    const marker = readMarker(paths.marker(jobId));
    if (!marker || marker.hub_id !== hubId || marker.repo_key !== repoKey || marker.base !== base)
        throw new HostError("unknown_checkout", `This host has no checkout of job ${jobId} from this hub for that snapshot.`);
    notRemoving(marker, jobId);
    const where = checkoutOf(paths, home, jobId, marker), { dir: checkout, gitDir } = where;
    const broken = () => new HostError("checkout_broken", `The checkout ${checkout} has no readable git repository or HEAD. Recover the files from that folder on the host.`);
    if (!where.present?.isDirectory() || !ownGitDir(marker, where))
        throw broken();
    const repo = checkoutRepo(checkout, gitDir);
    removeLocks(repo, gitDir);
    if (tryGit([...repo, "rev-parse", "-q", "--verify", "HEAD^{commit}"]).status !== 0)
        throw broken();
    const setup = marker.setup ?? "";
    const warnings = [];
    const unfinished = new Set(Object.keys(UNFINISHED).filter(name => fs.existsSync(path.join(gitDir, name)))
        .map(name => name === "rebase-apply" && fs.existsSync(path.join(gitDir, name, "applying")) ? "git am" : UNFINISHED[name]));
    if (git([...repo, "ls-files", "-u"]))
        unfinished.add("conflict resolution");
    if (unfinished.size)
        warnings.push(`The agent left an unfinished ${[...unfinished].join(" and ")}: the files were committed as they are, conflict markers included. Check them before using the result.`);
    // Work that stays in the checkout however often it is collected, so the checkout has to stay.
    let onlyHere = false;
    const addArgs = [...repo, "add", "-A", "--ignore-errors"];
    // git only warns about a folder it cannot read, in the host's language unless told otherwise.
    const unread = run => /could not open directory/.test(run.stderr);
    const add = tryGit(addArgs, { LC_ALL: "C" });
    if (add.status === 1 || add.status === 0 && unread(add)) {
        onlyHere = true;
        warnings.push(`Some files could not be committed and are only in ${checkout}: ${add.stderr.trim().slice(-1000)}`);
    }
    else if (add.status !== 0)
        throw new HostError("git_failed", gitFailure(addArgs, add));
    if (onlyHere)
        unfinished.add("commit of files that could not be added");
    for (const line of git([...repo, "diff-index", "--cached", "--no-renames", "HEAD"]).split("\n"))
        if (/^:(?!160000)\d{6} 160000 /.test(line))
            warnings.push(`${line.slice(line.indexOf("\t") + 1)} is a git repository of its own: only its commit id is in the result. Its files are in ${checkout}.`);
    // A stopped rebase has HEAD part way through the replay: the tip from before it becomes a second parent,
    // so that the commits not replayed yet stay in the result. git am has no such file and loses none.
    const tipFile = ["rebase-merge", "rebase-apply"].map(dir => path.join(gitDir, dir, "orig-head")).find(file => fs.existsSync(file));
    const tip = tipFile ? fs.readFileSync(tipFile, "utf8").trim() : "";
    const holds = (commit, ancestor) => tryGit([...repo, "merge-base", "--is-ancestor", ancestor, commit]).status === 0;
    if (tip && !holds("HEAD", tip)) {
        fs.appendFileSync(path.join(gitDir, "MERGE_HEAD"), `${tip}\n`);
        // Otherwise git commit drops HEAD as a parent when the tip already builds on it.
        fs.writeFileSync(path.join(gitDir, "MERGE_MODE"), "no-ff");
    }
    // git commit would put a merge's autostash back into the files after committing them. As a stash it
    // stays apart from the result, and a later collection finds it again.
    const autostashFile = path.join(gitDir, "MERGE_AUTOSTASH");
    const autostash = readOptional(autostashFile).trim();
    if (autostash) {
        ensureIdentity(repo);
        git([...repo, "stash", "store", "-m", "autostash of an unfinished merge", autostash]);
        fs.rmSync(autostashFile);
    }
    const committed = fs.existsSync(path.join(gitDir, "MERGE_HEAD")) || git([...repo, "write-tree"]) !== git([...repo, "rev-parse", "HEAD^{tree}"]);
    if (committed) {
        ensureIdentity(repo);
        git([...repo, "commit", "-q", "--no-verify", "--no-gpg-sign", "--allow-empty", "-m", `Uncommitted work of ${jobId}`]);
    }
    const commit = git([...repo, "rev-parse", "HEAD"]);
    const changed = git([...repo, "rev-parse", "HEAD^{tree}"]) !== git([...repo, "rev-parse", `${setup || base}^{tree}`])
        || Boolean(tip) && !holds(setup || base, tip);
    const worktrees = addedWorktrees(repo);
    for (const { dir } of worktrees) {
        if (!lstat(dir))
            continue;
        const status = tryGit(["-C", dir, "status", "--porcelain", "--untracked-files=normal"], { LC_ALL: "C" });
        if (status.status !== 0 || status.stdout || unread(status)) {
            onlyHere = true;
            warnings.push(`The worktree ${dir.replace(/[\p{Cc}\p{Cf}\u2028\u2029]+/gu, " ")} that the agent added has uncommitted files: they are not in the result and are only there.`);
        }
    }
    // A repository inside the checkout, a submodule or one of its own, may hold work only it has.
    for (const entry of git([...repo, "ls-files", "-s", "-z"]).split("\0"))
        if (entry.startsWith("160000 ") && lstat(path.join(checkout, entry.slice(entry.indexOf("\t") + 1), ".git")))
            onlyHere = true;
    const found = extraCommits(repo, gitDir, worktrees, commit, base, setup);
    // Commits that add up to nothing are no result, and nothing else would bring them back.
    if (!changed && git([...repo, "rev-list", "--count", commit, `^${base}`, ...setup ? [`^${setup}`] : []]) !== "0")
        found.unshift({ id: commit, subject: git([...repo, "log", "-1", "--no-show-signature", "--format=%s", commit]) });
    const extras = found.slice(0, MAX_EXTRAS).map(({ id }) => id);
    if (found.length)
        warnings.push(extraWarning(found, checkout));
    if (found.length > MAX_EXTRAS)
        onlyHere = true;
    const refs = extras.map((_, i) => `${EXTRA_REFS}${i + 1}`);
    // After a reset to an ancestor of the snapshot the hub already has HEAD, and git refuses an empty bundle.
    const wanted = changed && git([...repo, "rev-list", "--count", "HEAD", `^${base}`]) !== "0" ? ["HEAD"] : [];
    wanted.push(...refs);
    // The hub merges from the setup commit, which the result need not hold after a reset.
    const own = changed && setup ? [SETUP_REF] : [];
    wanted.push(...own);
    let bytes = 0;
    if (wanted.length) {
        try {
            refs.forEach((ref, i) => git([...repo, "update-ref", ref, extras[i]]));
            own.forEach(ref => git([...repo, "update-ref", ref, setup]));
            git([...repo, "bundle", "create", bundleFile, ...wanted, `^${base}`]);
        }
        finally {
            for (const ref of [...refs, ...own])
                tryGit([...repo, "update-ref", "-d", ref]);
        }
        bytes = fs.statSync(bundleFile).size;
    }
    return { type: "sync_collect", commit, setup_base: setup, committed_leftovers: committed, changed, extras, bytes, warnings, only_here: onlyHere, unfinished: [...unfinished] };
}
// Puts the checkout on a commit the hub made of the start branch's tip and the job's change, for the
// author to repair. What it held stays reachable: its HEAD is in the new commit's history.
function setCheckout(paths, home, request, bundle, bundleBytes) {
    const repoKey = checkId(request, "repo_key"), jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    const base = checkCommit(request, "base"), commit = checkCommit(request, "commit");
    const segments = subdirSegments(request.subdir);
    const marker = readMarker(paths.marker(jobId));
    if (!marker || marker.hub_id !== hubId || marker.repo_key !== repoKey || marker.base !== base)
        throw new HostError("unknown_checkout", `This host has no checkout of job ${jobId} from this hub for that snapshot.`);
    notRemoving(marker, jobId);
    const where = checkoutOf(paths, home, jobId, marker), { dir: checkout, gitDir } = where;
    const broken = () => new HostError("checkout_broken", `The checkout ${checkout} has no readable git repository or HEAD.`);
    const managed = paths.repo(repoKey), managedDir = `--git-dir=${managed}`;
    if (!where.present?.isDirectory() || !ownGitDir(marker, where) || !fs.existsSync(managed))
        throw broken();
    if (bundleBytes > 0)
        unbundle(managed, bundle, path.join(path.dirname(bundle), "objects"));
    if (tryGit([managedDir, "cat-file", "-e", `${commit}^{commit}`]).status !== 0)
        throw new HostError("base_missing", `The host does not have the commit ${commit}.`);
    const repo = checkoutRepo(checkout, gitDir);
    removeLocks(repo, gitDir);
    const read = tryGit([...repo, "rev-parse", "-q", "--verify", "HEAD^{commit}"]);
    if (read.status !== 0)
        throw broken();
    const head = read.stdout.trim();
    if (head !== commit) {
        // What the last call put there holds nothing of the agent's.
        const last = `refs/jobs/${jobId}/set`;
        if (tryGit([...repo, "merge-base", "--is-ancestor", head, commit]).status !== 0
            && tryGit([managedDir, "rev-parse", "-q", "--verify", last]).stdout.trim() !== head)
            throw new HostError("checkout_moved", `The checkout ${checkout} has commits that the job's result does not hold, so it was left as it is.`);
        if (git([...repo, "status", "--porcelain", "--untracked-files=no", "--ignore-submodules=dirty"])) {
            // HEAD below the last commit set here means that the git that was to move it there did not finish.
            const set = tryGit([managedDir, "rev-parse", "-q", "--verify", last]).stdout.trim();
            const cutOff = set && tryGit([...repo, "merge-base", "--is-ancestor", set, head]).status !== 0;
            throw new HostError("checkout_moved", `The checkout ${checkout} has uncommitted changes${cutOff ? ", which an earlier request to set it left when it was cut off" : ""}, so it was left as it is.`);
        }
        git([managedDir, "update-ref", last, commit]);
        const branch = tryGit([...repo, "symbolic-ref", "-q", "HEAD"]).stdout.trim();
        const onto = branch.startsWith("refs/heads/") ? ["-B", branch.slice("refs/heads/".length)] : ["--detach"];
        git([...LFS_POINTERS, ...repo, "checkout", "-q", "--no-overwrite-ignore", ...onto, commit], "cannot_set");
    }
    ensureSubdir(checkout, segments);
    return { type: "sync_set", commit };
}
// The request holds the checkout and whatever held it before is stopped, so a lock left has no owner.
function removeLocks(repo, gitDir) {
    const locks = ["index.lock", "HEAD.lock"];
    const current = tryGit([...repo, "symbolic-ref", "-q", "HEAD"]).stdout.trim();
    if (current.startsWith("refs/heads/"))
        locks.push(`${current}.lock`);
    for (const lock of locks)
        fs.rmSync(path.join(gitDir, lock), { force: true });
}
// The checkout's id, once its marker says it belongs to the hub that asks.
function ownedJob(paths, request) {
    const jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    if (readMarker(paths.marker(jobId))?.hub_id !== hubId)
        throw new HostError("unknown_checkout", `This host has no checkout of job ${jobId} from this hub.`);
    return jobId;
}
// The bytes of the files below dir; links are counted, not followed.
function treeBytes(dir) {
    let total = 0;
    const left = [dir];
    while (left.length) {
        const current = left.pop();
        let names;
        try {
            names = fs.readdirSync(current);
        }
        catch {
            continue;
        }
        for (const name of names) {
            const file = path.join(current, name), stat = lstat(file);
            if (stat?.isDirectory())
                left.push(file);
            else
                total += stat?.size ?? 0;
        }
    }
    return total;
}
// The markers of this host's checkouts; the other records beside them have a dot in their name.
function markers(paths) {
    let names;
    try {
        names = fs.readdirSync(path.join(paths.root, "jobs"));
    }
    catch (error) {
        if (error.code === "ENOENT")
            return [];
        throw error;
    }
    return names.filter(name => name.endsWith(".json") && HOST_ID.test(name.slice(0, -5)))
        .map(name => ({ jobId: name.slice(0, -5), marker: readMarker(paths.marker(name.slice(0, -5))) }));
}
function listCheckouts(paths, request) {
    const hubId = checkId(request, "hub_id");
    let listed;
    const processes = () => listed ??= process.platform === "win32" ? processRows() : processTable();
    const checkouts = markers(paths).filter(({ marker }) => marker?.hub_id === hubId).map(({ jobId, marker }) => {
        const row = {
            job_id: jobId, repo_key: marker.repo_key, created: marker.created, kind: marker.kind ?? "git",
            running: ownerAlive(lastOwner(paths, jobId).owner, processes),
        };
        if (request.sizes !== false) {
            const checkout = marker.removing ? path.join(paths.checkouts, marker.removing) : paths.checkout(jobId);
            // An ovnfs checkout is elsewhere and shares its files with the host's copy, so it is not measured.
            row.bytes = marker.kind === "ovnfs" ? null : lstat(checkout)?.isDirectory() ? treeBytes(checkout) : 0;
        }
        return row;
    });
    return { type: "sync_list", checkouts };
}
function notRemoving(marker, jobId) {
    if (marker?.removing)
        throw new HostError("checkout_removed", `The removal of the checkout of job ${jobId} has begun on this host.`);
}
// Removes the entries of dir that start with one of the prefixes.
function removeEntries(dir, ...prefixes) {
    let names;
    try {
        names = fs.readdirSync(dir);
    }
    catch (error) {
        if (error.code === "ENOENT")
            return;
        throw error;
    }
    for (const name of names)
        if (prefixes.some(prefix => name.startsWith(prefix)))
            removeTree(path.join(dir, name));
}
async function removeCheckout(paths, home, request) {
    const jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    const markerFile = paths.marker(jobId), checkout = paths.checkout(jobId);
    const known = () => ({ marker: readMarker(markerFile), present: lstat(checkout) });
    // A transfer that has not written its marker yet holds the checkout already.
    const { owner } = lastOwner(paths, jobId);
    let { marker, present } = known();
    if (!marker && !present && (!owner || owner.released))
        return { type: "sync_remove", removed: false };
    if (marker ? marker.hub_id !== hubId : owner?.hub_id !== hubId)
        throw new HostError("not_owned", `Job ${jobId} on this host does not belong to this hub, so nothing was removed.`);
    await takeCheckout(paths, jobId, "remove", { hub_id: hubId }, { stops: ["receive"], keep: ["run", "exec"] });
    ({ marker, present } = known());
    if (present && !present.isDirectory())
        throw new HostError("not_owned", `${checkout} is not a folder, so nothing was removed. Check it and delete it by hand.`);
    if (present && !marker)
        throw new HostError("not_owned", `${checkout} has no record of this hub, so nothing was removed.`);
    // The folder moves aside first, so that no half-removed checkout is ever taken for the job's work.
    const begun = marker && !marker.removing;
    if (begun) {
        marker.removing = `.gone-${jobId}.${randomBytes(4).toString("hex")}`;
        writeMarker(markerFile, marker);
    }
    if (present) {
        const gone = path.join(paths.checkouts, marker.removing);
        try {
            renameRetrying(checkout, lstat(gone) ? `${gone}.again` : gone);
        }
        catch (error) {
            // Windows renames no folder that a process works in.
            if (begun) {
                delete marker.removing;
                writeMarker(markerFile, marker);
            }
            throw new HostError("busy", `The checkout of job ${jobId} cannot be moved aside, so nothing was removed: ${error.message}`);
        }
    }
    if (marker?.kind === "ovnfs")
        removeOvnfsCheckout(home, marker.ovnfs);
    if (marker?.leftover)
        removeOvnfsCheckout(home, marker.leftover);
    removeEntries(paths.checkouts, `.new-${jobId}.`, `.gone-${jobId}.`);
    removeEntries(paths.tmp, `receive-${jobId}.`, `collect-${jobId}.`, `prompt-${jobId}.`);
    removeEntries(path.join(paths.root, "repos"), `.new-${jobId}.`);
    removeTree(launchDir(paths, jobId));
    if (marker && HOST_ID.test(marker.repo_key) && fs.existsSync(paths.repo(marker.repo_key))) {
        const gitDir = `--git-dir=${paths.repo(marker.repo_key)}`;
        for (const ref of git([gitDir, "for-each-ref", "--format=%(refname)", `refs/jobs/${jobId}/`]).split("\n").filter(Boolean))
            git([gitDir, "update-ref", "-d", ref]);
    }
    fs.rmSync(markerFile, { force: true });
    removeEntries(path.join(paths.root, "jobs"), `${jobId}.`);
    // A marker is written before the managed copy is used, so another job of this repository shows here.
    // One whose marker cannot be read may be such a job.
    if (marker && !request.keep_repo && HOST_ID.test(marker.repo_key) && markers(paths).every(other => other.marker?.repo_key && other.marker.repo_key !== marker.repo_key))
        removeTree(paths.repo(marker.repo_key));
    return { type: "sync_remove", removed: Boolean(marker) };
}
function send(data) {
    return new Promise((resolve, reject) => process.stdout.write(data, error => error ? reject(error) : resolve()));
}
function sendReply(reply) {
    return send(`${JSON.stringify(reply)}\n`);
}
async function spoolStdin(file, header) {
    const handle = await fs.promises.open(file, "w", 0o600);
    try {
        if (header.rest.length)
            await handle.writeFile(header.rest);
        if (!header.ended)
            for await (const chunk of process.stdin)
                await handle.writeFile(chunk);
        return (await handle.stat()).size;
    }
    finally {
        await handle.close();
    }
}
// Which of the names are programs on PATH, as a setup or check command would find them.
function toolsOnPath(names) {
    if (!Array.isArray(names) || names.length > 64 || !names.every(name => typeof name === "string" && /^[A-Za-z0-9_+][A-Za-z0-9_.+-]{0,63}$/.test(name)))
        throw new HostError("invalid_request", "Invalid tools");
    const windows = process.platform === "win32";
    const extensions = windows ? ["", ...(process.env.PATHEXT || ".COM;.EXE;.BAT;.CMD").split(";")] : [""];
    const folders = (process.env.PATH || "").split(path.delimiter).filter(Boolean);
    const runs = file => {
        try {
            if (!windows)
                fs.accessSync(file, fs.constants.X_OK);
            return fs.statSync(file).isFile();
        }
        catch {
            return false;
        }
    };
    return names.filter(name => folders.some(folder => extensions.some(extension => runs(path.join(folder, name + extension)))));
}
// Available memory is what can be handed out without swapping, which os.freemem() is not everywhere.
function memoryMB() {
    const mb = bytes => Math.floor(bytes / (1 << 20));
    if (process.platform === "linux") {
        const meminfo = fs.readFileSync("/proc/meminfo", "utf8");
        const field = name => Number(meminfo.match(new RegExp(`^${name}:\\s+(\\d+) kB`, "m"))?.[1]) * 1024;
        return [mb(field("MemAvailable")), mb(field("MemTotal"))];
    }
    if (process.platform === "darwin") {
        const out = spawnSync("vm_stat", [], { encoding: "utf8", timeout: 10000 }).stdout || "";
        const page = Number(out.match(/page size of (\d+)/)?.[1]);
        const pages = ["free", "inactive", "speculative"].reduce((sum, name) => sum + Number(out.match(new RegExp(`^Pages ${name}:\\s+(\\d+)`, "m"))?.[1]), 0);
        return [mb(pages * page), mb(os.totalmem())];
    }
    return [mb(os.freemem()), mb(os.totalmem())];
}
function cpuTimes() {
    let busy = 0, total = 0;
    for (const { times } of os.cpus()) {
        const all = times.user + times.nice + times.sys + times.idle + times.irq;
        busy += all - times.idle;
        total += all;
    }
    return { busy, total };
}
const SYNC_OPS = {
    async host_load() {
        const before = cpuTimes();
        await new Promise(resolve => setTimeout(resolve, Number(process.env.OMP_SUPERVISOR_LOAD_MS) || 1000));
        const after = cpuTimes(), total = after.total - before.total;
        const [available, installed] = memoryMB();
        if (!Number.isFinite(available) || !Number.isFinite(installed))
            throw new HostError("host_error", "This host's memory cannot be read");
        await sendReply({
            type: "host_load", mem_available_mb: available, mem_total_mb: installed,
            cpu_percent: total > 0 ? Math.min(100, Math.max(0, (after.busy - before.busy) / total * 100)) : 0,
        });
    },
    async hello(request, { home, binary }) {
        const tools = request.tools === undefined ? [] : toolsOnPath(request.tools);
        const version = (command, args, env) => {
            const run = spawnSync(command, args, { env, encoding: "utf8", timeout: 10000, windowsHide: true });
            return run.status === 0 ? run.stdout.trim().split("\n")[0].trim() : "";
        };
        await sendReply({
            type: "hello", protocol: HOST_PROTOCOL, features: ["sync", "agent", "launch_id", "host_load", "changed_files"], platform: process.platform, arch: process.arch, home, tools,
            omp: version(binary, ["--version"]), git: version("git", ["--version"], gitEnv()).replace(/^git version /, ""), node: process.versions.node,
        });
    },
    async sync_have(request, { paths }) {
        const repo = paths.repo(checkId(request, "repo_key"));
        const commits = fs.existsSync(repo) ? git([`--git-dir=${repo}`, "for-each-ref", "--format=%(objectname)"]).split("\n").filter(Boolean) : [];
        await sendReply({ type: "sync_have", commits: [...new Set(commits)] });
    },
    async sync_receive(request, { home, paths, header }) {
        let jobId = "", held, refusal;
        try {
            jobId = checkId(request, "job_id");
            held = await takeCheckout(paths, jobId, "receive", { hub_id: checkId(request, "hub_id") });
        }
        catch (error) {
            refusal = error;
        }
        let temp, reply;
        try {
            temp = makeTemp(path.join(paths.tmp, `receive-${jobId}.`));
            // Read everything before refusing anything, so the hub gets the reply instead of a broken pipe.
            const bundle = path.join(temp, "in.bundle");
            const bytes = await spoolStdin(bundle, header);
            if (refusal)
                throw refusal;
            reply = receiveCheckout(paths, home, request, bundle, bytes);
        }
        finally {
            held?.release();
            if (temp)
                removeTree(temp);
        }
        await sendReply(reply);
    },
    // Read without taking the checkout: the agent is working in it.
    async changed_files(request, { home, paths }) {
        const jobId = ownedJob(paths, request), base = checkCommit(request, "base");
        const marker = readMarker(paths.marker(jobId));
        notRemoving(marker, jobId);
        const where = checkoutOf(paths, home, jobId, marker);
        if (!where.present?.isDirectory() || !ownGitDir(marker, where))
            throw new HostError("unknown_checkout", `The checkout ${where.dir} is gone.`);
        const repo = checkoutRepo(where.dir, where.gitDir);
        const names = args => {
            const run = tryGit([...repo, ...args], { GIT_OPTIONAL_LOCKS: "0" });
            if (run.status !== 0)
                throw new HostError("git_failed", gitFailure(args, run));
            return run.stdout.split("\0").filter(Boolean);
        };
        const files = [...new Set([
            ...names(["diff", "--name-only", "--no-renames", "-z", base, "--"]),
            ...names(["ls-files", "--others", "--exclude-standard", "-z"]),
        ])].slice(0, 5000);
        await sendReply({ type: "changed_files", files });
    },
    async sync_collect(request, { home, paths }) {
        const jobId = ownedJob(paths, request);
        const held = await takeCheckout(paths, jobId, "collect", { hub_id: request.hub_id });
        let temp;
        try {
            temp = makeTemp(path.join(paths.tmp, `collect-${jobId}.`));
            const bundle = path.join(temp, "out.bundle");
            const reply = collectCheckout(paths, home, request, bundle);
            // The bundle is all that is left to send, so the checkout is free while a slow hub reads it.
            held.release();
            await sendReply(reply);
            if (reply.bytes > 0)
                for await (const chunk of fs.createReadStream(bundle))
                    await send(chunk);
        }
        finally {
            held.release();
            if (temp)
                removeTree(temp);
        }
    },
    async sync_set(request, { home, paths, header }) {
        const temp = makeTemp(path.join(paths.tmp, `receive-${HOST_ID.test(request.job_id) ? request.job_id : ""}.`));
        let held, reply;
        try {
            // Read everything before refusing anything, as sync_receive does.
            const bundle = path.join(temp, "in.bundle");
            const bytes = await spoolStdin(bundle, header);
            const jobId = ownedJob(paths, request);
            held = await takeCheckout(paths, jobId, "set", { hub_id: request.hub_id });
            reply = setCheckout(paths, home, request, bundle, bytes);
        }
        finally {
            held?.release();
            removeTree(temp);
        }
        await sendReply(reply);
    },
    async agent_prompt(request, { paths, header }) {
        const temp = makeTemp(path.join(paths.tmp, `prompt-${HOST_ID.test(request.job_id) ? request.job_id : ""}.`));
        try {
            const file = path.join(temp, "prompt");
            // Read everything before refusing anything, as sync_receive does.
            const bytes = await spoolStdin(file, header);
            const jobId = ownedJob(paths, request);
            if (bytes > AGENT_PROMPT_LIMIT)
                throw new HostError("invalid_request", `The agent prompt is over the limit of ${AGENT_PROMPT_LIMIT} bytes.`);
            if (bytes !== request.bytes)
                throw new HostError("invalid_request", `The agent prompt arrived with ${bytes} of ${request.bytes} bytes.`);
            fs.chmodSync(file, 0o600);
            renameRetrying(file, promptRecord(paths, jobId), true);
        }
        finally {
            removeTree(temp);
        }
        await sendReply({ type: "agent_prompt", stored: true });
    },
    async sync_list(request, { paths }) {
        await sendReply(listCheckouts(paths, request));
    },
    async sync_remove(request, { home, paths }) {
        await sendReply(await removeCheckout(paths, home, request));
    },
    async exec(request, context) {
        await runExec(request, context);
    },
    async job_state(request, { home, binary, paths }) {
        const jobId = ownedJob(paths, request), id = request.session_id;
        if (id !== undefined && (typeof id !== "string" || !SESSION_ID.test(id)))
            throw new HostError("invalid_request", "Invalid session_id");
        const { owner } = lastOwner(paths, jobId);
        const facts = id ? sessionFacts(binary, home, id, owner?.op === "run" && ownerAlive(owner)) : {};
        await sendReply({ type: "job_state", ...runState(jobId, home), ...facts });
    },
    async model_access(request, { binary }) {
        const asked = request.models;
        if (!Array.isArray(asked) || asked.length > 200 || !asked.every(model => typeof model === "string"))
            throw new HostError("invalid_request", "Invalid models");
        const catalog = ompJson(binary, ["models", "--json"]);
        if (!Array.isArray(catalog?.models))
            throw new HostError("models_failed", "`omp models --json` failed on the host, so it cannot be told which models it has a login for.");
        const listed = new Set(catalog.models.map(model => model?.selector ?? `${model?.provider}/${model?.id}`));
        await sendReply({ type: "model_access", available: asked.filter(model => listed.has(model)) });
    },
    async job_stop(request, { paths }) {
        const jobId = ownedJob(paths, request), launch = request.launch_id;
        if (launch !== undefined && (typeof launch !== "string" || !HOST_ID.test(launch)))
            throw new HostError("invalid_request", "Invalid launch_id");
        const { generation, owner } = lastOwner(paths, jobId);
        let stopped = true, holder = owner && !owner.released ? owner : undefined;
        // The other operations are the hub's own transfers, which whatever comes next stops.
        if (holder?.op === "run" || holder?.op === "exec") {
            // Setup runs before the first launch only, so a command is older than a named run when there is none.
            const named = launch === undefined
                || (holder.op === "run" ? holder.launch_id === launch : !readMarker(runRecord(paths, jobId)));
            if (!named)
                stopped = !ownerAlive(holder);
            else if ((stopped = await stopOwner(holder))) {
                writeMarker(ownerFile(paths, jobId, generation), { ...holder, released: true });
                holder = undefined;
            }
        }
        await sendReply({ type: "job_stop", stopped, owner: holder ? { op: holder.op, launch_id: holder.launch_id } : null });
    },
};
async function runSyncOp(request, context) {
    process.stdout.on("error", () => { });
    process.stderr.on("error", () => { });
    // Only sync_receive, sync_set and agent_prompt read past the first line.
    // exec keeps it open: closing it ends the command.
    if (!["sync_receive", "sync_set", "agent_prompt", "exec"].includes(request.op))
        process.stdin.destroy();
    try {
        await SYNC_OPS[request.op](request, context);
    }
    catch (error) {
        process.exitCode = 1;
        process.stdin.destroy();
        const code = error instanceof HostError ? error.code : "host_error";
        await sendReply({ type: "error", op: request.op, code, message: String(error?.message || error) }).catch(() => { });
    }
}
// Reads the first line as bytes and leaves the input paused, so that what follows it is not decoded or lost.
export function readHeader(input, limit = 65536) {
    return new Promise(resolve => {
        const parts = [];
        let size = 0;
        const finish = (rest, ended) => {
            input.off("data", data).off("end", end).off("close", end).off("error", end);
            input.pause();
            let line = Buffer.concat(parts);
            if (line[line.length - 1] === 13)
                line = line.subarray(0, -1);
            resolve({ line, rest, ended });
        };
        const data = chunk => {
            const at = chunk.indexOf(10);
            const part = at < 0 ? chunk : chunk.subarray(0, at);
            parts.push(part);
            size += part.length;
            if (at >= 0)
                finish(chunk.subarray(at + 1), false);
            else if (size > limit + 1)
                finish(Buffer.alloc(0), false);
        };
        const end = () => finish(Buffer.alloc(0), true);
        input.on("data", data).on("end", end).on("close", end).on("error", end);
    });
}
export async function runHost() {
    const home = os.homedir();
    const binary = process.env.OMP_BIN || (process.platform === "win32"
        ? path.join(home, "AppData", "Local", "omp", "omp.exe") : path.join(home, ".local", "bin", "omp"));
    let lines, child, run, held, deadline, killTimer, closing = false, timedOut = false;
    let gate, gateFailed = false;
    const early = [];
    const stop = () => {
        if (closing)
            return;
        closing = true;
        if (!child) {
            process.exitCode = 1;
            lines?.close();
            process.stdin.destroy();
            return;
        }
        child.stdin.end();
        killTimer = setTimeout(() => {
            if (process.platform === "win32")
                spawnSync("taskkill.exe", ["/PID", String(child.pid), "/T", "/F"], { stdio: "ignore", timeout: 5000 });
            else {
                try {
                    process.kill(-child.pid, "SIGTERM");
                }
                catch { }
            }
            setTimeout(() => { if (process.platform !== "win32") {
                try {
                    process.kill(-child.pid, "SIGKILL");
                }
                catch { }
            } }, 1500).unref();
        }, 2000);
        killTimer.unref();
    };
    process.on("SIGTERM", stop);
    process.on("SIGINT", stop);
    const deliver = line => {
        if (!child.stdin.write(line + "\n")) {
            process.stdin.pause();
            child.stdin.once("drain", () => process.stdin.resume());
        }
    };
    const forward = line => {
        if (closing)
            return;
        if (!child) {
            early.push(line);
            return;
        }
        if (Buffer.byteLength(line) > 16 * 1024 * 1024) {
            process.stderr.write("RPC frame exceeds limit\n");
            stop();
            return;
        }
        run?.sent(line);
        // Nothing that could make omp send a request passes until the extension has routed the providers.
        if (gate && !HELD_BACK_EXCEPT.test(line.slice(0, 200)))
            gate.held.push(line);
        else
            deliver(line);
    };
    const closeGate = () => {
        if (gate)
            clearInterval(gate.poll);
        gate = undefined;
    };
    // omp's ready frame waits too: the hub's first requests have short limits.
    const screen = bytes => {
        if (!gate)
            return bytes;
        const passed = [];
        for (let from = 0, at; from < bytes.length; from = at) {
            at = bytes.indexOf(10, from) + 1 || bytes.length;
            const line = bytes.subarray(from, at);
            (line.toString("latin1", 0, 15) === '{"type":"ready"' ? gate.ready : passed).push(line);
        }
        return passed.length === 1 ? passed[0] : Buffer.concat(passed);
    };
    const openGate = (confirmed, secret) => {
        const giveUp = Date.now() + (Number(process.env.OMP_SUPERVISOR_GATEWAY_WAIT_MS) || GATEWAY_WAIT);
        gate = { held: [], ready: [] };
        gate.poll = setInterval(() => {
            const outcome = readOptional(confirmed);
            if (!outcome && Date.now() < giveUp)
                return;
            const { held: waiting, ready } = gate;
            closeGate();
            if (outcome === "routed") {
                ready.forEach(run.pass);
                if (!closing)
                    waiting.forEach(deliver);
                return;
            }
            gateFailed = true;
            const said = outcome.replaceAll(secret, "[redacted]");
            process.stderr.write(`The model gateway extension did not route omp on this host, so no request was sent: ${said || "it did not load"}\n`);
            stop();
        }, 50);
    };
    const header = await readHeader(process.stdin);
    if (closing)
        return;
    if (header.ended && !header.line.length) {
        stop();
        return;
    }
    try {
        if (header.line.length > 65536)
            throw new Error("Launch configuration exceeds limit");
        let input;
        try {
            input = JSON.parse(header.line.toString("utf8"));
        }
        catch {
            // The parser's message quotes the line, which can hold the gateway token.
            throw new Error("Launch configuration is not valid JSON");
        }
        if (input && Object.hasOwn(SYNC_OPS, input.op)) {
            await runSyncOp(input, { home, binary, header, paths: hostPaths(home) });
            return;
        }
        if (input && input.op === "policy") {
            process.stdout.write(`${JSON.stringify(modelPolicy(binary))}\n`);
            process.stdin.destroy();
        }
        else if (input && input.op === "models") {
            process.stdout.write(`${JSON.stringify(modelInventory(binary, input))}\n`);
            process.stdin.destroy();
        }
        else if (input && input.op === "session") {
            process.stdin.destroy();
            sessionConversation(input, home).then(reply => process.stdout.write(`${JSON.stringify(reply)}\n`), error => process.stdout.write(`${JSON.stringify({ type: "session", found: false, error: `Session read failed: ${error?.message || error}` })}\n`));
        }
        else {
            const options = launchOptions(input);
            // A connection can drop while this launcher is still getting ready, so the input is read from here on.
            const settle = () => new Promise(resolve => setTimeout(resolve, 20));
            if (input.job_id !== undefined) {
                if (header.ended) {
                    stop();
                    return;
                }
                const paths = hostPaths(home), jobId = ownedJob(paths, input), launch = input.launch_id;
                if (launch !== undefined && (typeof launch !== "string" || !HOST_ID.test(launch)))
                    throw new HostError("invalid_request", "Invalid launch_id");
                if (header.rest.length)
                    process.stdin.unshift(header.rest);
                lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
                lines.on("line", forward);
                process.stdin.on("end", stop);
                await settle();
                if (closing)
                    return;
                notRemoving(readMarker(paths.marker(jobId)), jobId);
                // A connection lost unnoticed leaves the earlier omp on this session.
                held = await takeCheckout(paths, jobId, "run", { hub_id: input.hub_id, launch_id: launch }, { stops: ["run", "exec", "collect"] });
                // The record is there before anything slow, so that a later launch or a question finds this one.
                run = newRun(runRecord(paths, jobId), held, input.session_id || "", input.added_turn === true, () => closing, stop);
                process.on("SIGHUP", stop);
            }
            if (options.args.includes("--parent-session-id") && !supportsParentSessionId(binary)) {
                process.stderr.write("OMP does not accept --parent-session-id; launching without session lineage\n");
                options.args = withoutParentSessionId(options.args);
            }
            const at = options.args.indexOf("--session-id");
            if (at >= 0 && !ompAtLeast(binary, [19, 4, 2]))
                options.args.splice(at, 2);
            else if (at >= 0)
                run?.picked(input.session_id_new);
            // An ovnfs checkout is only there while ovnfs serves it, which a restart of the host ends.
            if (input.job_id !== undefined) {
                const paths = hostPaths(home), jobId = checkId(input, "job_id");
                const marker = readMarker(paths.marker(jobId));
                if (marker?.kind === "ovnfs")
                    checkoutOf(paths, home, jobId, marker);
            }
            if (!fs.statSync(options.cwd).isDirectory())
                throw new Error("Working directory is not a directory");
            const gateway = input.gateway === undefined ? undefined : gatewayLaunch(input.gateway);
            if (gateway && input.job_id === undefined)
                throw new Error("A gateway needs a job_id");
            if (input.agent !== undefined && input.job_id === undefined)
                throw new Error("An agent needs a job_id");
            let jobDir = "", routing, promptFile;
            if (input.job_id !== undefined) {
                jobDir = launchDir(hostPaths(home), input.job_id);
                removeTree(jobDir);
            }
            let overlayDir = "";
            const dropOverlay = () => { if (overlayDir) {
                try {
                    fs.rmSync(overlayDir, { recursive: true, force: true });
                }
                catch { }
                overlayDir = "";
            } };
            process.on("exit", dropOverlay);
            if (input.agent !== undefined) {
                overlayDir = jobDir;
                promptFile = writeAgentPrompt(hostPaths(home), input.job_id, input.agent, jobDir);
                options.args = [`--append-system-prompt=${promptFile}`, ...options.args];
            }
            if (gateway) {
                overlayDir = jobDir;
                routing = writeGateway(overlayDir, gateway);
                options.args = ["-e", routing.extension, ...options.args];
            }
            if (options.config) {
                overlayDir ||= fs.mkdtempSync(path.join(os.tmpdir(), "omp-rpc-host-"));
                const overlay = path.join(overlayDir, "config.json");
                fs.writeFileSync(overlay, JSON.stringify(options.config), { mode: 0o600 });
                options.args = [`--config=${overlay}`, ...options.args];
            }
            const env = childEnv({ ...process.env, ...envFileValues(input.env_file, home) });
            if (run) {
                env[RUN_MARKER] = run.token;
                await settle();
                if (closing) {
                    held.release();
                    return;
                }
                if (!held.owns())
                    throw new HostError("busy", "A later request took the checkout over, so omp was not started.");
            }
            if (gateway)
                env[GATEWAY_TOKEN_ENV] = gateway.token;
            child = spawn(binary, options.args, { cwd: options.cwd, env, stdio: ["pipe", "pipe", run ? "pipe" : "inherit"], detached: process.platform !== "win32", windowsHide: true });
            // On Windows a spawn that fails also breaks its pipes, which unheard would end the launcher.
            child.stdout?.on("error", () => { });
            child.stderr?.on("error", () => { });
            if (run)
                run.attach(child, gateway?.token, screen);
            else
                child.stdout.pipe(process.stdout);
            if (routing)
                openGate(routing.confirmed, gateway.token);
            child.on("error", error => { process.stderr.write(`OMP launch failed: ${error.message}${process.platform === "win32" && options.cwd.length >= 248 ? `. Windows cannot start a process in a folder with a path of ${options.cwd.length} characters; start the job from a folder higher up.` : ""}\n`); process.exitCode = 1; lines?.close(); process.stdin.destroy(); clearTimeout(deadline); closeGate(); held?.release(); });
            child.on("exit", code => { clearTimeout(deadline); clearTimeout(killTimer); closeGate(); lines?.close(); process.stdin.destroy(); process.exitCode = timedOut ? 124 : gateFailed ? 1 : code ?? 1; run?.ended(process.exitCode); });
            child.stdin.on("error", stop);
            deadline = setTimeout(() => { timedOut = true; process.stderr.write("Remote agent deadline exceeded\n"); stop(); }, options.timeout);
            if (lines)
                early.splice(0).forEach(forward);
            else if (!header.ended) {
                if (header.rest.length)
                    process.stdin.unshift(header.rest);
                lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
                lines.on("line", forward);
                process.stdin.on("end", stop);
            }
        }
    }
    catch (error) {
        held?.release();
        const busy = error.code === "busy";
        if (busy)
            process.stdout.write(`${JSON.stringify({ type: "error", op: "launch", code: "busy", message: error.message })}\n`);
        process.stderr.write(`Remote launch rejected: ${busy ? "busy: " : ""}${error.message}\n`);
        // A launch that only has to be tried again is told apart from omp's own exit codes.
        process.exitCode = busy ? 75 : 1;
        lines?.close();
        process.stdin.destroy();
    }
    // A first line that ends at EOF instead of a newline leaves no input to wait for.
    if (header.ended)
        stop();
}
// KEY=VALUE lines that setup, check and the agent get on top of the host's own environment.
function envFileValues(file, home) {
    if (!file)
        return {};
    if (typeof file !== "string" || file.includes("\0"))
        throw new HostError("invalid_request", "Invalid env_file");
    const resolved = /^~[\\/]/.test(file) ? path.join(home, file.slice(2)) : path.resolve(home, file);
    let text;
    try {
        text = fs.readFileSync(resolved, "utf8");
    }
    catch (error) {
        throw new HostError("env_file", error.code === "ENOENT"
            ? `The env file ${file} does not exist on this host (looked for ${resolved}).`
            : `The env file ${resolved} cannot be read on this host: ${error.code || error.message}.`);
    }
    const values = {};
    for (const [index, line] of text.split(/\r?\n/).entries()) {
        if (!line.trim() || line.trimStart().startsWith("#"))
            continue;
        const entry = /^\s*([A-Za-z_][A-Za-z0-9_]*)=([^\0]*)$/.exec(line);
        // The line may hold a secret, so only its number is named.
        if (!entry)
            throw new HostError("env_file", `Line ${index + 1} of the env file ${resolved} is not KEY=VALUE.`);
        values[entry[1]] = /^(["'])(.*)\1$/.exec(entry[2])?.[2] ?? entry[2];
    }
    return values;
}
// The process and every group a descendant of it started. A descendant keeps its group when its parent
// dies, so the groups are collected while the tree still hangs together.
function treeGroups(root) {
    const run = spawnSync("ps", ["-A", "-o", "pid=,ppid=,pgid="], { encoding: "utf8", timeout: 5000, maxBuffer: 16 * 1024 * 1024 });
    const rows = run.status === 0 ? run.stdout.trim().split("\n").map(line => line.trim().split(/\s+/).map(Number)) : [];
    const tree = new Set([root]), groups = new Set([root]);
    for (let grew = true; grew;) {
        grew = false;
        for (const [pid, parent, group] of rows)
            if (!tree.has(pid) && (tree.has(parent) || group === root)) {
                tree.add(pid);
                grew = true;
                // 0 and 1 would signal far more than this command.
                if (group > 1)
                    groups.add(group);
            }
    }
    return groups;
}
async function killTree(root) {
    if (!(root > 1))
        return;
    if (process.platform === "win32") {
        spawnSync("taskkill.exe", ["/PID", String(root), "/T", "/F"], { stdio: "ignore", timeout: 10000 });
        return;
    }
    const groups = treeGroups(root);
    const signal = (group, name) => {
        try {
            process.kill(-group, name);
            return true;
        }
        catch {
            return false;
        }
    };
    const gone = async () => {
        for (let attempt = 0; attempt < 20; attempt++) {
            if (![...groups].some(group => signal(group, 0)))
                return true;
            await new Promise(resolve => setTimeout(resolve, 100));
        }
        return false;
    };
    for (const group of groups)
        signal(group, "SIGTERM");
    if (await gone())
        return;
    for (const group of treeGroups(root))
        groups.add(group);
    for (const group of groups)
        signal(group, "SIGKILL");
    await gone();
}
const EXEC_MARKER = "OMP_SUPERVISOR_EXEC";
const MARKER_ENTRY = /^[A-Za-z_][A-Za-z0-9_]*=[0-9a-f]{32}$/;
// The processes of this user with a way to ask whether one's environment holds a NAME=token entry.
// Windows shows no environment.
function processTable() {
    if (process.platform === "win32")
        return [];
    if (process.platform === "linux") {
        const table = [];
        for (const name of fs.readdirSync("/proc")) {
            if (!/^\d+$/.test(name))
                continue;
            let environ;
            try {
                environ = fs.readFileSync(`/proc/${name}/environ`);
            }
            catch {
                continue;
            }
            table.push({ pid: Number(name), has: entry => {
                    const wanted = Buffer.from(`\0${entry}\0`);
                    return environ.includes(wanted) || environ.subarray(0, wanted.length - 1).equals(wanted.subarray(1));
                } });
        }
        return table;
    }
    const run = spawnSync("ps", ["-Eww", "-A", "-o", "pid=,command="], { encoding: "utf8", timeout: 10000, maxBuffer: 64 * 1024 * 1024 });
    // An empty list would read as "nothing is running".
    if (run.status !== 0)
        throw new HostError("host_error", "The processes of this host cannot be listed.");
    return run.stdout.split("\n").map(line => {
        const words = line.trim().split(/\s+/);
        return { pid: Number(words[0]), has: entry => words.indexOf(entry, 1) > 0 };
    });
}
// The processes that carry the entry, this one excluded.
function markedProcesses(entry, table = processTable()) {
    return table.filter(({ pid, has }) => pid > 1 && pid !== process.pid && has(entry)).map(({ pid }) => pid);
}
// Ends every process that carries the entry, wherever it moved in the process tree: SIGTERM, then
// SIGKILL after 2 seconds. It reports whether none is left. Windows shows no environment to scan.
export async function stopMarked(entry) {
    if (!MARKER_ENTRY.test(entry))
        throw new Error("Invalid process marker");
    if (process.platform === "win32")
        return true;
    const asked = new Set();
    for (let attempt = 0; attempt < 50; attempt++) {
        const pids = markedProcesses(entry);
        if (!pids.length)
            return true;
        for (const pid of pids) {
            if (attempt < 20 && asked.has(pid))
                continue;
            asked.add(pid);
            try {
                process.kill(pid, attempt < 20 ? "SIGTERM" : "SIGKILL");
            }
            catch { }
        }
        await new Promise(resolve => setTimeout(resolve, 100));
    }
    return !markedProcesses(entry).length;
}
// Windows shows no environment, but keeps a process's parent id after the parent is gone: the tree
// below a root is found by those ids. A child is never older than its parent, which tells it from the
// child of an earlier process with that id. Ids are reused, so below a root that is gone only what
// started before the root was last known to run is its own. A process whose parent is gone and was not
// a root itself cannot be found. roots are [pid, start time, last known running] triples.
export function treeBelow(rows, roots) {
    const found = new Map(), queue = [];
    for (const [pid, start, end] of roots) {
        if (!Number.isSafeInteger(pid) || pid <= 4 || !/^\d+$/.test(start ?? ""))
            continue;
        const live = rows.find(row => row.pid === pid);
        // The listing's times are cut to microseconds.
        const same = live && live.start / 10n === BigInt(start) / 10n;
        let before;
        if (same)
            found.set(pid, live);
        else {
            if (!/^\d+$/.test(end ?? ""))
                continue;
            before = BigInt(end) + 1n;
            if (live && live.start < before)
                before = live.start;
        }
        queue.push({ pid, after: BigInt(start) / 10n * 10n, before });
    }
    for (const { pid, after, before } of queue)
        for (const row of rows)
            if (row.parent === pid && row.start >= after && (before === undefined || row.start < before) && !found.has(row.pid) && row.pid !== process.pid) {
                found.set(row.pid, row);
                queue.push({ pid: row.pid, after: row.start });
            }
    return [...found.keys()];
}
function processRows() {
    const run = spawnSync("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command",
        "Get-CimInstance Win32_Process | ForEach-Object { if ($_.CreationDate) { \"$($_.ProcessId) $($_.ParentProcessId) $($_.CreationDate.ToFileTimeUtc())\" } }"], { encoding: "utf8", timeout: 30000, maxBuffer: 16 * 1024 * 1024, windowsHide: true });
    if (run.status !== 0)
        throw new HostError("host_error", "The processes of this host cannot be listed, so none was stopped.");
    return run.stdout.split("\n").filter(line => line.trim()).map(line => {
        const [pid, parent, start] = line.trim().split(" ");
        return { pid: Number(pid), parent: Number(parent), start: BigInt(start) };
    });
}
async function killWindowsTree(roots) {
    for (let attempt = 0; attempt < 5; attempt++) {
        const pids = treeBelow(processRows(), roots);
        if (!pids.length)
            return true;
        for (const pid of pids)
            try {
                process.kill(pid, "SIGKILL");
            }
            catch { }
        await new Promise(resolve => setTimeout(resolve, 200));
    }
    return !treeBelow(processRows(), roots).length;
}
// Now, as the Windows file time that process start times are given in.
function fileTime() {
    return String((BigInt(Date.now()) + 11644473600000n) * 10000n);
}
// One worker holds a checkout at a time: a run, a setup or check command, a transfer, a collection or a
// removal. Its record is jobs/<job>.owner.<n>.json; the highest n counts, and creating the next one is
// what takes the checkout, so that of two requests only one gets it. pid and start are the launcher,
// child and child_start what it runs, entry the NAME=token its processes carry in their environment.
const OWN_MARKER = "OMP_SUPERVISOR_OWN";
const BEAT = 5000;
// How long after its last beat, in file time, a launcher that is gone may still have started a process.
const BEAT_SLACK = 150_000_000n;
let holding;
function ownerFile(paths, jobId, generation) {
    return path.join(paths.root, "jobs", `${jobId}.owner.${generation}.json`);
}
function ownerGenerations(paths, jobId) {
    let names;
    try {
        names = fs.readdirSync(path.join(paths.root, "jobs"));
    }
    catch (error) {
        if (error.code === "ENOENT")
            return [];
        throw error;
    }
    const prefix = `${jobId}.owner.`;
    return names.filter(name => name.startsWith(prefix) && name.endsWith(".json")).map(name => Number(name.slice(prefix.length, -5))).filter(Number.isSafeInteger);
}
function lastOwner(paths, jobId) {
    for (;;) {
        const generation = Math.max(0, ...ownerGenerations(paths, jobId));
        const owner = generation ? readMarker(ownerFile(paths, jobId, generation)) : undefined;
        if (!generation || owner)
            return { generation, owner };
    }
}
function ownerRoots(owner) {
    const end = owner.ended ?? (/^\d+$/.test(owner.seen ?? "") ? String(BigInt(owner.seen) + BEAT_SLACK) : undefined);
    return [[owner.pid, owner.start, end], [owner.child, owner.child_start, end]];
}
// Whether anything of the owner still runs. processes answers the table of processes, listed once.
function ownerAlive(owner, processes) {
    if (!owner || owner.released)
        return false;
    if (process.platform === "win32")
        return treeBelow(processes?.() ?? processRows(), ownerRoots(owner)).length > 0;
    return sameProcess(owner.pid, owner.start) || sameProcess(owner.child, owner.child_start)
        || MARKER_ENTRY.test(owner.entry) && markedProcesses(owner.entry, processes?.()).length > 0;
}
// Ends an owner's launcher and everything it started, and reports whether nothing of them is left.
async function stopOwner(owner) {
    // Windows has no signal the launcher could catch.
    if (process.platform === "win32")
        return await killWindowsTree(ownerRoots(owner));
    const launcher = () => sameProcess(owner.pid, owner.start);
    const child = () => sameProcess(owner.child, owner.child_start);
    const left = async (milliseconds) => {
        for (let waited = 0; waited < milliseconds && launcher(); waited += 100)
            await new Promise(resolve => setTimeout(resolve, 100));
        return launcher();
    };
    const signal = name => {
        try {
            process.kill(owner.pid, name);
        }
        catch { }
    };
    // A run and a command end what they started when asked to; the other workers have only git below them.
    if (launcher()) {
        signal(owner.op === "run" || owner.op === "exec" ? "SIGTERM" : "SIGKILL");
        if (await left(8000))
            signal("SIGKILL");
    }
    if (child())
        await killTree(owner.child);
    const unmarked = !MARKER_ENTRY.test(owner.entry) || await stopMarked(owner.entry);
    return unmarked && !await left(2000) && !child();
}
// Takes the checkout for this process. An earlier owner that is gone has what it left stopped; a running
// one is stopped when its operation is in stops, else the request is refused as busy. Nothing left over of
// an operation in keep is stopped.
async function takeCheckout(paths, jobId, op, details, { stops = [], keep = [] } = {}) {
    const start = processStart(process.pid);
    if (!start)
        throw new HostError("host_error", "This host cannot tell when the launcher started, so nothing could stop it later.");
    const token = randomBytes(16).toString("hex");
    const entry = `${op === "run" ? RUN_MARKER : op === "exec" ? EXEC_MARKER : OWN_MARKER}=${token}`;
    const busy = owner => new HostError("busy", `The checkout of job ${jobId} is in use on this host by a request (${owner.op}) that still runs.`);
    for (let attempt = 0; attempt < 5; attempt++) {
        const { generation, owner } = lastOwner(paths, jobId);
        if (owner && !owner.released) {
            const running = sameProcess(owner.pid, owner.start);
            if (running ? !stops.includes(owner.op) : keep.includes(owner.op) && ownerAlive(owner))
                throw busy(owner);
            if (!await stopOwner(owner))
                throw busy(owner);
        }
        const record = { ...details, op, token, entry, pid: process.pid, start, seen: fileTime() };
        const file = ownerFile(paths, jobId, generation + 1), temp = `${file}.${process.pid}.tmp`;
        fs.mkdirSync(path.dirname(file), { recursive: true });
        fs.writeFileSync(temp, `${JSON.stringify(record)}\n`, { mode: 0o600 });
        try {
            fs.linkSync(temp, file);
        }
        catch (error) {
            if (error.code !== "EEXIST")
                throw error;
            continue;
        }
        finally {
            fs.rmSync(temp, { force: true });
        }
        for (const earlier of ownerGenerations(paths, jobId))
            if (earlier <= generation)
                fs.rmSync(ownerFile(paths, jobId, earlier), { force: true });
        // git's processes inherit it, so that they are found when this launcher is killed.
        if (op !== "run" && op !== "exec")
            process.env[OWN_MARKER] = token;
        let beaten = Date.now(), timer;
        const update = fields => {
            Object.assign(record, fields);
            try {
                writeMarker(file, record);
            }
            catch (error) {
                process.stderr.write(`Owner record not written: ${error.message}\n`);
            }
        };
        const held = {
            token,
            record,
            update,
            owns: () => Math.max(0, ...ownerGenerations(paths, jobId)) === generation + 1 && !readMarker(file)?.released,
            // Only Windows needs to know when a launcher that is gone was last there.
            beat() {
                if (process.platform !== "win32" || record.released || Date.now() - beaten < BEAT)
                    return;
                beaten = Date.now();
                update({ seen: fileTime() });
            },
            release() {
                clearInterval(timer);
                if (holding === held)
                    holding = undefined;
                if (record.released || !held.owns())
                    return;
                // A request that made nothing leaves no record either.
                if (!fs.existsSync(paths.marker(jobId))) {
                    record.released = true;
                    fs.rmSync(file, { force: true });
                }
                else
                    update({ released: true });
            },
        };
        if (process.platform === "win32") {
            timer = setInterval(held.beat, BEAT);
            timer.unref();
        }
        holding = held;
        return held;
    }
    throw new HostError("busy", `Other requests keep taking the checkout of job ${jobId} on this host.`);
}
// Runs one command, streaming its output, until it ends, its time is up, or the input or connection
// closes. It returns only when the command's whole process tree is gone.
function runCommand(command, { cwd, env, marker, since, timeout, inputClosed, started }) {
    return new Promise((resolve, reject) => {
        const child = process.platform === "win32"
            ? spawn("cmd.exe", ["/d", "/s", "/c", `"${command}"`], { cwd, env, stdio: ["ignore", "pipe", "pipe"], windowsHide: true, windowsVerbatimArguments: true })
            : spawn("sh", ["-c", command], { cwd, env, stdio: ["ignore", "pipe", "pipe"], detached: true });
        const childStart = child.pid ? started(child.pid) : since;
        let stopping, exitedAt, timedOut = false, paused = false;
        // The group kill misses what left the group; the marker finds it. On Windows taskkill misses the
        // children of a command that already ended; their parent id finds them.
        const stop = () => {
            // Once the command has ended Windows may give its id to another process, which taskkill would end.
            stopping ??= (process.platform === "win32" && exitedAt ? Promise.resolve() : killTree(child.pid))
                .then(() => process.platform === "win32" ? killWindowsTree([[child.pid, childStart, exitedAt ?? fileTime()]]) : stopMarked(marker));
            // The exit handler reports a failure; a stop by timer or closed input has nobody to tell.
            stopping.catch(() => { });
            return stopping;
        };
        const resume = () => {
            paused = false;
            child.stdout.resume();
            child.stderr.resume();
        };
        const emit = text => {
            for (let at = 0; at < text.length; at += 16384)
                if (!process.stdout.write(`${JSON.stringify({ type: "output", data: text.slice(at, at + 16384) })}\n`) && !paused) {
                    paused = true;
                    child.stdout.pause();
                    child.stderr.pause();
                    process.stdout.once("drain", resume);
                }
        };
        for (const stream of [child.stdout, child.stderr]) {
            const decoder = new StringDecoder("utf8");
            stream.on("data", chunk => emit(decoder.write(chunk)));
            stream.on("end", () => emit(decoder.end()));
        }
        const closed = new Promise(done => child.on("close", done));
        const timer = setTimeout(() => { timedOut = true; stop(); }, timeout);
        process.stdin.on("end", stop).on("close", stop).on("error", stop);
        process.stdin.resume();
        process.stdout.on("error", stop);
        for (const name of ["SIGTERM", "SIGINT", "SIGHUP"])
            process.on(name, stop);
        if (inputClosed)
            stop();
        child.on("error", error => {
            clearTimeout(timer);
            reject(new HostError("exec_failed", `The command cannot run on this host: ${error.message}`));
        });
        child.on("exit", async (code, signal) => {
            clearTimeout(timer);
            exitedAt = fileTime();
            // Whatever the command left in the background ends with it.
            try {
                await stop();
            }
            catch (error) {
                reject(error);
                return;
            }
            // A process that escaped the tree may hold the pipes open for good.
            const linger = setTimeout(() => { child.stdout.destroy(); child.stderr.destroy(); }, 2000);
            await closed;
            clearTimeout(linger);
            resolve({ exit_code: code ?? 128 + (os.constants.signals[signal] || 0), timed_out: timedOut });
        });
    });
}
function changedTracked(checkout, gitDir) {
    const run = tryGit([...checkoutRepo(checkout, gitDir), "diff", "--name-only", "-z", "HEAD"]);
    const names = run.status === 0 ? run.stdout.split("\0").filter(Boolean) : [];
    return names.length > 10 ? [...names.slice(0, 10), `and ${names.length - 10} more`] : names;
}
const RUN_MARKER = "OMP_SUPERVISOR_RUN";
// omp keeps a frame under 1 MiB and cuts a larger one into chunks, so a line past this is not a frame.
const WATCH_LINE_LIMIT = 4 * 1024 * 1024;
const WATCH_TEXT_LIMIT = 64 * 1024;
const STALL_LIMIT = 120000;
const WATCHED_FRAMES = new Set(["agent_start", "agent_end", "message_end", "prompt_result", "response", "rpc_chunk", "notice"]);
function runRecord(paths, jobId) {
    return path.join(paths.root, "jobs", `${jobId}.run.json`);
}
// The start time tells a process from a later one that got its id; a zombie has none.
function processStart(pid) {
    if (process.platform === "linux") {
        try {
            const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
            const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
            return fields[0] === "Z" ? "" : fields[19];
        }
        catch {
            return "";
        }
    }
    const run = process.platform === "win32"
        ? spawnSync("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command", `(Get-Process -Id ${pid}).StartTime.ToFileTimeUtc()`], { encoding: "utf8", timeout: 10000, windowsHide: true })
        : spawnSync("ps", ["-o", "stat=,lstart=", "-p", String(pid)], { encoding: "utf8", timeout: 10000 });
    const said = run.status === 0 ? run.stdout.trim() : "";
    if (process.platform === "win32")
        return said;
    return said.startsWith("Z") ? "" : said.replace(/^\S+\s+/, "");
}
function sameProcess(pid, start) {
    return Number.isSafeInteger(pid) && pid > 1 && Boolean(start) && processStart(pid) === start;
}
// What the host knows about the omp it last started for a checkout.
export function runState(jobId, home = os.homedir()) {
    const paths = hostPaths(home);
    const record = HOST_ID.test(jobId) ? readMarker(runRecord(paths, jobId)) : undefined;
    if (!record?.token)
        return { state: "unknown" };
    const { token, launch_id, session_id, prompt_accepted, prompt_taken, report, added, added_turn, stop_reason, error, code, forked, exit_code } = record;
    const alive = () => {
        const { owner } = lastOwner(paths, jobId);
        return owner?.token === token && ownerAlive(owner);
    };
    return { state: record.finished ? "finished" : alive() ? "running" : "stopped", launch_id, session_id, prompt_accepted, prompt_taken, report, added, added_turn, stop_reason, error, code, forked, exit_code };
}
const TEAM_ASIDE = /^\[Team message \S+ from (?!the session that started you)/;
function assistantText(message) {
    return messageText(message.content).slice(0, WATCH_TEXT_LIMIT);
}
// Follows omp's frames as they pass and keeps the session id and the last finished turn in the record.
function frameWatcher(record, save, stopping, finished, prompt) {
    let parts = [], size = 0, skipping = false, endChunk = "", report = "", stopReason = "", failure = "", added = "", asked = false, resuming = record.added_turn;
    // Written before the frame is passed on, so the record never holds less than the hub heard, also
    // when this launcher is killed before the turn ends.
    const keep = () => {
        Object.assign(record, { report, added });
        save();
    };
    const note = (message, last) => {
        // One reply to a message of another job or of the hub and to a prompt together is the report. A
        // launch that resumes an added turn goes on with it, whatever its prompt says.
        if (message?.role === "user") {
            // omp answers a prompt before it stores it, so only its own message says the session has it.
            if (!record.prompt_taken && prompt() && messageText(message.content).includes(prompt())) {
                record.prompt_taken = true;
                keep();
            }
            if (resuming)
                resuming = false;
            else {
                const before = record.added_turn;
                record.added_turn = !asked && TEAM_ASIDE.test(messageText(message.content));
                asked = !record.added_turn;
                if (record.added_turn !== before)
                    keep();
            }
        }
        if (message?.role !== "assistant")
            return;
        // A reply after omp's answer shows it has the prompt, also when it changed the text.
        if (record.prompt_accepted && !record.prompt_taken) {
            record.prompt_taken = true;
            keep();
        }
        asked = false;
        // What omp had of a sentence when this launcher stopped it is not what it said.
        const text = message.stopReason === "aborted" && stopping() ? "" : assistantText(message);
        if (!record.added_turn)
            report = text || report;
        else if (!last) // the last message of a run may be the task's own
            added = text || added;
        stopReason = message.stopReason || "";
        failure = stopReason === "error" || stopReason === "aborted"
            ? String(message.errorMessage || `Inference ended with ${stopReason}`).slice(0, WATCH_TEXT_LIMIT) : "";
        if (text && (report !== (record.report ?? "") || added !== (record.added ?? "")))
            keep();
    };
    const finish = () => {
        // A turn cut off because the launcher is ending omp did not finish.
        if (stopReason === "aborted" && stopping())
            return;
        Object.assign(record, { finished: true, report, added, stop_reason: stopReason, error: failure });
        save();
        finished();
    };
    const line = bytes => {
        // The first type is the frame's own; message_update, the bulk of the stream, is skipped unparsed.
        const type = /"type":"([a-z_]+)"/.exec(bytes.toString("latin1", 0, 160))?.[1];
        // Of the other responses only the one to the launch's own prompt is read.
        if (!WATCHED_FRAMES.has(type) || type === "response" && !bytes.includes('"get_state"')
            && !(record.prompt_id !== undefined && !record.prompt_accepted && bytes.includes(`"id":${JSON.stringify(record.prompt_id)}`)))
            return;
        let frame;
        try {
            frame = JSON.parse(bytes.toString("utf8"));
        }
        catch {
            return;
        }
        if (type === "rpc_chunk") {
            const data = () => Buffer.from(String(frame.data), "base64");
            if (frame.index === 0 && data().subarray(0, 64).includes('"type":"agent_end"'))
                endChunk = frame.chunkId;
            if (endChunk && frame.chunkId === endChunk && frame.index === frame.count - 1) {
                endChunk = "";
                if (!data().includes('"isTerminal":false'))
                    finish();
            }
        }
        else if (type === "response") {
            const id = frame.command === "get_state" ? frame.data?.sessionId : "";
            if (typeof id === "string" && id && id !== record.session_id) {
                record.session_id = id;
                save();
            }
            // Saved before the hub can hear it, so a resume knows that omp may have the prompt already.
            if (frame.command === "prompt" && frame.success === true && frame.id === record.prompt_id) {
                record.prompt_accepted = true;
                save();
            }
        }
        else if (type === "agent_start") {
            stopReason = failure = "";
            record.finished = false;
            delete record.code;
            save();
        }
        else if (type === "notice") {
            if (frame.source === "session-persistence" && frame.level === "warning") {
                record.forked = String(frame.message).slice(0, WATCH_TEXT_LIMIT);
                save();
            }
        }
        else if (type === "message_end")
            note(frame.message);
        else if (type === "agent_end") {
            if (frame.isTerminal === false)
                return;
            note(Array.isArray(frame.messages) ? frame.messages.findLast(message => message?.role === "assistant") : undefined, true);
            finish();
        }
        // Only the launch's own prompt ends the record when it is refused, and the cost cap.
        else if (frame.status === "error" && (frame.id !== undefined && frame.id === record.prompt_id || frame.error?.code === "cost_cap")) {
            if (frame.error?.code === "cost_cap")
                record.code = "cost_cap";
            stopReason = "error";
            failure = String(typeof frame.error === "string" ? frame.error : JSON.stringify(frame.error) ?? "Initial prompt failed").slice(0, WATCH_TEXT_LIMIT);
            finish();
        }
    };
    return chunk => {
        let from = 0;
        for (let at; (at = chunk.indexOf(10, from)) >= 0; from = at + 1) {
            if (!skipping) {
                const tail = chunk.subarray(from, at);
                line(size ? Buffer.concat([...parts, tail]) : tail);
            }
            parts = [];
            size = 0;
            skipping = false;
        }
        if (skipping || from >= chunk.length)
            return;
        parts.push(chunk.subarray(from));
        size += chunk.length - from;
        if (size > WATCH_LINE_LIMIT) {
            parts = [];
            size = 0;
            skipping = true;
        }
    };
}
const CHUNK_HEAD = Buffer.from('{"type":"rpc_chunk"');
// Replaces a secret in a byte stream with a mask of the same length, so that the byte counts of omp's
// frames stay right. The secret holds no newline, and no character a JSON string escapes.
export function redaction(secret) {
    const needle = Buffer.from(secret), mask = Buffer.from("[redacted]".padEnd(needle.length, "*").slice(0, needle.length));
    const none = Buffer.alloc(0);
    const cover = bytes => {
        let found = false;
        for (let at = bytes.indexOf(needle); at >= 0; at = bytes.indexOf(needle, at + needle.length)) {
            mask.copy(bytes, at);
            found = true;
        }
        return found;
    };
    // The length of the longest end of bytes that begins the secret.
    const begun = bytes => {
        for (let length = Math.min(needle.length - 1, bytes.length); length > 0; length--)
            if (bytes.subarray(bytes.length - length).equals(needle.subarray(0, length)))
                return length;
        return 0;
    };
    // For plain output: only an end that may be the start of the secret waits for the next chunk.
    const text = () => {
        let carry = none;
        return {
            push(chunk) {
                const bytes = carry.length ? Buffer.concat([carry, chunk]) : chunk;
                cover(bytes);
                const kept = bytes.length - begun(bytes);
                carry = Buffer.from(bytes.subarray(kept));
                return bytes.subarray(0, kept);
            },
            end() {
                const rest = carry;
                carry = none;
                return rest;
            },
        };
    };
    // For omp's frames: whole lines pass. A frame too large for one line is cut into base64 chunks, which
    // are redacted decoded; a chunk that ends like the start of the secret waits for the next one.
    const frames = () => {
        let parts = [], size = 0, held;
        const release = out => {
            if (!held)
                return;
            out.push(held.changed ? Buffer.from(`${JSON.stringify({ ...held.frame, data: held.data.toString("base64") })}\n`) : held.line);
            held = undefined;
        };
        const line = (bytes, out) => {
            cover(bytes);
            let chunk;
            if (bytes.subarray(0, CHUNK_HEAD.length).equals(CHUNK_HEAD)) {
                try {
                    const frame = JSON.parse(bytes.toString("utf8"));
                    const data = Buffer.from(String(frame.data), "base64");
                    chunk = { line: bytes, frame, data, changed: cover(data) };
                }
                catch { }
            }
            if (chunk && held && held.frame.chunkId === chunk.frame.chunkId && chunk.frame.index === held.frame.index + 1)
                for (let length = 1; length < needle.length; length++) {
                    const tail = held.data.length - length;
                    if (tail >= 0 && held.data.subarray(tail).equals(needle.subarray(0, length))
                        && chunk.data.subarray(0, needle.length - length).equals(needle.subarray(length))) {
                        mask.copy(held.data, tail, 0, length);
                        mask.copy(chunk.data, 0, length);
                        held.changed = chunk.changed = true;
                    }
                }
            release(out);
            if (!chunk)
                out.push(bytes);
            else {
                held = chunk;
                if (!begun(chunk.data) || chunk.frame.index >= chunk.frame.count - 1)
                    release(out);
            }
        };
        const join = out => out.length === 1 ? out[0] : Buffer.concat(out);
        return {
            push(bytes) {
                const out = [];
                let from = 0;
                for (let at; (at = bytes.indexOf(10, from)) >= 0; from = at + 1) {
                    const tail = bytes.subarray(from, at + 1);
                    line(parts.length ? Buffer.concat([...parts, tail]) : tail, out);
                    parts = [];
                    size = 0;
                }
                if (from < bytes.length) {
                    parts.push(bytes.subarray(from));
                    size += bytes.length - from;
                }
                // A line this long is no frame: it passes in pieces.
                if (size > WATCH_LINE_LIMIT) {
                    const whole = Buffer.concat(parts);
                    cover(whole);
                    const kept = whole.length - begun(whole);
                    release(out);
                    out.push(whole.subarray(0, kept));
                    parts = [Buffer.from(whole.subarray(kept))];
                    size = whole.length - kept;
                }
                return join(out);
            },
            end() {
                const out = [];
                release(out);
                if (parts.length) {
                    const rest = Buffer.concat(parts);
                    cover(rest);
                    out.push(rest);
                }
                parts = [];
                size = 0;
                return join(out);
            },
        };
    };
    return { text, frames };
}
// The record of one launch, under the checkout it holds. omp's output goes on to the hub as it is, except
// that a secret given to omp is masked before it is passed on or recorded; a hub that stops reading, or is
// gone, does not stop the record. end asks the launcher to stop omp.
function newRun(file, held, sessionId, addedTurn, stopping, end) {
    const token = held.token;
    const record = { token, launch_id: held.record.launch_id, session_id: sessionId, added_turn: addedTurn };
    writeMarker(file, record);
    const save = () => {
        try {
            held.beat();
            // A later launch of this job takes the record over.
            if (readMarker(file)?.token === token)
                writeMarker(file, record);
        }
        catch (error) {
            process.stderr.write(`Run record not written: ${error.message}\n`);
        }
    };
    let lost = false, stall, closed, emit;
    // Output that was given up shows the hub a lost connection once this launcher ends. It ends as soon as
    // the turn is done and recorded, or when the hub reads again, which stops omp as a reconnect would.
    let prompt = "";
    const watch = frameWatcher(record, save, stopping, () => lost && end(), () => prompt);
    const attach = (child, secret, screen) => {
        const masked = secret ? redaction(secret) : undefined;
        const frames = masked?.frames(), errors = masked?.text();
        const drop = () => {
            lost = true;
            clearTimeout(stall);
            child.stdout.resume();
            if (record.finished)
                end();
        };
        process.stdout.on("error", drop);
        process.stderr.on("error", () => { });
        emit = bytes => {
            if (!bytes.length)
                return;
            watch(bytes);
            if (lost || process.stdout.write(bytes))
                return;
            child.stdout.pause();
            stall = setTimeout(drop, Number(process.env.OMP_SUPERVISOR_STALL_MS) || STALL_LIMIT);
            process.stdout.once("drain", () => {
                clearTimeout(stall);
                if (lost)
                    end();
                else
                    child.stdout.resume();
            });
        };
        const pass = bytes => emit(screen(bytes));
        child.stdout.on("data", frames ? chunk => pass(frames.push(chunk)) : pass);
        const say = bytes => {
            if (bytes.length && process.stderr.writableLength < 1024 * 1024)
                process.stderr.write(bytes);
        };
        child.stderr.on("data", errors ? chunk => say(errors.push(chunk)) : say);
        if (masked) {
            child.stdout.on("end", () => pass(frames.end()));
            child.stderr.on("end", () => say(errors.end()));
        }
        closed = new Promise(resolve => child.on("close", resolve));
        if (child.pid) {
            record.omp = child.pid;
            // Asking Windows for omp's start time takes seconds, in which this launcher may be killed. Its
            // own start time, no later than omp's, is what finds omp's children until then.
            if (process.platform === "win32")
                held.update({ child: child.pid, child_start: processStart(process.pid) });
            held.update({ child: child.pid, child_start: processStart(child.pid) || undefined });
            save();
        }
    };
    const ended = async (code) => {
        record.exit_code = code;
        save();
        if (process.platform === "win32")
            held.update({ ended: fileTime() });
        // What the agent left in the background ends with it. The checkout stays held when that fails.
        try {
            const left = process.platform === "win32" ? killWindowsTree(ownerRoots({ child: record.omp, child_start: held.record.child_start, ended: fileTime() })) : stopMarked(`${RUN_MARKER}=${token}`);
            const [gone] = await Promise.all([left, closed]);
            if (gone)
                held.release();
        }
        catch (error) {
            process.stderr.write(`What omp left running was not stopped: ${error.message}\n`);
        }
        // Output that never reached the hub makes this a lost connection, whatever omp's exit code.
        if (lost)
            process.exit(255);
    };
    // The first prompt sent to omp is the launch's own.
    const sent = line => {
        if (record.prompt_id !== undefined || !line.includes('"prompt"'))
            return;
        try {
            const command = JSON.parse(line);
            if (command.type === "prompt") {
                record.prompt_id = command.id;
                prompt = String(command.message ?? "").trim();
            }
        }
        catch { }
    };
    return { token, attach, ended, sent, pass: bytes => emit(bytes), picked: id => { record.session_id = id; save(); } };
}
async function runExec(request, { home, header, paths }) {
    const jobId = ownedJob(paths, request);
    const marker = readMarker(paths.marker(jobId));
    notRemoving(marker, jobId);
    const { dir: checkout, gitDir, present } = checkoutOf(paths, home, jobId, marker);
    if (!present?.isDirectory())
        throw new HostError("unknown_checkout", `The checkout ${checkout} is gone.`);
    const { command = "", timeout_ms: timeout, commit_setup: commit } = request;
    if (typeof command !== "string" || command.includes("\0"))
        throw new HostError("invalid_request", "Invalid command");
    if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > 86400000)
        throw new HostError("invalid_request", "Invalid timeout_ms: use 1 millisecond to 24 hours.");
    const env = { ...process.env, ...envFileValues(request.env_file, home) };
    let result = { exit_code: 0, timed_out: false }, changed = [];
    if (command) {
        const held = await takeCheckout(paths, jobId, "exec", { hub_id: request.hub_id }, { stops: ["run", "exec", "collect"] });
        const since = processStart(process.pid);
        // Windows finds a command's processes by their parent ids, not by the token.
        const started = child => {
            const childStart = processStart(child) || since;
            held.update({ child, child_start: childStart });
            return childStart;
        };
        result = await runCommand(command, { cwd: checkout, env: { ...env, [EXEC_MARKER]: held.token }, marker: `${EXEC_MARKER}=${held.token}`, since, timeout, inputClosed: header.ended, started });
        changed = changedTracked(checkout, gitDir);
        if (commit && result.exit_code === 0 && !result.timed_out)
            commitSetup(paths, home, jobId);
        held.release();
    }
    await sendReply({ type: "exec", ...result, changed_tracked: changed });
    process.stdin.destroy();
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href)
    await runHost();
