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
        return false;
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
const GATEWAY_WAIT = 120000;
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
function renameRetrying(from, to) {
    for (let attempt = 0;; attempt++) {
        try {
            fs.renameSync(from, to);
            return;
        }
        catch (error) {
            // Windows scanners hold freshly written files open for a moment.
            if (process.platform !== "win32" || attempt >= 20 || fs.existsSync(to) || !["EPERM", "EACCES", "EBUSY"].includes(error.code))
                throw error;
            Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
        }
    }
}
function readMarker(file) {
    try {
        return JSON.parse(fs.readFileSync(file, "utf8")) || {};
    }
    catch (error) {
        return error.code === "ENOENT" ? undefined : {};
    }
}
function writeMarker(file, marker) {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const temp = `${file}.${process.pid}.tmp`;
    fs.writeFileSync(temp, `${JSON.stringify(marker)}\n`, { mode: 0o600 });
    fs.renameSync(temp, file);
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
function managedRepo(paths, key, base) {
    const repo = paths.repo(key);
    if (fs.existsSync(repo))
        return repo;
    const temp = makeTemp(path.join(path.dirname(repo), ".new."));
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
    if (run.status !== 0)
        throw new HostError("ovnfs", `ovnfs ${args.find(arg => !arg.startsWith("-"))} failed on the host: ${run.error?.message || run.stderr.trim().slice(-500) || `exit ${run.status ?? run.signal}`}`);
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
    const building = { ...marker, kind: "ovnfs", ovnfs: record, builder: [process.pid, processStart(process.pid)] };
    writeMarker(paths.marker(marker.job_id), building);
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
        try {
            removeOvnfsCheckout(home, record);
        }
        catch (left) {
            process.stderr.write(`The ovnfs checkout ${name} was not removed: ${left.message}\n`);
        }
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
        const [builder, started] = existing.builder ?? [];
        if (builder !== process.pid && sameProcess(builder, started))
            throw new HostError("busy", `Another request is still preparing the checkout of job ${jobId} on this host.`);
        if (!existing.builder) {
            const made = checkoutOf(paths, home, jobId, existing);
            if (made.present) {
                ensureSubdir(made.dir, segments);
                return reply("ovnfs", made.dir, existing.warnings);
            }
        }
        removeOvnfsCheckout(home, existing.ovnfs);
        const { kind, ovnfs, builder: _, warnings, ...plain } = existing;
        existing = plain;
    }
    const marker = existing || { ...expected, created: new Date().toISOString() };
    writeMarker(markerFile, marker);
    const jobRef = `refs/jobs/${jobId}/base`;
    let made;
    try {
        const managed = managedRepo(paths, repoKey, base);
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
        if (!existing && !lstat(checkout)) {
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
    const where = checkoutOf(paths, home, jobId, marker), { dir: checkout, gitDir } = where;
    const broken = () => new HostError("checkout_broken", `The checkout ${checkout} has no readable git repository or HEAD. Recover the files from that folder on the host.`);
    if (!where.present?.isDirectory() || !ownGitDir(marker, where))
        throw broken();
    const repo = checkoutRepo(checkout, gitDir);
    // The agent is stopped by now, so a lock left in the checkout has no owner.
    const locks = ["index.lock", "HEAD.lock"];
    const current = tryGit([...repo, "symbolic-ref", "-q", "HEAD"]).stdout.trim();
    if (current.startsWith("refs/heads/"))
        locks.push(`${current}.lock`);
    for (const lock of locks)
        fs.rmSync(path.join(gitDir, lock), { force: true });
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
    const add = tryGit(addArgs);
    if (add.status === 1) {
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
        const status = tryGit(["-C", dir, "status", "--porcelain"]);
        if (status.status !== 0 || status.stdout) {
            onlyHere = true;
            warnings.push(`The worktree ${dir.replace(/[\p{Cc}\p{Cf}\u2028\u2029]+/gu, " ")} that the agent added has uncommitted files: they are not in the result and are only there.`);
        }
    }
    // A repository inside the checkout, a submodule or one of its own, may hold work only it has.
    for (const entry of git([...repo, "ls-files", "-s", "-z"]).split("\0"))
        if (entry.startsWith("160000 ") && lstat(path.join(checkout, entry.slice(entry.indexOf("\t") + 1), ".git")))
            onlyHere = true;
    const found = extraCommits(repo, gitDir, worktrees, commit, base, setup);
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
// The checkout's id, once its marker says it belongs to the hub that asks.
function ownedJob(paths, request) {
    const jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    if (readMarker(paths.marker(jobId))?.hub_id !== hubId)
        throw new HostError("unknown_checkout", `This host has no checkout of job ${jobId} from this hub.`);
    return jobId;
}
// Whether an omp, setup or check command of the checkout is still running.
function aliveIn(paths, jobId) {
    if (runAlive(readMarker(runRecord(paths, jobId))))
        return true;
    const exec = readMarker(execRecord(paths, jobId));
    const command = `${EXEC_MARKER}=${exec?.token}`;
    if (!MARKER_ENTRY.test(command))
        return false;
    if (sameProcess(exec.launcher, exec.launcher_start))
        return true;
    return process.platform === "win32" ? windowsTree([[exec.child, exec.child_start]]).length > 0 : markedProcesses(command).length > 0;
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
// The markers of this host's checkouts; the run and exec records beside them have a dot in their name.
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
    const checkouts = markers(paths).filter(({ marker }) => marker?.hub_id === hubId).map(({ jobId, marker }) => {
        const checkout = paths.checkout(jobId);
        // An ovnfs checkout is elsewhere and shares its files with the host's copy, so it counts as nothing.
        const bytes = lstat(checkout)?.isDirectory() ? treeBytes(checkout) : 0;
        return {
            job_id: jobId, repo_key: marker.repo_key, created: marker.created, kind: marker.kind ?? "git",
            bytes, running: aliveIn(paths, jobId),
        };
    });
    return { type: "sync_list", checkouts };
}
function removeCheckout(paths, home, request) {
    const jobId = checkId(request, "job_id"), hubId = checkId(request, "hub_id");
    const markerFile = paths.marker(jobId), checkout = paths.checkout(jobId);
    const marker = readMarker(markerFile), present = lstat(checkout);
    if (!marker && !present)
        return { type: "sync_remove", removed: false };
    if (!marker || marker.hub_id !== hubId)
        throw new HostError("not_owned", `Job ${jobId} on this host does not belong to this hub, so nothing was removed.`);
    if (present && !present.isDirectory())
        throw new HostError("not_owned", `${checkout} is not a folder, so nothing was removed. Check it and delete it by hand.`);
    if (aliveIn(paths, jobId))
        throw new HostError("busy", `Something is still running in the checkout of job ${jobId}, so nothing was removed.`);
    if (marker.kind === "ovnfs")
        removeOvnfsCheckout(home, marker.ovnfs);
    removeTree(checkout);
    removeTree(launchDir(paths, jobId));
    if (fs.existsSync(paths.checkouts))
        for (const name of fs.readdirSync(paths.checkouts))
            if (name.startsWith(`.new-${jobId}.`))
                removeTree(path.join(paths.checkouts, name));
    if (HOST_ID.test(marker.repo_key) && fs.existsSync(paths.repo(marker.repo_key))) {
        const gitDir = `--git-dir=${paths.repo(marker.repo_key)}`;
        for (const ref of git([gitDir, "for-each-ref", "--format=%(refname)", `refs/jobs/${jobId}/`]).split("\n").filter(Boolean))
            git([gitDir, "update-ref", "-d", ref]);
    }
    fs.rmSync(markerFile, { force: true });
    fs.rmSync(execRecord(paths, jobId), { force: true });
    fs.rmSync(runRecord(paths, jobId), { force: true });
    fs.rmSync(promptRecord(paths, jobId), { force: true });
    // A marker is written before the managed copy is used, so another job of this repository shows here.
    // One whose marker cannot be read may be such a job.
    if (!request.keep_repo && HOST_ID.test(marker.repo_key) && markers(paths).every(other => other.marker?.repo_key && other.marker.repo_key !== marker.repo_key))
        removeTree(paths.repo(marker.repo_key));
    return { type: "sync_remove", removed: true };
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
const SYNC_OPS = {
    async hello(_request, { home, binary }) {
        const version = (command, args, env) => {
            const run = spawnSync(command, args, { env, encoding: "utf8", timeout: 10000, windowsHide: true });
            return run.status === 0 ? run.stdout.trim().split("\n")[0].trim() : "";
        };
        await sendReply({
            type: "hello", protocol: HOST_PROTOCOL, features: ["sync", "agent"], platform: process.platform, arch: process.arch, home,
            omp: version(binary, ["--version"]), git: version("git", ["--version"], gitEnv()).replace(/^git version /, ""), node: process.versions.node,
        });
    },
    async sync_have(request, { paths }) {
        const repo = paths.repo(checkId(request, "repo_key"));
        const commits = fs.existsSync(repo) ? git([`--git-dir=${repo}`, "for-each-ref", "--format=%(objectname)"]).split("\n").filter(Boolean) : [];
        await sendReply({ type: "sync_have", commits: [...new Set(commits)] });
    },
    async sync_receive(request, { home, paths, header }) {
        const temp = makeTemp(path.join(paths.tmp, "receive-"));
        let reply;
        try {
            // Read everything before refusing anything, so the hub gets the reply instead of a broken pipe.
            const bundle = path.join(temp, "in.bundle");
            reply = receiveCheckout(paths, home, request, bundle, await spoolStdin(bundle, header));
        }
        finally {
            removeTree(temp);
        }
        await sendReply(reply);
    },
    async sync_collect(request, { home, paths }) {
        const temp = makeTemp(path.join(paths.tmp, "collect-"));
        try {
            const bundle = path.join(temp, "out.bundle");
            const reply = collectCheckout(paths, home, request, bundle);
            await sendReply(reply);
            if (reply.bytes > 0)
                for await (const chunk of fs.createReadStream(bundle))
                    await send(chunk);
        }
        finally {
            removeTree(temp);
        }
    },
    async agent_prompt(request, { paths, header }) {
        const temp = makeTemp(path.join(paths.tmp, "prompt-"));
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
            renameRetrying(file, promptRecord(paths, jobId));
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
        await sendReply(removeCheckout(paths, home, request));
    },
    async exec(request, context) {
        await runExec(request, context);
    },
    async job_state(request, { home, binary, paths }) {
        const jobId = ownedJob(paths, request), id = request.session_id;
        if (id !== undefined && (typeof id !== "string" || !SESSION_ID.test(id)))
            throw new HostError("invalid_request", "Invalid session_id");
        const facts = id ? sessionFacts(binary, home, id, runAlive(readMarker(runRecord(paths, jobId)))) : {};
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
        const jobId = ownedJob(paths, request);
        const record = readMarker(runRecord(paths, jobId));
        const stopped = !record || await stopRun(record);
        // A setup or check command whose launcher died is left over too.
        await stopEarlierExec(execRecord(paths, jobId));
        await sendReply({ type: "job_stop", stopped });
    },
};
async function runSyncOp(request, context) {
    process.stdout.on("error", () => { });
    process.stderr.on("error", () => { });
    // Only sync_receive and agent_prompt read past the first line.
    // exec keeps it open: closing it ends the command.
    if (request.op !== "sync_receive" && request.op !== "agent_prompt" && request.op !== "exec")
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
    let lines, child, run, deadline, killTimer, closing = false, timedOut = false;
    let gate, gateFailed = false;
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
        if (closing || !child)
            return;
        if (Buffer.byteLength(line) > 16 * 1024 * 1024) {
            process.stderr.write("RPC frame exceeds limit\n");
            stop();
            return;
        }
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
    const openGate = (confirmed, secret) => {
        const giveUp = Date.now() + (Number(process.env.OMP_SUPERVISOR_GATEWAY_WAIT_MS) || GATEWAY_WAIT);
        gate = { held: [] };
        gate.poll = setInterval(() => {
            const outcome = readOptional(confirmed);
            if (!outcome && Date.now() < giveUp)
                return;
            const { held } = gate;
            closeGate();
            if (outcome === "routed") {
                if (!closing)
                    held.forEach(deliver);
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
            if (options.args.includes("--parent-session-id") && !supportsParentSessionId(binary)) {
                process.stderr.write("OMP does not accept --parent-session-id; launching without session lineage\n");
                options.args = withoutParentSessionId(options.args);
            }
            const at = options.args.indexOf("--session-id");
            if (at >= 0 && !ompAtLeast(binary, [19, 4, 2]))
                options.args.splice(at, 2);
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
                const paths = hostPaths(home);
                const record = runRecord(paths, ownedJob(paths, input));
                const earlier = readMarker(record);
                // A connection lost unnoticed leaves the earlier omp on this session.
                if (earlier && !await stopRun(earlier))
                    throw new HostError("busy", "An earlier omp of this job is still running on the host and did not stop.");
                if (closing)
                    return;
                run = newRun(record, input.session_id || (options.args.includes("--session-id") ? input.session_id_new : ""), () => closing);
                process.on("SIGHUP", stop);
                jobDir = launchDir(paths, input.job_id);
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
            if (run)
                env[RUN_MARKER] = run.token;
            if (gateway)
                env[GATEWAY_TOKEN_ENV] = gateway.token;
            child = spawn(binary, options.args, { cwd: options.cwd, env, stdio: ["pipe", "pipe", run ? "pipe" : "inherit"], detached: process.platform !== "win32", windowsHide: true });
            // On Windows a spawn that fails also breaks its pipes, which unheard would end the launcher.
            child.stdout?.on("error", () => { });
            child.stderr?.on("error", () => { });
            if (run)
                run.attach(child, gateway?.token);
            else
                child.stdout.pipe(process.stdout);
            if (routing)
                openGate(routing.confirmed, gateway.token);
            child.on("error", error => { process.stderr.write(`OMP launch failed: ${error.message}${process.platform === "win32" && options.cwd.length >= 248 ? `. Windows cannot start a process in a folder with a path of ${options.cwd.length} characters; start the job from a folder higher up.` : ""}\n`); process.exitCode = 1; lines?.close(); process.stdin.destroy(); clearTimeout(deadline); closeGate(); });
            child.on("exit", code => { clearTimeout(deadline); clearTimeout(killTimer); closeGate(); lines?.close(); process.stdin.destroy(); process.exitCode = timedOut ? 124 : gateFailed ? 1 : code ?? 1; run?.ended(process.exitCode); });
            child.stdin.on("error", stop);
            deadline = setTimeout(() => { timedOut = true; process.stderr.write("Remote agent deadline exceeded\n"); stop(); }, options.timeout);
            if (!header.ended) {
                if (header.rest.length)
                    process.stdin.unshift(header.rest);
                lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
                lines.on("line", forward);
                process.stdin.on("end", stop);
            }
        }
    }
    catch (error) {
        process.stderr.write(`Remote launch rejected: ${error.message}\n`);
        process.exitCode = 1;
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
// The processes of this user whose environment holds exactly this NAME=token entry, this one excluded.
function markedProcesses(entry) {
    const pids = [];
    if (process.platform === "linux") {
        const wanted = Buffer.from(`\0${entry}\0`);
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
            if (environ.includes(wanted) || environ.subarray(0, wanted.length - 1).equals(wanted.subarray(1)))
                pids.push(Number(name));
        }
    }
    else {
        const run = spawnSync("ps", ["-Eww", "-A", "-o", "pid=,command="], { encoding: "utf8", timeout: 10000, maxBuffer: 64 * 1024 * 1024 });
        if (run.status !== 0)
            return pids;
        for (const line of run.stdout.split("\n")) {
            const words = line.trim().split(/\s+/);
            if (words.indexOf(entry, 1) > 0)
                pids.push(Number(words[0]));
        }
    }
    return pids.filter(pid => pid > 1 && pid !== process.pid);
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
function execRecord(paths, jobId) {
    return path.join(paths.root, "jobs", `${jobId}.exec.json`);
}
// After a dropped connection the earlier command can still be running in this checkout, with or
// without the launcher that started it.
async function stopEarlierExec(record) {
    const { token, child, child_start: childStart } = readMarker(record) ?? {};
    if (typeof token !== "string")
        return;
    const entry = `${EXEC_MARKER}=${token}`;
    if (!MARKER_ENTRY.test(entry))
        return;
    if (process.platform === "win32" ? !await killWindowsTree([[child, childStart]]) : !await stopMarked(entry))
        throw new HostError("busy", "An earlier setup or check command of this job is still running on the host and did not stop.");
}
// Windows shows no environment, but keeps a process's parent id after the parent is gone: the tree
// below a root is found by those ids. A child is never older than its parent, which tells it from the
// child of an earlier process with that id. A process whose parent is gone and was not a root itself
// cannot be found. roots are [pid, start time] pairs.
function windowsTree(roots) {
    const run = spawnSync("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command",
        "Get-CimInstance Win32_Process | ForEach-Object { if ($_.CreationDate) { \"$($_.ProcessId) $($_.ParentProcessId) $($_.CreationDate.ToFileTimeUtc())\" } }"], { encoding: "utf8", timeout: 30000, maxBuffer: 16 * 1024 * 1024, windowsHide: true });
    if (run.status !== 0)
        throw new HostError("host_error", "The processes of this host cannot be listed, so none was stopped.");
    const rows = run.stdout.split("\n").filter(Boolean).map(line => {
        const [pid, parent, start] = line.trim().split(" ");
        return { pid: Number(pid), parent: Number(parent), start: BigInt(start) };
    });
    const found = new Map(), queue = [];
    for (const [pid, start] of roots) {
        if (!Number.isSafeInteger(pid) || pid <= 4 || !/^\d+$/.test(start ?? ""))
            continue;
        const live = rows.find(row => row.pid === pid);
        // The listing's times are cut to microseconds.
        const same = live && live.start / 10n === BigInt(start) / 10n;
        if (same)
            found.set(pid, live);
        // A later process with this id ends the root's own children.
        queue.push({ pid, after: BigInt(start) / 10n * 10n, before: live && !same ? live.start : undefined });
    }
    for (const { pid, after, before } of queue)
        for (const row of rows)
            if (row.parent === pid && row.start >= after && (before === undefined || row.start < before) && !found.has(row.pid) && row.pid !== process.pid) {
                found.set(row.pid, row);
                queue.push({ pid: row.pid, after: row.start });
            }
    return [...found.keys()];
}
async function killWindowsTree(roots) {
    for (let attempt = 0; attempt < 5; attempt++) {
        const pids = windowsTree(roots);
        if (!pids.length)
            return true;
        for (const pid of pids)
            try {
                process.kill(pid, "SIGKILL");
            }
            catch { }
        await new Promise(resolve => setTimeout(resolve, 200));
    }
    return !windowsTree(roots).length;
}
// Runs one command, streaming its output, until it ends, its time is up, or the input or connection
// closes. It returns only when the command's whole process tree is gone.
function runCommand(command, { cwd, env, marker, since, timeout, inputClosed, started }) {
    return new Promise((resolve, reject) => {
        const child = process.platform === "win32"
            ? spawn("cmd.exe", ["/d", "/s", "/c", `"${command}"`], { cwd, env, stdio: ["ignore", "pipe", "pipe"], windowsHide: true, windowsVerbatimArguments: true })
            : spawn("sh", ["-c", command], { cwd, env, stdio: ["ignore", "pipe", "pipe"], detached: true });
        if (child.pid)
            started(child.pid);
        let stopping, timedOut = false, paused = false;
        // The group kill misses what left the group; the marker finds it. On Windows taskkill misses the
        // children of a command that already ended; their parent id finds them.
        const stop = () => stopping ??= killTree(child.pid).then(() => process.platform === "win32" ? killWindowsTree([[child.pid, since]]) : stopMarked(marker));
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
            // Whatever the command left in the background ends with it.
            await stop();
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
function runEntry(record) {
    const entry = `${RUN_MARKER}=${record?.token}`;
    return MARKER_ENTRY.test(entry) ? entry : "";
}
function runAlive(record) {
    const entry = runEntry(record);
    return Boolean(entry) && (sameProcess(record.launcher, record.launcher_start) || sameProcess(record.omp, record.omp_start) || markedProcesses(entry).length > 0);
}
// What the host knows about the omp it last started for a checkout.
export function runState(jobId, home = os.homedir()) {
    const record = HOST_ID.test(jobId) ? readMarker(runRecord(hostPaths(home), jobId)) : undefined;
    if (!runEntry(record))
        return { state: "unknown" };
    const { session_id, report, stop_reason, error, code, forked, exit_code } = record;
    return { state: record.finished ? "finished" : runAlive(record) ? "running" : "stopped", session_id, report, stop_reason, error, code, forked, exit_code };
}
// Ends the launcher and omp of a record, and reports whether nothing of them is left.
async function stopRun(record) {
    const entry = runEntry(record);
    if (!entry)
        return true;
    const launcher = () => sameProcess(record.launcher, record.launcher_start);
    const omp = () => sameProcess(record.omp, record.omp_start);
    const left = async (milliseconds) => {
        for (let waited = 0; waited < milliseconds && launcher(); waited += 100)
            await new Promise(resolve => setTimeout(resolve, 100));
        return launcher();
    };
    const signal = name => {
        try {
            process.kill(record.launcher, name);
        }
        catch { }
    };
    // Windows has no signal the launcher could catch, and its omp may have left children behind.
    if (process.platform === "win32")
        return await killWindowsTree([[record.launcher, record.launcher_start], [record.omp, record.omp_start]]);
    // The launcher first: it ends omp the way it does when the hub closes the connection.
    if (launcher()) {
        signal("SIGTERM");
        if (await left(8000))
            signal("SIGKILL");
    }
    if (omp())
        await killTree(record.omp);
    const unmarked = await stopMarked(entry);
    return unmarked && !await left(2000) && !omp();
}
function assistantText(message) {
    return messageText(message.content).slice(0, WATCH_TEXT_LIMIT);
}
// Follows omp's frames as they pass and keeps the session id and the last finished turn in the record.
function frameWatcher(record, save, stopping) {
    let parts = [], size = 0, skipping = false, endChunk = "", report = "", stopReason = "", failure = "";
    const note = message => {
        if (message?.role !== "assistant")
            return;
        report = assistantText(message) || report;
        stopReason = message.stopReason || "";
        failure = stopReason === "error" || stopReason === "aborted"
            ? String(message.errorMessage || `Inference ended with ${stopReason}`).slice(0, WATCH_TEXT_LIMIT) : "";
    };
    const finish = () => {
        // A turn cut off because the launcher is ending omp did not finish.
        if (stopReason === "aborted" && stopping())
            return;
        Object.assign(record, { finished: true, report, stop_reason: stopReason, error: failure });
        save();
    };
    const line = bytes => {
        // The first type is the frame's own; message_update, the bulk of the stream, is skipped unparsed.
        const type = /"type":"([a-z_]+)"/.exec(bytes.toString("latin1", 0, 160))?.[1];
        if (!WATCHED_FRAMES.has(type) || type === "response" && !bytes.includes('"get_state"'))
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
            note(Array.isArray(frame.messages) ? frame.messages.findLast(message => message?.role === "assistant") : undefined);
            finish();
        }
        else if (frame.status === "error") {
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
// The marker and record of one launch. omp's output goes on to the hub as it is, except that a secret
// given to omp is masked before it is passed on or recorded; a hub that stops reading, or is gone, does
// not stop the record.
function newRun(file, sessionId = "", stopping) {
    const token = randomBytes(16).toString("hex");
    const record = { token, launcher: process.pid, launcher_start: processStart(process.pid), session_id: sessionId };
    writeMarker(file, record);
    const save = () => {
        try {
            // A later launch of this job takes the record over.
            if (readMarker(file)?.token === token)
                writeMarker(file, record);
        }
        catch (error) {
            process.stderr.write(`Run record not written: ${error.message}\n`);
        }
    };
    const watch = frameWatcher(record, save, stopping);
    let lost = false, stall, closed;
    const attach = (child, secret) => {
        const masked = secret ? redaction(secret) : undefined;
        const frames = masked?.frames(), errors = masked?.text();
        const drop = () => {
            lost = true;
            clearTimeout(stall);
            child.stdout.resume();
        };
        process.stdout.on("error", drop);
        process.stderr.on("error", () => { });
        const emit = bytes => {
            if (!bytes.length)
                return;
            watch(bytes);
            if (lost || process.stdout.write(bytes))
                return;
            child.stdout.pause();
            stall = setTimeout(drop, Number(process.env.OMP_SUPERVISOR_STALL_MS) || STALL_LIMIT);
            process.stdout.once("drain", () => { clearTimeout(stall); child.stdout.resume(); });
        };
        child.stdout.on("data", frames ? chunk => emit(frames.push(chunk)) : emit);
        const say = bytes => {
            if (bytes.length && process.stderr.writableLength < 1024 * 1024)
                process.stderr.write(bytes);
        };
        child.stderr.on("data", errors ? chunk => say(errors.push(chunk)) : say);
        if (masked) {
            child.stdout.on("end", () => emit(frames.end()));
            child.stderr.on("end", () => say(errors.end()));
        }
        closed = new Promise(resolve => child.on("close", resolve));
        if (child.pid) {
            record.omp = child.pid;
            // Asking Windows for omp's start time takes seconds, in which this launcher may be killed. Its
            // own start time, no later than omp's, is what finds omp's children until then.
            if (process.platform === "win32") {
                record.omp_start = record.launcher_start;
                save();
            }
            record.omp_start = processStart(child.pid) || record.omp_start;
            save();
        }
    };
    const ended = async (code) => {
        record.exit_code = code;
        save();
        // What the agent left in the background ends with it. Windows shows no marker, and what still runs
        // there keeps the checkout from being removed.
        const left = process.platform === "win32" ? killWindowsTree([[record.omp, record.omp_start]]) : stopMarked(`${RUN_MARKER}=${token}`);
        await Promise.all([left, closed]);
        // Output that never reached the hub makes this a lost connection, whatever omp's exit code.
        if (lost)
            process.exit(255);
    };
    return { token, attach, ended };
}
async function runExec(request, { home, header, paths }) {
    const jobId = ownedJob(paths, request);
    const { dir: checkout, gitDir, present } = checkoutOf(paths, home, jobId, readMarker(paths.marker(jobId)));
    if (!present?.isDirectory())
        throw new HostError("unknown_checkout", `The checkout ${checkout} is gone.`);
    const { command = "", timeout_ms: timeout, commit_setup: commit } = request;
    if (typeof command !== "string" || command.includes("\0"))
        throw new HostError("invalid_request", "Invalid command");
    if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > 86400000)
        throw new HostError("invalid_request", "Invalid timeout_ms: use 1 millisecond to 24 hours.");
    const env = { ...process.env, ...envFileValues(request.env_file, home) };
    let result = { exit_code: 0, timed_out: false };
    if (command) {
        const record = execRecord(paths, jobId);
        await stopEarlierExec(record);
        const token = randomBytes(16).toString("hex");
        const owner = { token, launcher: process.pid, launcher_start: processStart(process.pid) };
        writeMarker(record, owner);
        // Windows finds a command's processes by their parent ids, not by the token.
        const started = child => writeMarker(record, { ...owner, child, child_start: processStart(child) || owner.launcher_start });
        try {
            result = await runCommand(command, { cwd: checkout, env: { ...env, [EXEC_MARKER]: token }, marker: `${EXEC_MARKER}=${token}`, since: owner.launcher_start, timeout, inputClosed: header.ended, started });
        }
        finally {
            if (readMarker(record)?.token === token)
                fs.rmSync(record, { force: true });
        }
    }
    const changed = command ? changedTracked(checkout, gitDir) : [];
    if (command && commit && result.exit_code === 0 && !result.timed_out)
        commitSetup(paths, home, jobId);
    await sendReply({ type: "exec", ...result, changed_tracked: changed });
    process.stdin.destroy();
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href)
    await runHost();
