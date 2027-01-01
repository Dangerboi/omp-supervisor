# omp-supervisor

`omp-supervisor` is a durable job control plane for [omp](https://github.com/can1357/oh-my-pi) sessions. It spawns jobs on your local host, on remote machines over SSH, on vendor cloud agents, and on self-hosted agent servers. You can steer running jobs, continue finished jobs in the same session, run recurring cron prompts, and send messages between live `omp` sessions. Jobs keep running after the session that started them exits.

Three concepts stay separate across every tool:

- **Launch machines (`machines`):** Configured targets where a new job can run, identified by an exact machine ID such as `mac` or `devin`.
- **Supervisor jobs (`sub_...`):** Durable runs started with `remote` op `spawn` (MCP tool `run`) or `cron`. You can inspect, steer, extend, cancel, and read results from them.
- **Registered agents (`agt_...`):** Independently opened `omp` sessions enrolled in the live agent registry (`remote` op `list`, MCP tool `agents`). You can inspect them and send prompts to them, not launch or cancel them.

## Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Working with jobs](#working-with-jobs)
- [Machines](#machines)
- [Access policy](#access-policy)
- [Model policy](#model-policy)
- [Job tools, cost limits, and backend options](#job-tools-cost-limits-and-backend-options)
- [Cron and schedules](#cron-and-schedules)
- [Registry, multi-host hubs, and auth](#registry-multi-host-hubs-and-auth)
- [Configuration reference](#configuration-reference)
- [Troubleshooting](#troubleshooting)
- [Build from source and license](#build-from-source-and-license)

## Install

### Plugin install

Install the plugin inside `omp`:

```sh
omp plugin marketplace add Xytronix/omp-supervisor
omp plugin install omp-supervisor@omp-supervisor
```

For single-host use, no extra configuration is required. On your first interactive session, the extension downloads the `supervisor` binary for your platform (`linux`, `darwin`, or `windows` on `amd64` or `arm64`), verifies its checksum against the release `SHA256SUMS`, starts the service on `127.0.0.1:18200`, and writes `~/.omp/agent/supervisor-connection.json`. Later sessions reuse the running service and restart it if it stops.

- Set `SUPERVISOR_BOOTSTRAP=0` to disable automatic binary download and local startup.
- Headless sessions (print mode, RPC mode, and subagents) skip bootstrap and agent registration unless `SUPERVISOR_AGENT_FORCE=1` is set.
- If a standalone extension already exists at `~/.omp/agent/extensions/supervisor-agent.js`, the plugin stays inactive and displays a warning so the session is not registered twice. Delete that file or uninstall the plugin to keep one copy.
- The plugin does not mount the Supervisor MCP server into sessions: the `remote` and `cron` tools cover its operations over HTTP. To call the raw MCP tools anyway, add `<SUPERVISOR_URL>/mcp` to your own `omp` MCP configuration.

### Server binary

Prebuilt binaries for Linux, macOS, and Windows are published on the [GitHub releases](https://github.com/Xytronix/omp-supervisor/releases) page. You can also build the binary directly from `plugins/supervisor/src` (see [Build from source and license](#build-from-source-and-license)).

When you start the binary yourself without the plugin wrapper, it listens on `127.0.0.1:8000` by default (`FASTMCP_HOST` and `FASTMCP_PORT`). When the plugin starts the binary, it sets `FASTMCP_PORT` from `SUPERVISOR_PORT` (default `18200`).

Before going back to an older release, let synced jobs finish and collect their work. An older hub does not know about them: it marks a running one as failed and forgets that it was synced, so its work is never fetched, also after you update again.

### Connection file

Clients read `~/.omp/agent/supervisor-connection.json` at every session start. Keep this file private (`0600` on Unix, owner-only on Windows) and never commit it.

```json
{
	"url": "http://127.0.0.1:18200",
	"token": "<hub registry token>",
	"machine": "workstation",
	"caller_token": "<optional caller token for policy.json>"
}
```

Precedence for each setting:

- **Hub URL:** `SUPERVISOR_URL` overrides `url` in `supervisor-connection.json`, which overrides the local plugin hub address.
- **Registry token:** `SUPERVISOR_TOKEN` overrides `token` in `supervisor-connection.json`, which overrides the local hub's `registry-token` file (local hub mode only).
- **Caller token:** `SUPERVISOR_CALLER_TOKEN` overrides `caller_token` in `supervisor-connection.json`.
- **MCP endpoint:** `SUPERVISOR_MCP_URL` overrides the `omp` setting `supervisor.mcpUrl`, which overrides `<url>/mcp`. The extension sends the registry bearer token only when the MCP endpoint shares the hub URL's origin.

### Windows

Hubs, clients, and SSH spawn targets all run on Windows. Bootstrap downloads `supervisor-windows-amd64.exe` or `supervisor-windows-arm64.exe` and starts it without a console window. For a Windows spawn target, enable the OpenSSH server, install Node.js 18 or newer, and install `omp` at `%LOCALAPPDATA%\omp\omp.exe` (or set `OMP_BIN`). For jobs with `sync`, also install Git and read [Windows hosts](#windows-hosts).

## Quick start

Start an interactive `omp` session after installing the plugin.

1. Verify that the local hub is running:

```text
/supervisor status
```

You should see mode `hub-local` (or `client` on a remote client), `health: healthy`, `remote tool: registered by this plugin` (or `native remote tool` if your `omp` build ships its own), and an `agt_...` agent ID.

2. Inspect the configured launch machines:

Ask `omp` to run `remote` with `op: "machines"`. On a fresh install, this lists your local host as the default launch target.

3. Spawn your first durable job:

Ask `omp` to run `remote` with `op: "spawn"`, for example:

```json
{
	"op": "spawn",
	"message": "Inspect this repository and summarize the test layout.",
	"cwd": "/path/to/repo",
	"maxTime": "30m"
}
```

The tool returns a receipt with a `sub_...` job ID. Do not poll `status` or `result`: the plugin delivers the final result automatically once the job settles.

4. Follow or inspect the run:

- Run `/supervisor jobs` to list jobs started by this session.
- Run `/supervisor transcript <job id or name>` to open a full-screen live transcript viewer (`q` or `Esc` closes it, arrows and `PgUp`/`PgDn` scroll, `End` follows live).
- Ask `omp` for `remote` with `op: "result"` and `to: "<sub_id>"` to fetch a completed job's report later (for example after a print-mode session exits).

## Working with jobs

### The `remote` tool

The plugin registers a `remote` tool with 20 operations mapped to the Supervisor MCP server:

| Category | Operations | Notes |
| --- | --- | --- |
| Discovery | `machines`, `models`, `jobs` | `machines` lists launch targets or backend inventories. `models` queries roles, fallback chains, and model IDs on a host. `jobs` pages retained jobs newest first. |
| Job lifecycle | `spawn`, `status`, `result`, `events`, `cancel`, `extend`, `link` | Job ops take an exact `sub_` ID in `to`. `cancel` also accepts `scheduleId` to drop a pending follow-up. |
| Mid-run and follow-up | `steer`, `message`, `schedule` | `steer` and `message` send input into a running job or continue a finished one. `schedule` queues a new job to run after `to` finishes. |
| Subagents of a job | `subagents` | Lists, reads, messages, or stops the subagents that a job started itself. See [Subagents of a job](#subagents-of-a-job). |
| Synced jobs | `checkouts` | Lists the checkouts that synced jobs keep on their hosts, or removes one with `action: "remove"`. See [Cleaning up checkouts](#cleaning-up-checkouts). |
| Live sessions | `list`, `agent`, `prompt` | `list` lists registered `agt_` sessions and running steerable jobs. `agent` inspects one session, or one earlier prompt with `requestId`. `prompt` sends a message to an `agt_` agent. |
| Saved transcripts | `sessions`, `session` | `sessions` searches saved local `omp` sessions. `session` reads one conversation by `sessionId`. |

If your `omp` build already provides a native `remote` tool, the plugin leaves it in place and disables its own job tracker so jobs are not tracked twice. In that case, `/supervisor jobs` reads this session's jobs directly from the hub.

### Subagents of a job

A remote `omp` job can start subagents of its own. They never show up in the agent list or the job tracker; look at them when you need to with op `subagents` and the job's `sub_` ID in `to`:

- **`action: "list"`** (default) shows each subagent's ID, task, model, status, and times, including finished ones. Subagents started by other subagents are listed too, with IDs such as `Worker.Nested`.
- **`action: "read"`** with `subagentId` returns the transcript page by page. Pass `next` back as `after` while `more` is true. A single message longer than a page is cut and marked `truncated`.
- **`action: "steer"`** with `subagentId` and `message` sends a message to a running subagent, with your agent ID in front of it.
- **`action: "cancel"`** with `subagentId` stops that subagent. The job keeps running. `cancelled: false` means nothing was stopped.

Only the job's own and linked parents can use these actions. After the job ends, `list` still works from the Supervisor's own record of up to 200 subagents per job; `live` is then `false`, and a subagent shown as `running` was cut off by the end of the job. The other actions need the job to be running. `omp` may refuse to steer or cancel a subagent that is between two turns; try again a moment later.

This needs v0.13.0 or later on the hub and a job that started after the hub was updated. Agent backends such as Devin and print-mode jobs return an error.

### Asking another agent for an answer

A plain `prompt` only delivers a message. `waitFor: "delivered"` (default) waits until the agent picked it up and `waitFor: "ack"` until it acknowledged it; neither returns an answer. To get the agent's answer:

- **Wait for it:** `waitFor: "reply"` waits 120 seconds by default; `waitSeconds` changes that, up to 300.
- **Fetch it later:** `expectReply: true` with `waitFor: "none"` returns at once with a `request_id`. Read the answer with op `agent`, the same `to`, and `requestId`.

If no answer arrives in time, the result shows the request ID and that the reply is pending; fetch it the same way instead of asking again. Both options use mode `follow_up`, and any other `mode` is refused. The hub and the answering agent's plugin need v0.12.0 or later. `grok-*` webhook peers always answer, with or without these options.

### Retrying a launch and receiving completion

Give `remote` `spawn` or `schedule` an `idempotencyKey` when you need to retry after losing a response. Reuse the key with the same arguments to retrieve the original job or schedule. Changing the request under the same key is an error. Keys are scoped to the caller and operation. Anonymous callers share a scope, so use a project-specific prefix. If the hub cannot confirm what happened before a crash, inspect `jobs` rather than launching a duplicate.

To request a notification, set `notifyOnCompletion: true` and `parentAgentId` to a configured webhook ID or an exact registered agent or session ID. Agent delivery requires permission to prompt the recipient. The hub persists pending notifications and retries failed deliveries across restarts. Webhook consumers should deduplicate on `event_id`, since delivery is at least once.

Direct MCP clients can check `capabilities` before asking `run` or `schedule` for `idempotency_key`, `notify_on_completion` and `completion_target`. The target is separate from the job's `parent_agent_id` linkage. The plugin refuses an unsupported keyed launch rather than silently dropping the key.

Based on [Blyzer's keyed launches and completion callbacks](https://github.com/blyzer/omp-supervisor/pull/1).

### Live tracking and transcripts

Spawned jobs are tracked by the session that started them. The plugin selects the first available integration:

- **`ctx.agents` (external-agent API of forked `omp` builds):** Each job appears as a subagent in the roster and HUD. Its transcript opens in the transcript viewer, `wait` blocks on it, cancelling it cancels the remote job, and messages to `agent://<id>` steer or follow up on the job.
- **`ctx.startAgent` (`omp` 19.4.9 and later):** Each job appears as a subagent in the roster, Agent Hub, and HUD, with its result readable through `agent://<id>`, its transcript through `history://<id>`, and its tokens and cost counted from its messages. `wait` blocks on it, cancelling it cancels the remote job, and messages to `agent://<id>` while it runs steer the job. A message after the job ended continues its session as a new job that the same subagent tracks, adding to the same transcript. When the session ends, the job keeps running on the hub.
- **`ctx.asyncJobs` (forked builds) or `ctx.startAsyncJob` (`omp` 19.4.9 and later):** Each job appears in `wait` and the job list with a live progress line showing the current tool or last assistant line and observed model. Cancelling it cancels the remote job; ending the session leaves it running.
- **Any other `omp` build:** The plugin polls running jobs, displays progress in a widget, and delivers each result as a follow-up message that starts a new turn. Print-mode sessions may exit before a job finishes; fetch the output later with `remote` op `result`.

The session stores only job IDs, wave names, and event cursors, so resuming a session restores job and wave tracking, including jobs that kept running while `omp` was closed.

### Steering, continuing, and deadlines

- **Mid-run steering:** `steer` (alias `message`) delivers input to a running RPC job. Set `mode` to `steer` (default, interrupts the current turn), `aside` (lands at a step boundary without aborting the active tool batch), or `follow_up` (runs when the agent would otherwise finish). `aside` needs an `omp` build that supports it for jobs; stock `omp` does not report that support, so use `steer` or `follow_up` there. Print-mode jobs and jobs whose hub restarted cannot be steered mid-run. A message to a [synced job](#running-a-job-on-a-copy-of-your-files) that is preparing, in setup, waiting for a host or reconnecting is kept and delivered once when its agent takes input. A message to any other job that is still starting waits for its omp to take the first prompt, at most 25 seconds in all, and is otherwise refused as not sent; send it again. A message that omp has not answered within that time may still arrive.
- **Continuing finished jobs:** Sending `steer` or `message` to a finished `omp` job (`done`, `error`, or `canceled`) launches a new job that resumes the original session (`-r`), inheriting machine, `cwd`, model selector, effort, tool limits, and `maxTime`. Sending to an older link in a continuation chain walks forward to the newest link.
- **Deadlines and `extend`:** Remote `omp` jobs and agent backend jobs default to `maxTime: "6h"` (local `omp` jobs without `max_time` have no limit). Valid durations run from `1s` to `24h`. Use `extend` with `to` and either `maxTime` (new total limit from start, such as `8h`) or `add` (added to the current deadline, such as `2h`). When a deadline expires, the Supervisor aborts the job with status `error`, exit code `124`, and `termination_reason` set to `timed_out`.

### Waves and linked parents

- **Waves:** Pass the same `wave` name on back-to-back `spawn` calls to group them. Results stay held until the last member of the wave settles, then arrive together in spawn order: as one follow-up, or, when jobs run as `ctx.startAgent` subagents or `ctx.startAsyncJob` jobs, as back-to-back job results (`wait` on a member blocks until the wave is released). Failed members deliver their errors with the rest; a cancelled member releases the wave. Spawning again with the same name after release starts a new wave.
- **Linked parents:** Pass `parents` (an array of root session IDs) on `spawn`, or call `link` later with the owning parent identity, so other root sessions also observe the job and receive its result. Job-scoped calls carry the caller's session ID as proof: `steer`, `message`, `cancel`, and `extend` from a session outside the job's owning and linked parents are refused.

### Captures and events

The `events` tool reads a job's RPC stream with resumable byte cursors (`after`, `limit`).

- **Coalescing:** `SUPERVISOR_CAPTURE_COALESCE_MS` (default `1000`, range `0..60000`) keeps at most one `tool_execution_update` and one `tool_stream_update` snapshot per tool call per window, flushing held snapshots before boundaries and EOF. Set `0` for a byte-exact log.
- **Compression:** Once a job ends and its capture drains, `<job_id>.log` is replaced with an indexed multi-member gzip file `<job_id>.log.gz` (`SUPERVISOR_CAPTURE_COMPRESS=0` disables this). Byte cursors stay valid across compression because member headers store uncompressed offsets.
- **Off-host archive:** Set `SUPERVISOR_CAPTURE_ARCHIVE_TARGET` (`user@host:/abs/path`) to archive acknowledged captures over SSH after verification and remove local copies. Set `SUPERVISOR_CAPTURE_ARCHIVE_RETENTION_DAYS` (default `30`, range `1..365`) for expiry, and `SUPERVISOR_CAPTURE_FORBIDDEN` to block an archive path subtree.

### Running a job on a copy of your files

`sync` runs a job on an SSH host in its own checkout, made from a snapshot of your repo. Taking the snapshot does not change your branch, index or files. A job that ends `done` [lands](#landing) as one commit on the branch it started from, if the merge is clean and the checks pass. Otherwise its work waits on the branch `supervisor/<job id>`. Nothing is pushed.

You need:

- A hub newer than 0.13.0, and a session on the hub's own machine, because the hub reads your files.
- `git` 2.40 or newer and [`gitleaks`](https://github.com/gitleaks/gitleaks) on the hub's machine.
- An SSH `omp` host with `git` and the current launcher. Update the launcher by running `/supervisor target add <name> <sshHost>` again on the hub host, with the same flags as before. This rewrites the host's entry in `machines.json` and keeps the other settings in it, `policy` included.

#### Turn a repo on

`sync` is off for every repo until you turn it on. Run this in a session inside the repo:

```text
/supervisor repo on
/supervisor repo show
/supervisor repo off
/supervisor repo offload when_full|remote_first|on_request
```

Each command also takes a folder, for example `/supervisor repo on ~/code/app`. `repo on` adds the repo to your private file `~/.omp/supervisor/repos.json`. Linked worktrees share the entry of their repo. So does an `ovnfs` checkout, which counts as the folder it was opened on: its work comes back into the checkout. Keep the checkout until its jobs have ended: `ovnfs rm` takes its git directory along, and then the work stays on the host. `repo show` prints whether `sync` is on, the [offload](#subagents-on-other-hosts) mode, the setup and check commands, and the file each comes from. Turning a repo on also lets `task` move subagents to other hosts when this machine is full.

#### First job

Ask `omp` to run `remote` with:

```json
{ "op": "spawn", "machine": "buildbox", "sync": true, "message": "Fix the failing parser test." }
```

`cwd` is a folder inside your repo on the hub's machine. It defaults to the session's working directory, and the job starts in the same subfolder. The call returns once the snapshot is taken and checked, which can take several minutes; the plugin waits up to 10 and shows a progress line. Your later edits are not part of the job.

When the job ends, its result lists the warnings and ends with where the work is: the commit it landed as, or the branch and the command that shows the changes.

```text
Its work waits on supervisor/<job id> because <reason>; see it with `git diff <base>..supervisor/<job id>`.
```

`sync` also takes an object:

| Option | Effect |
| --- | --- |
| `{"from": "commit"}` | Sends your current commit without uncommitted changes. |
| `{"land": "branch"}` | Never lands; the work waits on its branch. The default is `"auto"`. |
| `{"land": "apply"}` | Writes the change into the folder at `cwd` as [uncommitted edits](#how-the-work-comes-back-into-the-folder) instead of committing it, while the folder is on the branch the job started from. |
| `{"allow_large": true}` | Skips the [size limit](#secret-scan-and-size-limit) for this launch. |
| `{"needs": ["gpu"]}` | What the host must have, besides the repo's `needs`. With `machine: "auto"` the hub [chooses by it](#let-the-hub-choose-the-host); a named machine [that lacks something](#when-a-host-lacks-a-program) is refused. |
| `{"allow_missing": true}` | Start on a named machine although it lacks a need. Only after the user agreed. |

While the job is `running`, `sync.phase` in `status` shows what it is doing. `/supervisor jobs` shows it too, except for `working`.

| Phase | Meaning |
| --- | --- |
| `waiting for host` | The host [does not answer](#when-a-host-does-not-answer); nothing has been sent, unless the host was lost again after it took the job. |
| `preparing` | The snapshot is being sent, or a continued job is being started. |
| `setup` | The setup command is running or waiting for its turn. |
| `working` | The agent is running. |
| `reconnecting` | The connection to the host was lost. |
| `collecting` | The agent has ended and its work is being fetched. |
| `landing` | The work is being merged, checked and committed. |
| `repairing` | The job's agent is fixing a [conflict or a failed check](#repair). |

The work is in your repo only once the status is final.

#### Messages between jobs

A synced job can message the session that started it and the other jobs that session started, and nobody else. Its agent gets a `team` tool; subagents of the job do not. The hub knows the sender by the connection the call came in on, so no argument can change it, and a host that cannot reach the hub works too. A job without `sync` has no such tool, and neither has a job that works out [proposed commands](#proposed-commands). A job sees only jobs of its own session and caller. When a tool cap of the access policy applies to the job (`tools` of the caller in `policy.json`, or `policy.tools` of the machine), every such list must name `team`, or the job gets no tool; the tools an agent definition lists do not matter.

| Call | What happens |
| --- | --- |
| `{"op": "list"}` | The parent and the jobs, with their state. |
| `{"op": "send", "to": "parent", "message": "..."}` | Queued for your session as an aside, or as a follow-up where the session takes no asides. If your session is not registered, or its queue does not take the message, it stays with the job: `result` shows it as `sync.messages`, and `status` only `sync.message_count`. A job keeps at most 20 such messages with 32 KiB of text in total and counts the rest. |
| `{"op": "send", "to": "<job id or name>", "message": "..."}` | Sent as a follow-up. For a job that is still preparing, in setup, reconnecting or paused it is kept, also across a hub restart, and delivered when the job works. |
| `{"op": "ask", "to": "...", "message": "...", "wait_seconds": 60}` | Waits for the answer, 120 seconds by default and 600 at most. A question that would close a ring of jobs waiting for each other is refused, as is one to a job without the tool: a job without `sync`, one a tool cap leaves without `team`, or one whose host has no host tools. |
| `{"op": "answer", "question": "q_...", "message": "..."}` | The reply to a question. Your session answers a job's question with its normal reply. An answer that comes after the limit arrives as a message. |

- Every message starts with a line that names the sender and says that an agent wrote it, not you. The sender's text is quoted line by line below, so it cannot imitate that line.
- A job that has finished is not woken by a sibling, which gets its status, report and branch instead. Only you can wake it, with `steer`.
- A question ends when it is answered, when its limit passes, or when the job asked finishes (the asker is told, with the result, also when it has stopped waiting). If the asker is cancelled it is dropped. If the asker's connection drops or the hub restarts, the answer arrives as a message.
- A job may send 30 messages and ask 10 questions in 10 minutes (`SUPERVISOR_TEAM_LIMIT`, `messages/questions`). A receiver holds at most 20 messages that it has not read. A message is at most 32 KiB of your text; the line and quoting the hub adds come on top.
- A continued job stays in the same family: its old id and name reach the new one.
- A message never replaces a job's report. What the agent says after a message of another job or of the hub, the late end of its own question included, is kept beside the report and shown below it, under a line of its own. What it says after a message of yours is its report, and so is one reply to a message of yours and of another job together. A turn resumed after a lost connection counts as the one that was cut off.

**Messages from you to a job that cannot take them yet.** `steer` on a synced job that is preparing, in setup, waiting for a host or reconnecting answers `kept: true`. The message is delivered once, after the job's first prompt and in order with other kept messages, also across a hub restart. If the job ends first, its `sync.warnings` say that it was not delivered. While the job's work is collected or landed, `steer` is refused.

**Edits to the same files.** While two or more synced jobs of one caller work on one repo, whichever session started them, the hub compares their changed files every minute, and with the uncommitted edits of the folder each was started from. Nothing is compared while only one such job runs, nor the folder while a landing into the repo is under way. Each side is told once per file, as a follow-up that interrupts nothing; a notice names the other job by title and id, and another session by its name. This lets no job list or message a job of another session. Nothing is blocked or landed by it.

#### Let the hub choose the host

With `"machine": "auto"`, a synced job runs on whichever SSH `omp` host can take it:

```json
{ "op": "spawn", "machine": "auto", "sync": true, "message": "Fix the failing parser test." }
```

`auto` needs `sync`, and never picks the hub's own machine. The answer names the chosen host, why it was chosen, and why each other host was left out. The same text is in the receipt as `placement: {machine, reason, left_out}`. When no host fits, the launch is refused with every reason, and nothing is started. `auto` is a reserved machine name.

A host the access policy keeps the caller from using is not considered and not named, as in the `machines` list. Its agents still count toward its group. Where a message quotes a host or ssh (errors, warnings, reasons, a report the Supervisor wrote), such a host's name reads `another host`; other text is left as it is. If `machines.json` or `policy.json` cannot be read then, that one message is withheld.

A host is left out when it:

- does not answer in 30 seconds (a host behind a proxy gets 80 seconds more);
- is full: its agent limit or its group's limit is reached, less than 4096 MB of memory is available, or its CPU was above 80% for the last 30 seconds;
- has less than 10240 MB of free disk space for the checkouts;
- is refused by the model, tool or option policy;
- lacks a need;
- has no login for the job's model while the hub machine has none it can pass on;
- runs a launcher too old to report its load. Update it with `/supervisor target add`.

Among the others, a host that already holds a copy of the repo wins, then the one using the smallest share of its agent limit, then the one with the most available memory.

A **need** is a tag of the host, an operating system (`linux`, `darwin`, `win32`), or a program on the host's `PATH`. The `PATH` is the one of the non-login ssh shell that runs the launcher. Needs come from `needs` in the [repo config](#config-files) and from `sync.needs`. Program lookups are kept for 10 minutes.

**What counts as an agent:** every unfinished job this hub has on the host, synced or not, and each of its running subagents. A synced job keeps its place until its status is final, also while it is set up, reconnects, is paused for quota, has its work collected, or lands. A refused launch gives its place back. After a hub restart the count follows from the saved jobs. A hub counts only its own jobs: when two hubs, or you, use one host, they see each other only through the memory and CPU the host reports.

**CPU** counts only once it has been measured for 30 seconds. After a launch with `auto`, the hub measures every host every 10 seconds for 10 minutes. The first launch or moved `task` call after a quiet time goes by memory and agent count alone, however busy the CPU is.

The host is chosen once. A repeated launch with the same `idempotencyKey`, a continued job, a quota resume and a reconnect stay on it. If the launch fails after the choice, for example in the secret scan, no other host is tried. A named `machine` is used even when it is full.

To change the limits, add to a host's entry in `machines.json`:

```json
{ "buildbox": { "limits": { "agents": 8, "min_free_mb": 8192, "min_free_disk_mb": 20480, "max_cpu_percent": 90 }, "group": "rack", "tags": ["gpu"] } }
```

`group` shares one agent limit between machines. Define groups in the private `repos.json`, beside the repo entries. `local` there takes the same three keys for the hub's own machine, whose jobs then count toward its group (`min_free_disk_mb` is for SSH hosts only):

```json
{
	"groups": { "rack": { "agents": 12 } },
	"local": { "group": "rack" }
}
```

**Disk space** counts for new jobs on a named `machine` too: one on a host with less than `min_free_disk_mb` is refused before files are sent. The host reports the drive of `~/.omp/supervisor-host`, where the checkouts are. Under WSL it also looks at the Windows drive `C:`, where the distro's disk file usually grows, and reports the one with less room. When `C:` does not answer within 3 seconds, it sets no limit and is not looked at again for 10 minutes. A continued job goes on whatever is free, and a launcher from an older version reports nothing and is not checked; update it with `/supervisor target add`.

A mistake in these settings refuses launches with `auto`, one in a host's own `tags` also launches that name the host and have `needs`, and one in its `limits` every new synced job that names it. `remote` op `machines` shows a `placement` row per machine once any of them is set or `auto` has been used: agents in use, the limit, the group, the tags, why it is full, and the latest load and free disk space while the hub is measuring.

#### When a host lacks a program

A synced job on a named `machine` that lacks one of the `needs` is refused before files are sent, and the error names what is missing. Repos without `needs` are never checked. Only the presence of a program is looked up, not its version.

In a session with a user, the plugin asks instead:

- **Install:** a plain job (`InstallTools`, at most 20 minutes and 1 USD) installs the programs on that host with the spawn's model, and its result says how it went. The spawn itself starts nothing: spawn the job again afterwards. What needs administrator rights is left to you, with the command to run. While it runs, the same gap is not asked about again. This choice is missing when an operating system, a tag of any host in `machines.json`, or a name no program can have is among the gaps.
- **Start anyway:** the job starts, and this session does not ask about the same gap again.
- **Cancel** (preselected), or no answer within 10 minutes: nothing starts.

Subagents and sessions without a user get the refusal. So does a job that waited for a host that was down: it ends as an error once the host answers without the program. With `machine: "auto"` and for moved subagents, a host that lacks a need is left out, and nobody is asked; those lookups are kept for 10 minutes, also after an installation. A continued job goes on where it was.

#### Subagents on other hosts

With `sync` on for a repo, a `task` call in a session on the hub's own machine needs no change: when this machine is full, the new subagents run on SSH hosts instead, and their edits come back into your folder, or onto the branch it was on if it [has left that](#how-the-work-comes-back-into-the-folder). Each spawn of a batch is placed on its own.

Set the mode per repo with `/supervisor repo offload <mode>` or `offload` in the private entry:

| Mode | Effect |
| --- | --- |
| `when_full` (default) | A spawn moves when this machine has no room for it. |
| `remote_first` | Every spawn that a host can take moves. |
| `on_request` | `task` is left alone. Ask for a remote subagent with `remote` op `spawn` and `sync`. |

This machine is full by the same rules as a host: its agent limit or its group's limit (`local` in `repos.json`, 32 agents by default), less than 4096 MB of available memory, or CPU above 80% for the last 30 seconds. The count takes in the jobs this hub runs here, the subagents your session runs, and those other registered sessions on this machine report. The plugin asks the hub before the call runs; a hub that does not answer within 3 seconds, or does not exist, leaves the call as it is. When a spawn may move, the hub gets up to 10 seconds to ask the hosts, and keeps what they said for the next call.

A moved subagent is listed like a local one, under the name you gave it and with its host: `wait`, `history://<id>`, `agent://<id>` after it ends, and cancel work as usual. It gets the agent's system prompt, tools, model and thinking, and the batch `context` before its task. The call returns when the hosts have accepted the jobs, at most 60 seconds later and never past `extensionHandlers.toolCallTimeoutMs` less 3 seconds (30 seconds by default), since `omp` blocks a call whose handler takes longer. A launch that is not accepted in time, or gets no clear answer, runs here: the plugin gives it up by its idempotency key, so the hub cancels what it starts. The hub also ends a job of a moved subagent that its session has not read for 5 minutes. A follow-up to it that no session has read yet has no such limit: it runs until its `maxTime`, and its work then stays on its branch. Stopping the turn with Esc while jobs are being started cancels them.

- **A batch that keeps a spawn** runs as a shorter call, and its result starts by naming each moved one with its host. The call in the transcript no longer lists the moved ones.
- **A call whose spawns all moved** is answered with an error-styled text that begins `Started on other hosts:` and names them. The same call again from that session and folder within 10 minutes is answered the same way and starts nothing, until one of its jobs ends other than `done`.
- **A job that ends before its agent ran** says so in its result. Start the same spawn again, and it runs here.

These spawns always stay on this machine:

- `isolated` spawns, and spawns with `tools`, `outputSchema`, `schemaMode`, `effort` or `model`, or `steps` instead of `task`, and spawns with a parameter this version does not know;
- agents that declare `blocking` or an output schema, or need MCP servers, preloaded skills or a skill allowlist;
- calls in plan mode, and calls `omp` would ask you to approve;
- calls made by a subagent, and by the agent of a Supervisor job;
- everything when `land` is `branch` in the private or the committed config, or the folder is on a `protected` branch, when no host fits, or when the launch fails.

An extension that handles `tool_call` after this plugin and blocks a `task` call, or replaces its input, does so after the moved spawns have started.

A message to a moved subagent that is still preparing its checkout or running setup [is kept](#messages-between-jobs) and delivered once it works; do not send it again.

##### How the work comes back into the folder

A job with `sync.land: "apply"` (which moved subagents use) merges its change onto a new snapshot of the folder, with your uncommitted edits in it, and writes the result into the folder as uncommitted edits. Nothing is committed and your index stays as it is, so **no check command and no hook runs**. The job's `setup` still runs on the host, and what it changes is not part of the work. All or nothing:

- A conflict writes nothing, and no conflict markers. The job's agent [repairs](#repair) it on a copy of the folder as it is now. After its tries the result says what conflicts and names the branch `supervisor/<job id>`.
- An ignored file at a path the change writes keeps the whole change out. So does a merge or rebase in progress.
- So does a change git would only note in the index: a file marked `skip-worktree` or outside your sparse checkout, or a submodule.
- A file of the change that you edit between the snapshot and the write starts the merge over.
- The hub holds the folder's `index.lock` while it checks and writes, so a `git stash`, `switch`, `reset`, `commit` or `add` of yours fails for that moment. It waits 20 seconds for one of yours. `git switch -c` changes no file and goes through: the edits are then on your new branch.
- **Another branch in the folder:** the work belongs to the branch the job started from. If the folder is on another branch by then, or its worktree is gone, nothing is written into it: the change is [landed](#landing) on the start branch as one commit, with the `check` command and the hooks. The result names the commit and says that your folder has left the branch. If the start branch no longer exists, or the job started on a detached HEAD, the work waits on `supervisor/<job id>`. So does a follow-up of work that was already put into the folder or handed to your session, and work a [repair](#repair) has fitted to its files: you may have dropped those edits since, or your own may be in them. With the folder back on the branch, the next follow-up puts it into the folder again.
- The results of several subagents are applied one after the other.

A moved subagent's work is applied or landed only while the session that started it is running. If the session ended first, nothing is written, and the resumed session reports the branch. A cancel during the write is too late.

git keeps writing when the hub stops, and the next start waits for it: a finished write is applied, also when you edited files since, and one that wrote nothing is done again. Anything between is left as it is: `sync.landing.partial` lists the files and two commands, one to finish and one to undo. They are `git` commands and work in any shell. The two commands work until the job's checkout is removed (see [Cleaning up checkouts](#cleaning-up-checkouts)).

#### Events for other plugins

A plugin in the lead's session, such as an issue tracker, can follow the jobs that run as subagents. The plugin emits `supervisor:job` on `pi.events` when such a job starts and when it ends:

| Field | `state: "started"` | `state: "ended"` |
| --- | --- | --- |
| `agentId`, `jobId`, `machine` | Yes | Yes |
| `task` | The task text as the lead wrote it, with placeholders in place of saved secrets. Missing for a job this session did not start. | No |
| `status` | No | `done`, `error`, `canceled` or another end of the job; `lost` when the hub no longer knows it, `unknown` when it did not settle within 10 minutes of a cancel, after which nothing more is told |
| `work` | No | For a [synced job](#landing), where its work is |

`work.state` is one of:

- `landed`: `commit` is on `branch`; `verified` says whether a check passed on exactly that commit.
- `applied`: the edits are in the lead's folder, uncommitted.
- `unchanged`: the job changed nothing.
- `unstarted`: the agent never ran.
- `waiting`: the work is on its own `branch`, with the `reason` if one is known. `partial` says that a folder holds part of the change, and how to finish or undo that.

`extras` counts commits and stashes of the agent that were kept beside the result.

- **Order:** `started` follows `omp`'s own `task:subagent:lifecycle` start for the same agent, and `ended` comes before its end. After a cancel, `ended` comes later, when the hub has settled the job: a cancel can be too late, and the work lands. If the session closes before that, no `ended` comes.
- **Repeats:** a session that closes emits no `ended` for a job that goes on. The session that takes it up again emits `started` with the same `jobId`, and can repeat an `ended`.
- **Continued jobs:** a message to the agent of an ended job starts a new `jobId` under the same agent, with the first `task`. `remote` op `message` to an ended synced job starts a new agent. To an ended plain job it starts one without events.
- **No events:** jobs that `omp` does not list as subagents, for example at its job limit, emit none.

Sessions the hub starts have `OMP_SUPERVISOR_CHILD=1` in their environment. `omp` sessions on an SSH host also have `OMP_SUPERVISOR_REMOTE=1`: tools and databases there are that host's, not those of the lead. A host set up with an older version sets it after you add it again with `/supervisor target add`.

#### When a host does not answer

A synced launch that cannot reach a host asks you once per host and session, with `omp`'s own dialog: **Retry** or **Skip for this session**. The question names the hosts it is reached through: `via` in its `machines.json` entry, else the `ProxyJump` of your ssh config. It does not hold up other work. It closes after 10 minutes, and then nothing changes.

- **A job another host can take** runs there (`machine: "auto"`).
- **A job only that host can take** (a named `machine`, or `auto` where nothing else fits) is held. Its `sync.phase` is `waiting for host` and `sync.waiting_for` lists the hosts. It starts when one answers, with the files as they were when you launched it, as any synced launch would then: your repo settings, the access policy and the host's own settings are read at that point. It ends without sending anything if `sync` is off for the repo by then or the policy refuses it. A settings file that cannot be read, a model gateway on the hub machine that cannot start and a git lock keep it waiting, and so does a host that is lost again before the agent starts. It fails when you skip the host, and ends at its `maxTime` or when you cancel it. A hub restart keeps it. It takes no place on a host while it waits.
- **`auto` with one host full and another down** is refused, with both reasons: the full one may have room sooner than the other comes back.
- **Retry** tries the host again at once. The hub also tries on its own, at least once a minute.
- **Skip** leaves the host out for the rest of the session: `auto` does not contact it, and a synced launch that names it is refused. Skipping a host that has meanwhile taken the job does nothing. There is no way to take a skip back except a new session.

Only a host that gives no answer counts as down. One that answers with an error is left out, or refuses the launch, with that error.

A subagent, a session inside a Supervisor job and a session without a user (print or RPC mode) never ask: the host is skipped for that session and the result says so once. An older plugin gets the launch refused, as before. A job whose connection drops after it started [reconnects](#lost-connections) and does not ask.

##### Start a host that is off

With `start` in a host's entry in `machines.json`, the Supervisor starts a host that gives no answer before it asks you, holds the job or refuses it:

```json
{ "buildbox": { "start": ["/home/me/bin/wake-buildbox"] } }
```

The list is a program and its arguments. It runs on the Supervisor's machine as the user the Supervisor runs as, without a shell, so name the program with its full path. Only `machines.json` can set it, never a file of a repo.

- **The launch waits** until the host answers, for at most 2 minutes together with the command. Jobs that need the same host meanwhile share one start, and a job whose launch waited until its host was up has a warning that says so.
- **When it fails**, the launch goes on as without `start`, and the reason says what happened. What the command printed is in the Supervisor's log only.
- **It is tried again** after 10 minutes at the earliest, or at once when you choose **Retry** or change the host's entry. A start that is under way is never doubled: a launch meanwhile takes its result, also after such a change. A command that was running when the Supervisor was restarted may be run a second time.
- **`auto`** starts a host only when no host that answers can take the job, and only one that could. Several are tried one after the other within the same 2 minutes, and a host that was full before is not looked at again in that launch. A host it does not need is neither started nor asked about.
- **A continued synced job** starts its host too. Jobs without `sync`, moved subagents, jobs that lost their connection and jobs that go on after a quota pause do not.
- **A host you skipped**, and one that answers with an error, is not started.

A WSL distro started over ssh shows no windows of Linux programs on the Windows desktop until `wsl --shutdown` and a normal start.

`/supervisor target add` keeps the setting when you add the host again.

#### What is sent

- The history of your current commit, including commits you have not pushed.
- Staged, unstaged and untracked changes.

These are not sent:

- Ignored files. A tracked file that also matches an ignore rule is sent.
- Git LFS content. LFS files arrive as pointers, and a warning names up to 10 of them.
- The files of submodules and nested repositories. Only their commit ids are sent. The launch warns about nested repositories and about submodules with changes.

#### Secret scan and size limit

Both checks run before any of your files leave the machine. A launch that fails one starts no job and leaves nothing in your repo: the snapshot's new objects are held in a temporary folder inside `.git/objects` until the launch is accepted.

- **Secrets:** `gitleaks` scans the snapshot and every commit that is on no remote-tracking branch. In a repo without a remote, that is the whole history. A finding is reported with file, line and rule, never with its value. `gitleaks` reads a `.gitleaks.toml` in the repo, committed or not, and its allowlists can hide any finding, so check that file in a repo you do not trust. The scan finds known patterns, so it can miss a secret.
- **Size:** New files may add up to 100 MB (`max_new_mb`). New means in no commit of a remote-tracking branch, or, without a remote, not in your current commit. The refusal names the biggest files. History that is already pushed does not count, but it is sent to a host that does not have it yet.

#### Config files

Settings come from two files. Both are read again at every launch.

- **Private:** `~/.omp/supervisor/repos.json` on the hub's machine (or `SUPERVISOR_REPOS_FILE`), one entry per repo folder. Only this file turns `sync` on.
- **Committed:** `.omp-supervisor.json` at the top of the repo, read from the snapshot. It is optional.

| Key | Private | Committed | Default | Meaning |
| --- | --- | --- | --- | --- |
| `enabled` | Yes | No | `false` | Turns `sync` on for the repo. Read before anything of the repo is copied. |
| `setup` | Yes | Yes | None | Command that prepares a new checkout. |
| `env_file` | Yes | Yes | None | File on the host with variables for setup, check and the agent. |
| `max_new_mb` | Yes | Yes | `100` | Size limit for new files, in MB. |
| `secret_scan` | Yes | No | `true` | `false` turns the secret scan off. |
| `host_copies` | Yes | No | None | The host's own copy of the repo, per machine. See [Faster checkouts with ovnfs](#faster-checkouts-with-ovnfs). |
| `check` | Yes | Yes | None | Command in the same form as `setup`, run before the work [lands](#landing). |
| `offload` | Yes | No | `when_full` | When `task` [moves subagents](#subagents-on-other-hosts): `when_full`, `remote_first` or `on_request`. |
| `land` | Yes | `branch` only | `auto` | `branch` keeps the work from landing. A private `auto` overrides a committed `branch`; `sync.land: "branch"` in the call always applies. |
| `protected` | Yes | No | None | List of branches, such as `["main"]`. Jobs started on one of them are treated as if `land` were `branch`, whatever the case of the name; work of every other branch lands. In an `ovnfs` checkout the name of the checkout's own branch counts. |
| `repair_tries` | Yes | No | `2` | How often the job's agent may [repair](#repair) a failed landing, from `0` to `10`. |
| `needs` | Yes | Yes | None | What a host must have: [the hub chooses by it](#let-the-hub-choose-the-host), and a named `machine` [that lacks something](#when-a-host-lacks-a-program) is refused. |
| `proposed`, `proposals` | Yes | No | None | Written by the hub with the [commands it worked out](#proposed-commands). |

Example for `repos.json`:

```json
{
	"/home/me/code/app": {
		"enabled": true,
		"setup": { "default": "npm ci", "win32": "powershell -File setup.ps1" },
		"env_file": "~/.config/app.env",
		"max_new_mb": 200
	}
}
```

- A key in the private entry replaces the same key in the committed file.
- `setup` and `check` are one command, or an object with a command for `linux`, `darwin`, `win32` or `default`. An empty string means none.
- A committed `setup` runs on your host. If you do not trust the repo, set your own `setup` in the private entry, or `""` for none.
- An unknown key or a wrong value refuses the launch and names the file and the key. In `repos.json` this applies to every entry, not only the one in use.
- The top-level keys `groups` and `local` of `repos.json` are not repo entries; they [set limits for `auto`](#let-the-hub-choose-the-host).

#### Setup

`setup` runs once in the top folder of a new checkout, before the agent starts. A continued or reconnected job does not run it again.

- It runs through `sh -c`, on Windows through `cmd /d /s /c`. The shell is not a login shell, so tools that only your profile puts on `PATH` need a full path.
- It has 30 minutes, and that time counts toward the job's `maxTime`.
- At most 2 setup or check commands run at once on a host. `maxCommands` in `machines.json` changes that.
- If the connection drops, it runs again, at most 3 times.
- Processes it leaves in the background are stopped when it ends.
- If it fails or runs out of time, the job ends as an error with the last output, and the agent never starts.
- If it changes tracked files, those changes are committed before the agent starts, with a warning. They are not landed.

`env_file` is a path on the host, absolute or relative to the home folder. It holds `KEY=VALUE` lines; empty lines and lines that start with `#` are skipped. `check` and the agent get these variables too, so the agent can read any secret in the file.

#### What comes back

When the job ends, the host commits what the agent left uncommitted, ignored files excepted. The hub fetches the commits into your repo as the branch `supervisor/<job id>`. Nothing is pushed to a git remote.

- **No changes:** there is no branch.
- **Branch name taken:** a branch of that name that is checked out, or holds other commits, is left alone. The next free name such as `supervisor/<job id>-2` is used. In a repo with a branch named `supervisor`, the names start with `supervisor-` instead.
- **Your uncommitted changes:** if you had any, the branch contains them as a snapshot commit below the job's commits. Merging the branch brings them along; landing does not. To take only the job's commits, run `git cherry-pick <base>..supervisor/<job id>`.
- **Extra commits:** commits on other branches, stashes, and commits in worktrees the agent added come back as `refs/omp-supervisor/<job id>/extra/1` and so on, up to 50. So do commits whose changes cancel each other out. The result says how many there are and a warning lists them. Look at one with `git show refs/omp-supervisor/<job id>/extra/1`. A commit that only the reflog still knows does not come back. Extra commits never land.
- **Warnings:** read `sync.warnings` before you use the work. The delivered result lists them. They name an unfinished merge or rebase, whose files can hold conflict markers, and files that exist only on the host.

To follow up, send `steer` or `message` to the finished job. It continues in the same checkout as a new job. The new job has a branch of its own, which includes the earlier work. After a landing, only the new change lands.

#### Landing

A job that ends `done` is merged onto the current tip of the branch it started from and committed there as one commit. Your uncommitted edits from the snapshot are not part of it, unless the job copied them into another file. The commit has your identity, the job's title and the trailers `Supervisor-Job:` and `Checks: passed`, `Checks: passed, before the hooks changed files` or `Checks: none (unverified)`.

- **Checks:** with a `check` command, the hub runs `setup` and then `check` on the job's host, in a fresh checkout of the merged files, each for at most 30 minutes. Without one the work lands as unverified, and the hub [works the commands out](#proposed-commands) for later jobs. Before files are sent, the secret scan and the size limit run again over what the host does not have yet, such as commits you made since the launch. A finding keeps the work from landing; `sync.allow_large` does not apply here.
- **Hooks and signing:** `pre-commit`, `prepare-commit-msg` and `commit-msg` run on the hub's machine, for at most 5 minutes together. The commit is signed when `commit.gpgsign` is on. Neither gets a terminal. Hooks run in a temporary worktree that has no ignored files, so a hook that needs something like `node_modules` refuses every landing. A hooks folder inside the repo (`core.hooksPath`) is used as it was before the job: a job that changes it, or a file a hook there links to, does not land. A folder that the merged files do not hold, such as a generated and ignored one, is the one git would use for a commit of yours in the job's worktree. A hook can still run other files that the job changed, as it does when an agent on your machine commits.
- **Your worktree:** if the branch is checked out, the hub updates its files as `git merge --ff-only` does (`git read-tree`, then `git update-ref` on the branch by name): staged, unstaged and untracked work stays as it is, and so do `skip-worktree` marks and a sparse checkout. If the landing touches a file you have changed or not committed, nothing lands. git itself would overwrite an ignored file, so the hub looks for one just before; a file you create at that path in the instant after is lost. If git is busy there, the hub tries again for 20 seconds. If you switch branches during the update, your files go back and the landing starts over. A commit you make during the update that takes its files in counts as the landing. A cancel does not stop the update.
- **A cut off update:** git keeps running when the hub stops, and the next start moves the branch if the files are written. If git itself was cut off, the hub changes nothing: the reason names the worktree, the files and the commands that finish or undo the update. They name a commit that no branch holds, which git keeps for about two weeks.
- **Order:** one landing per repo at a time. If the branch moves during the checks, the hub merges and checks again, up to 3 times.

`sync.landed` says whether the work is on the branch; `status` `done` does not. `cancel` during a landing stops it and the work waits on its branch. Once the branch is moving, the cancel is too late.

A job that failed, was cancelled or passed its deadline never lands. Its work is on `supervisor/<job id>`. A job that changed nothing has no branch, and `sync.landing.reason` says so.

The work of a job that ended `done` waits on that branch, with the reason in `sync.landing.reason`, when:

- `land` is `branch`, or the start branch is `protected`, in the private entry when the landing starts or right before the branch moves.
- The merge has a conflict or a check fails, and [repair](#repair) does not solve it.
- The job moved or deleted a file you had uncommitted edits in when it started.
- The work was already [put into your folder](#how-the-work-comes-back-into-the-folder), and the folder has left the branch.
- A hook or the signing fails.
- The start was a detached `HEAD`, the branch is gone, or a merge or rebase is in progress in its worktree.
- The agent left something unfinished, or conflict markers in a file.
- The branch already holds the change.
- The scan or the size check found something in what would be sent to the host.

##### Proposed commands

The first job that would land in a repo where neither config file has a `check` key starts a proposal. That job does not wait for it and lands unverified. A `check` of `""` says you want none.

- **The proposal job:** a synced job on the same host and model, with the same limit on tools (none starts when the limit has no `write`, `edit` or `bash`), on the tip of the start branch without your uncommitted edits, limited to 1 USD and 30 minutes. `jobs` shows it as `Propose setup and check commands for <repo>`. It never lands, its changes are thrown away, it leaves no branch and it cannot be continued.
- **Verification:** the hub runs the proposed `setup` and `check` itself in a fresh checkout of that unchanged commit. A `setup` of your own, private or committed, is used instead of a proposed one. The hub refuses a check whose exit code is always 0: one made only of `true`, `:`, `echo`, `printf`, `rem`, `ver` or `exit 0`, or one that ends in `|| true`, `; true`, `; exit 0` or the like (`;` after `set -e` does not count). It cannot tell whether any other command checks something, so read what it saved.
- **What is saved:** if both pass, the private entry gets `check` (and `setup`, if you have none) for the job's platform, `"proposed": true`, and `proposals`, which records what the hub wrote. The session that started the first job is told what was saved and where, as a warning on that job and, when the session is registered or asked for completion notices, as a message. Edit or delete the commands as you like. Because `check` is then set, other platforms get no proposal of their own.
- **Your edits win:** if the repo's `setup`, `check` or other private keys, or the committed file, change while the proposal runs, nothing is saved.
- **When a saved command stops working:** if it fails on the branch without any job's change, the hub marks it `"trusted": false` in `proposals`, tells the session, and runs neither the proposed `setup` nor `check` any more: jobs land unverified, unless the check is your own. A command you wrote or changed is never marked; a failing one keeps work from landing as usual.
- **When nothing works:** nothing is saved and jobs land unverified. When the commands themselves are at fault, the hub tries again after 7 days, or when the private entry or the committed file changes. When they could not be tried, as after a lost host, a provider error or a cancel, it tries again at the next landing. One proposal per repo runs at a time. The proposal job's `sync.proposal` in `status` shows `checking`, `saved`, `failed` or `dropped`, with the reason.

##### Repair

After a merge conflict or a failed check, the job's agent is resumed in its session to fix its own change, and the result is landed again.

- **What it gets:** its checkout moves to the tip of the start branch merged with its change, with conflict markers after a conflict. It is told the conflicting files or the last output of the check. Your uncommitted edits are not there; ignored files stay.
- **Conflicts without markers:** for a binary file, or a file one side deleted, git leaves one side and no markers. The agent is told which files these are. One it leaves as it got it counts as unsolved, also after a later repair or a follow-up, unless the agent confirms it with a line `KEEP AS GIVEN: <path>` in its final report.
- **Its branch:** after a finished repair, `supervisor/<job id>` moves on to the new result, with the earlier commits and the branch tip in its history. A repair that is cancelled or does not finish leaves the branch as it was; what the checkout held then comes back as an extra commit.
- **Tries:** 2 by default (`repair_tries`, read again before each repair). They count toward the job's `maxTime` and `maxCost`. A repair that ends in an error, at the deadline or at the cost limit leaves the job `done` with its work waiting. `cancel` ends it as `canceled`.
- **No repair:** when the check also fails on the branch without the job's change, or the work conflicts and the job changed files you had uncommitted edits in when it started.
- **After the last try:** `sync.landing.handed` is `true` and the result asks the calling session to bring the change in itself, without a `git merge` of the job's branch, whose history can hold uncommitted edits of yours, and to ask you if it cannot. The same happens when the agent cannot be resumed: no session, no time left, or no checkout.

#### Cancel, deadline and errors

Once setup or the agent has started, a job that fails, is cancelled or passes its deadline still returns its partial work. Collecting has its own limit of 5 minutes, beyond the deadline, and retries errors until then. When it fails, `sync.error` says where the work is, and the hub tries again once an hour. Cancel a second time to give up collecting; the work then stays on the host until the hourly run fetches it.

- **Cancelled while preparing:** nothing ran, and the snapshot is removed.
- **Cost limit reached:** the job ends as `error` with exit code `3` and `termination_reason` `cost_cap`. A continuation counts what the session already spent.

#### Lost connections

If the connection drops or the hub restarts while the agent works, or a quota pause ends and the host cannot be reached, the job goes to `reconnecting`. `sync.attempts` and `sync.last_error` in `status` show how it is going. The hub keeps trying for 30 minutes (`SUPERVISOR_SYNC_RECONNECT_MINUTES`).

- **The agent finished in the meantime:** the job ends with that result.
- **It did not:** the hub makes sure the old `omp` has stopped, then resumes the same session in the same checkout. The interrupted command may have half run. The agent is told to check that, and to message its interrupted subagents.

The deadline and `cancel` work as before during this time. A message you send meanwhile [is kept](#messages-between-jobs) and delivered when the job is `working` again. After 3 resumes in a row without a finished step, the job ends as an error.

Two cases cannot be resumed:

- A hub restart while the job is `preparing` or in `setup` ends it as an error. The agent never ran.
- With an `omp` older than 19.4.2 on the host, a job whose connection drops before its session id was reported ends as an error.

#### Hosts without a model login

The hub resolves the job's model with its own `omp` roles, so the host's roles do not decide. If the hub names no model, the host's settings decide, with a warning, provided the host lists a model it has a login for; otherwise the launch is refused and asks for `model`.

If the host has a login for the job's model, the job uses it, with your fallback chains for the models it has. If it has none, the hub lends the job model access through its own `omp` login. You do not need to configure this.

The hub then starts a model gateway (`omp auth-gateway serve`) on its loopback address. The job reaches it through its SSH connection with a token of its own. **All model requests of such a job go through the hub's machine**, so it has to stay on and online, and the usage counts against your login there.

- **What the host gets:** the snapshot, the job's settings, and the token.
- **What the host does not get:** your logins, API keys and refresh tokens.

What the token can and cannot do:

- It works for the job's model, its allowed fallbacks and the models of your `omp` roles. Everything else is refused, image generation included.
- It ends with the job, within about 10 seconds. Each reconnect gets a new one.
- It has no spending limit. `maxCost` is enforced by `omp` on the host, not by the gateway.
- The agent and every command it runs can read it. While the job runs, any process on the host that has the token can use it.
- It is masked in the job's output. It is not masked when the agent encodes it, when it arrives in pieces across separate streaming updates, or when the agent writes it to a file, which then comes back with the work. The output of a `bash` command that went to the background is stored unmasked in `omp`'s session file on the host.

Use this only with hosts you trust.

It needs `omp` 18.11.2 or newer and a stored login on the hub's machine; an API key that is only in the environment does not count. The host's `sshd` must allow TCP forwarding. The hub uses your configured `omp` auth broker or one that already runs at the default address, else it starts one on loopback. If neither machine has a login for the model, the launch is refused before anything is copied.

#### Running as an agent

`agent` runs the job as one of your `task` agents:

```json
{ "op": "spawn", "machine": "buildbox", "sync": true, "agent": "reviewer", "message": "Review the last commit." }
```

The job gets the agent's system prompt, tools, model and thinking level, and keeps them when it is continued or reconnected. The agent must be one that `task` finds in your session.

- `model` and `thinking` in the call win over the agent's.
- `tools` in the call and the access policy can only narrow the agent's tools. Extension tools installed on the host are offered as well. `omp` 19.9.0 has no `generate_image` or `tts`.
- An agent without `spawns` cannot start subagents. If `spawns` names agents, the job is only asked to keep to them, with a warning.
- An agent that needs MCP servers, preloaded skills or a skill allowlist is refused.
- An output schema, `memory`, `prewalk`, `advisor` and `readSummarize: false` are left out, with a warning.
- The system prompt can have up to 256 KB. A copy stays on the hub and the host until the checkout is removed.

#### Faster checkouts with ovnfs

A normal checkout has no build folders, so setup starts from nothing. If the host has `ovnfs` 0.13.6 or newer (on its `PATH`, in `~/.local/bin` or in `~/go/bin`) and its own copy of the repo, name that folder in the private entry:

```json
{
	"/home/me/code/app": {
		"enabled": true,
		"host_copies": { "buildbox": "~/code/app" }
	}
}
```

The job then starts from a copy-on-write checkout of that folder, with its ignored build folders. Tracked files are set to your snapshot, and untracked files that are not ignored are removed.

- **Ignored files come along**, `.env` included, and the agent can read them. A warning names up to 10 that are outside ignored folders.
- The folder must be the top of a git checkout of the same repo, and not an `ovnfs` checkout itself.
- The job does not change files or branches in that folder. `ovnfs` adds a git remote for each checkout there, so `git fetch --all` in it also fetches the job's commits.
- If `ovnfs` cannot be used, the job runs in a normal checkout and a warning says why. `sync.kind` in `status` shows `ovnfs` or `git`.
- `ovnfs` on a Windows host has not been tested.

#### Cleaning up checkouts

Checkouts stay on the host under `~/.omp/supervisor-host/`, so that you can continue a job. The hub removes a checkout 7 days after the last job in it ended (`SUPERVISOR_CHECKOUT_DAYS`), or at the next run once its work has landed. It looks once an hour, and then also fetches the work of finished jobs whose collection failed.

```text
/supervisor checkouts
/supervisor checkouts rm <job id>
```

The first command lists the checkouts on every configured SSH host, each with its size, its age, and when it goes or why it stays. The size of an `ovnfs` checkout shows as not measured. For a continued job the row also names the folder, which carries the first job's id. The second removes one now, whatever its age, and works for any job on the hub. The `remote` tool does the same with op `checkouts`, and with `action: "remove"` and the job in `to`. The tool can only remove checkouts of jobs that belong to its session. If an [access policy](#access-policy) lists a caller's `ops`, that list needs `checkouts`.

Before a removal the work is collected once more. A removal that fails partway is finished by a later run. A checkout stays if:

- Something is still running in it.
- Your repo is gone, or collecting fails.
- It holds work that cannot be brought back, such as unreadable files, uncommitted files in a worktree the agent added, a nested repository or populated submodule, or more than 50 extra commits.

A job whose checkout is gone cannot be continued.

Branches and refs in your repo are never removed for you. Once the checkout is gone, delete those of a job with:

```sh
git branch -D supervisor/<job id>
git for-each-ref --format='delete %(refname)' 'refs/omp-supervisor/<job id>/' | git update-ref --stdin
```

A host only lets the hub that made a checkout touch it. The hub knows itself by the file `hub-id` in `SUPERVISOR_DATA_DIR`; without that file it cannot collect or remove its earlier checkouts.

#### Windows hosts

- Text files arrive with the line endings they have in git, whatever `core.autocrlf` says on the host.
- Symlinks need Developer Mode on the host. Without it they are plain files, with a warning.
- A repo with file names that Windows does not allow, such as `nul.txt` or a name with `?`, fails to arrive with `invalid path`.
- A job cannot start in a folder whose path has 248 or more characters. Start it from a folder higher up.
- A new file the agent creates comes back without the executable bit.
- When a job stops, a background process can survive if the process that started it had already ended.

#### Limits

- The target must be an SSH `omp` host. The hub's own machine and agent backends are refused.
- A caller under an [access policy](#access-policy) also needs access to the hub's own machine.
- `schedule` and `cron` do not support `sync`, and `schedule` cannot follow a synced job.
- `sync` cannot be combined with `continue` or `sessionId`.
- A merge, rebase, cherry-pick, revert or unresolved conflict in your repo refuses the launch, unless you use `from: "commit"`.
- Bare repositories are refused, and so are shallow clones. A branch fetched with `--depth` beside your own does not matter, unless the point where it is cut off is in your branch's history, for example because you merged it. Then launches are refused until that history is whole again, and so are landing checks and repairs that would have to send that part.

For errors and their fixes, see [`TROUBLESHOOTING.md`](plugins/supervisor/src/client/TROUBLESHOOTING.md#synced-jobs).

## Machines

### `omp` hosts over SSH

The hub runs jobs on remote machines over SSH using `omp-rpc-host.mjs`. Add targets on the hub host:

```text
/supervisor target add mac my-mac
/supervisor target add win my-windows-box --os windows
/supervisor target list
/supervisor target remove mac
```

`target add` runs these steps:

1. Checks key-based `ssh` with `BatchMode=yes`.
2. Locates `node` (Node.js 18 or newer, including Windows).
3. Copies `omp-rpc-host.mjs` into `~/.omp/agent/` (`%USERPROFILE%\.omp\agent\` on Windows; override the relative path with `--dir`).
4. Writes or updates the entry in `~/.omp/supervisor/machines.json` (or `SUPERVISOR_REMOTE_MACHINES_FILE`).
5. Calls the Supervisor `machines` tool to confirm the new target appears.

The remote host needs `omp` installed at `~/.local/bin/omp`, `%LOCALAPPDATA%\omp\omp.exe`, on `PATH`, or at `OMP_BIN`. Launch arguments (`cwd`, `model`, `session_id`, prompt) travel as JSON over SSH stdin, never as shell strings.

Set `"default": true` on at most one entry in `machines.json` to make it the target when `spawn` omits `machine`. With no default entry, omitted `machine` runs on the hub host.

For relay or jump setups, pass `--proxy-command <command...>` (must come last on the command line) and zero or more `--ssh-option Key=Value` flags. Allowed SSH option keys are `User`, `Port`, `IdentityFile`, `IdentitiesOnly`, `HostKeyAlias`, `UserKnownHostsFile`, `StrictHostKeyChecking`, `HostName`, and `ConnectTimeout`.

### Factory computers as SSH targets

A persistent Factory Droid Computer can run `omp` as a regular SSH spawn target. The Supervisor binary includes a built-in relay client (`factory-tunnel`), so no `droid` CLI is needed at job time. Set `FACTORY_API_KEY` (or `FACTORY_API_KEY_FILE`) for both the Supervisor service and the session running `target add`.

1. Create the computer (it pauses when idle and resumes on SSH connect):

```sh
supervisor-<os>-<arch> factory-computer create omp-factory [--environment <id|name>]
```

The `factory-computer` subcommand also supports `list`, `get`, `resume`, `reboot`, and `delete`.

2. Authorize an SSH key once using the Factory CLI relay channel:

```sh
droid computer ssh omp-factory -- true
```

This installs `~/.factory/.ssh/id_ed25519` on the computer; you can also append your own public key to `~/.ssh/authorized_keys` during that session.

3. Register the computer on the hub:

```text
/supervisor target add omp-factory factory-user@omp-factory \
  --factory-computer omp-factory \
  --ssh-option IdentityFile=~/.factory/.ssh/id_ed25519 \
  --ssh-option HostKeyAlias=factory-omp-factory
```

The `--factory-computer` flag saves `factoryComputer` in `machines.json`, `--ssh-option` saves the SSH options, and SSH connects through `ProxyCommand=<supervisor binary> factory-tunnel omp-factory`. Install `omp` on the computer (Node.js is included on the default image), then spawn with `machine: "omp-factory"`.

### Cloud agent backends

Cloud backends need no vendor CLI on your machine or on the hub host at job time. Every cloud backend talks HTTPS directly from the hub host using credentials in its environment or key files, or, for `devin`, `factory`, `kimi-agents`, `gemini-agents`, and `antigravity`, the matching omp login (see [Credentials from omp logins](#credentials-from-omp-logins)).

Cloud backend jobs follow the same job contract: `remote` op `spawn` returns a `sub_` ID, and `status`, `events`, `result`, `steer`/`message`, `cancel`, `maxTime`, and completion delivery all work. The Supervisor polls the vendor API and writes transcript entries into the job's `events` log.

Each backend advertises its capabilities in `machines` under `capabilities.backend` (`steer`, `resume`, `cancel`, `events`):

- If a backend lacks `steer` or `resume`, the Supervisor refuses `steer` or `spawn` with `sessionId` before calling the vendor.
- If a backend lacks `cancel`, `cancel` and deadlines stop local tracking only. The job status sets `vendor_cancel` to explain that the remote job continues running, and `released` is `false`.
- Call `remote` op `machines` with `machine` set to a backend to inspect its models and inventory names; pass `inventory` to list one inventory.

Setting a vendor's API key in the Supervisor environment makes that backend appear in `machines` under its kind name with no `machines.json` entry; an omp API key login that the vendor accepts does the same. Add an entry in `machines.json` to rename a machine, configure multiple accounts or organizations, set defaults, attach a `policy` block, or run a backend on an omp subscription login. Never put raw secrets in `machines.json`; use `api_key_env` or `api_key_file` instead.

#### Credentials from omp logins

If you run `omp` with the omp auth broker, the Supervisor can use your omp logins instead of separate vendor keys. When a backend has no explicit key (environment variable, key file, or the variable named by `api_key_env`), it reads the matching omp login from the broker. An explicit key always wins, and the broker is then never read. Each mapping was checked against the vendor's agent API with a read-only call:

| Kind | omp provider | Credential | Listed in `machines` without an entry | Sent as |
| --- | --- | --- | --- | --- |
| `devin` | `devin` (also logins made with `devin-cli`, `devin-manual`, `devin-windsurf`) | OAuth login | No | `Bearer devin-session-token$<token>`; the organization comes from `GET /v3/self` per login |
| `factory` | `factory-droid` | OAuth login | No | `Bearer <token>` plus `X-Factory-Org-Id` from the login (unless `FACTORY_ORG_ID` is set) |
| `kimi-agents` | `moonshot` | API key | Yes, like `KIMI_API_KEY` | `Bearer <key>` |
| `gemini-agents` | `google` | API key | Yes, like `GEMINI_API_KEY` | `x-goog-api-key: <key>` |
| `antigravity` | `google-antigravity` (the omp-antigravity extension's login) | OAuth login | No | `Bearer <token>` with agy's client identity |

- **Quota rule:** a subscription OAuth login spends plan quota, so it serves only a machine that has a `machines.json` entry (for example `{"devin": {"kind": "devin"}}`). A plain API key also enables the machine under its kind name while the broker holds one, the same way an environment key does. The broker answer for `machines` is cached for 30 seconds.
- **Choosing a login:** `credential_id` or `account` (email, identity key, or account ID) in machine `options` pins one login; the same keys in spawn `options` pin it per job. Without either, the first login without an active block is used. The job records only the credential ID (`credential_id` in `status`), and every later poll, steer, result, and cancel uses that login. The `accounts` inventory lists the logins (IDs, email, account ID, blocked flag; never tokens).
- **Finding the broker:** `auth_broker_url` in machine `options`, else `SUPERVISOR_AUTH_BROKER_URL`, else `OMP_AUTH_BROKER_URL`, else `auth.broker.url` in omp's `~/.omp/agent/config.yml`, else `http://127.0.0.1:8765` (where `omp auth-broker serve` listens by default) when a broker bearer token is available. The bearer comes from `SUPERVISOR_AUTH_BROKER_TOKEN`, `OMP_AUTH_BROKER_TOKEN`, `auth_broker_token_file` / `SUPERVISOR_AUTH_BROKER_TOKEN_FILE`, `auth.broker.token` in omp's `config.yml`, or `~/.omp/auth-broker.token` (created by `omp auth-broker token`). A hub on the same host as `omp auth-broker serve` therefore needs no extra configuration.
- **Still need their own key:** `cursor` and `grok-cloud` accept only dashboard API keys (the omp `cursor` and `xai-grok-build` logins get `Invalid User API Key`); `copilot` needs repository write access, while the omp `github-copilot` login is granted `read:user` only; `jules` needs a Jules API key (the omp Google logins are refused because the Jules API is not enabled in their projects); `kimi-agents` refuses the omp `kimi-code` login; `openhands`, `ona`, `warp`, `amp`, and `codegen` have no omp provider.

#### Devin (`devin`)

Uses the Devin v3 API (`https://api.devin.ai`).

- **Environment variables:** `DEVIN_API_KEY` (service user key `cog_...` or personal API key, preferred), optional `DEVIN_ORG_ID` (looked up via `GET /v3/self` when unset), `DEVIN_DEFAULT_MODE` (`lite`, `normal`, `fast`, `fusion`, `ultra`, `fast-ultra`, `swe-2-medium`, `swe-2-high`, `swe-2-max`), `DEVIN_MAX_ACU_LIMIT`, `DEVIN_POLL_INTERVAL` (default `15s`), `DEVIN_API_URL`. Optional CLI-derived login alternative: `DEVIN_SESSION_TOKEN` or `DEVIN_SESSION_TOKEN_FILE` (re-read on every request; sent as `devin-session-token$<token>`, prefer `DEVIN_API_KEY`).
- **Machine options (`machines.json`):** `api_key_env`, `session_token_env`, `session_token_file`, `api_url`, `org_id`, `default_mode`, `max_acu_limit`, `poll_interval`, `credential_id`, `account`. Without a key or session token, an entry runs on your omp `devin` login.

```json
{
	"devin-team": {
		"kind": "devin",
		"description": "Devin, team org",
		"options": {
			"api_key_env": "DEVIN_TEAM_KEY",
			"default_mode": "lite",
			"max_acu_limit": 5
		}
	}
}
```

- **Spawn arguments and options:** `model` picks the Devin mode. `sessionId` messages an existing Devin session. `options` accepts `repos`, `playbook_id`, `child_playbook_id`, `knowledge_ids`, `secret_ids`, `secret_env` (names of hub environment variables sent once as session secrets), `attachment_urls`, `session_links`, `tags`, `max_acu_limit`, `platform`, `resumable`, `memory_enabled`, `structured_output_schema`, `credential_id`, and `account` (omp login for this job).
- **Lifecycle and output:** `new`, `claimed`, `resuming`, and `running` map to `running`; finished, waiting for user, or `suspended` for inactivity map to `done`; `suspended` for quota or credit reasons maps to `error`. Steering a `done` job reopens the session. `cancel` and deadlines terminate and archive the session. Requests honor `Retry-After` on 429, and session creation is never retried after a server error. `status` and `result` include `status_detail`, `url`, `pull_requests`, and `usage` (`unit: "acu"`); `result` adds attachments and structured output.
- **Inventories:** `sessions`, `session` (via `session` op with `sessionId`), `playbooks`, `knowledge`, `secrets` (metadata only), `snapshots`, `blueprints`, `platform`, plus `accounts` on an omp login.

#### Cursor and Grok Build Cloud Agents (`cursor`, `grok-cloud`)

One backend serves both: Grok Build Cloud Agents uses the Cursor Cloud Agents v1 API (`https://api.cursor.com`) with a Grok dashboard API key.

- **Environment variables:** `CURSOR_API_KEY` or `GROK_CLOUD_API_KEY` (plus `_FILE` variants re-read on every request), optional `CURSOR_API_URL` / `GROK_CLOUD_API_URL`, `CURSOR_POLL_INTERVAL` / `GROK_CLOUD_POLL_INTERVAL` (default `10s`).
- **Machine options:** `api_key_env`, `api_key_file`, `base_url`, `default_model`, `env_type` (`cloud`, `pool`, `machine`), `env_name`, `poll_interval`.
- **Spawn arguments and options:** `model` takes a model ID from the `models` inventory. `agentId` is derived from the job ID so a retried create cannot start a duplicate agent. `options` accepts `repos` (`url`, `url@ref`, or `{url, startingRef, prUrl}`), `repo`, `ref`, `branch`, `auto_create_pr`, `work_on_current_branch`, `skip_reviewer_request`, `mode` (`agent`, `plan`), `env_type`, `env_name`, `secret_env` (hub variable names sent as `envVars`), `mcp_servers`, and `model_params`.
- **Lifecycle and output:** `steer` sends `delivery: steer` into a running turn or starts a follow-up run after a run finishes. `cancel` stops the active run while leaving the agent and branch intact. `CREATING`, `RUNNING`, and `WAITING_FOR_BACKGROUND_WORK` map to `running`; `FINISHED` maps to `done`; `ERROR` and `EXPIRED` map to `error`; `CANCELLED` maps to `canceled`. `usage` reports the agent's token total.
- **Inventories:** `sessions` (agents), `session`, `runs`, `models`, `repositories`, `environments`, `usage`, `artifacts`, `me`.

#### Factory (`factory`)

Runs a job as a headless Droid turn through the Execute API (`https://api.factory.ai`) and polls the Sessions API.

- **Environment variables:** `FACTORY_API_KEY` or `FACTORY_API_KEY_FILE` (re-read on every request), optional `FACTORY_ORG_ID` (for login tokens; API keys ignore it), `FACTORY_API_URL`, `FACTORY_POLL_INTERVAL` (default `5s`), `FACTORY_APPROVAL_POLICY`.
- **Machine options:** `api_key_env`, `environment`, `computer`, `session`, `keep`, `approval_policy`, `autonomy`, `reasoning_effort`, `poll_interval`, `credential_id`, `account`. Without a key, an entry runs on your omp `factory-droid` login in the organization that login was made for.

```json
{
	"factory": {
		"kind": "factory",
		"description": "Factory Droid",
		"options": {
			"environment": "droid-environment",
			"approval_policy": "read-only"
		}
	}
}
```

- **Spawn arguments and options:** Target resolution checks `session` (same as `sessionId`), then `computer` (by ID or name), then `environment` (fresh computer from that Environment, or the org default). `model` takes a Factory model ID or `model:effort`; `reasoning_effort` sets effort explicitly on new sessions. `autonomy` (`off`, `low`, `medium`, `high`) applies after start. Fresh computers are deleted on completion or cancellation unless `keep: true` is set; existing computers and sessions are never deleted. `cancel` interrupts the running turn. `credential_id` or `account` pick the omp login for this job.
- **Approval policies (`approval_policy`):**
  - `read-only` (default): approves `low`-impact exec, MCP, script, and sandbox read calls once; denies writes, patches, edits, missions, and higher-impact commands; cancels AskUser prompts.
  - `escalate`: approves read-only calls and leaves others pending in `pending_approvals` on `status` (with `status_detail` set to `waiting_approval`). Answer them with `steer` using `approve` or `deny` (optionally followed by a request ID). Any other `steer` text sends a follow-up turn.
  - `deny`: denies every prompt.
  - `approve`: approves every prompt once (never persistent "always" choices).
- **Output and inventories:** `status` and `result` carry `factory_session_id`, `factory_computer_id`, `session_url`, whether a fresh computer was kept or deleted, and `factoryCredits` usage when reported. If the elicitation API is disabled for your organization, the job notes it once and prompts must be answered in the Factory app. Inventories: `sessions`, `computers`, `environments`, plus `accounts` on an omp login.

#### Gemini Managed Agents (`gemini-agents`)

Runs Google's Antigravity agent (the agent harness behind the Antigravity IDE) through the Gemini API Interactions API (`https://generativelanguage.googleapis.com/v1beta`), as background interactions in a Linux sandbox environment. It uses a Gemini API key, never a Google account login. This kind was called `antigravity` before; that name now belongs to the account-based Remote Agents backend below.

- **Credentials:** `GEMINI_AGENTS_API_KEY` or `GEMINI_AGENTS_API_KEY_FILE`, else `GEMINI_API_KEY` or `GEMINI_API_KEY_FILE` (files are re-read on every request), else an omp `google` API key from the auth broker. Optional `GEMINI_AGENTS_API_URL`, `GEMINI_AGENTS_POLL_INTERVAL` (default `10s`), and `GEMINI_AGENTS_API_REVISION` (`Api-Revision` header, default `2026-05-20`).
- **Machine options (`machines.json`):** `api_key_env`, `api_key_file`, `base_url`, `poll_interval`, `api_revision`, `credential_id`, `account`.
- **Spawn `options`:** `agent` (default `antigravity-preview-09-2026`, or the ID of a managed agent), `environment` (`remote` or an existing environment ID), `repo`/`repos` (GitHub `owner/repo` or a repository URL, cloned to `/workspace/<name>` in a new environment), `sources` (raw environment sources such as `inline` or `gcs`, passed through), `network` (egress allowlist or `"disabled"`, passed through), `max_total_tokens` (token budget per turn). The documented source format has no branch field, so ask for a branch in the prompt. `model` sets `agent_config.model`: `gemini-4-hydrogen` (default), `gemini-4-carbon`, `gemini-4-neon`, `gemini-3.8-flash`, `gemini-3.6-flash`, or `gemini-3.5-flash-lite`. Managed agents keep the model they were created with and refuse `model`.
- **Turns:** the job's `sessionId` is its latest interaction ID. `steer` on a finished job starts a follow-up interaction with `previous_interaction_id` in the same environment. A running interaction takes no input, so `steer` while it runs queues the text (`steerMode` `follow_up`) and the Supervisor sends it as the next turn when the current one ends. Spawning with `sessionId` continues that interaction the same way.
- **Statuses:** `completed` ends the job as `done` with the final model output as its result. `incomplete` (token budget reached) and `requires_continuation` also end as `done`; `steer` (for example `continue`) resumes. `failed` ends as `error` with the API's error messages. `requires_action` (the agent called a custom function, which the Supervisor cannot answer) ends as `error` and names the calls in `pending_function_calls`. Status shows `environment_id`, and token usage adds up across turns.
- **Cancel and deadlines:** `POST /interactions/{id}/cancel` stops the running interaction.
- **Inventories:** `session` (one interaction with its transcript; the API cannot list interactions), `environments`, `agents`, `credentials` (metadata only), `models`, plus `accounts` on an omp key. Header values in network rules and MCP server tools and self-hosted environment keys are redacted.

#### Antigravity Remote Agents (`antigravity`)

> [!WARNING]
> **Experimental. Likely to get your Google account banned.**
> This backend signs in to Antigravity from a third-party tool, which is against Google's terms, and Google has suspended accounts for it. A ban also locks the account out of the official `agy` CLI. For API access with no account risk, use `gemini-agents` with a Gemini API key.

Runs Antigravity Remote Agents, the cloud conversations behind `agy --remote-agent`, on the Antigravity plan of a Google account. It uses the omp `google-antigravity` login (from the omp-antigravity extension) and sends requests the way agy 1.6.1 does.

- **Opt-in:** the machine exists only with a `machines.json` entry, for example `{"antigravity": {"kind": "antigravity"}}`; it never appears in `machines` from a login or token alone.
- **Credentials:** the omp `google-antigravity` OAuth login from the auth broker (pinned with `credential_id` or `account`; a rejected token is refreshed through the broker once). Hosts without a broker can set `ANTIGRAVITY_ACCESS_TOKEN` or `ANTIGRAVITY_ACCESS_TOKEN_FILE` (a raw access token or agy's `antigravity-oauth-token` file, re-read on every request and never refreshed by the Supervisor). Optional `ANTIGRAVITY_API_URL` and `ANTIGRAVITY_POLL_INTERVAL` (default `10s`).
- **Machine options (`machines.json`):** `project`, `mode`, `permission_preset` (defaults for every job), `access_token_file`, `base_url`, `poll_interval`, `credential_id`, `account`.
- **Spawn arguments and options:** `model` takes a model ID from the `models` inventory (for example `gemini-helium-high`), its display name, or `default`; with `thinking`, `gemini-helium` plus `low` picks `gemini-helium-low`. `options` accepts `project` (project ID or title), `new_project` (a title, or `true` for the job title), `mode` (`default`, `accept-edits`, `plan`), `permission_preset` (`proceed-in-sandbox`, `always-proceed`), `credential_id`, and `account`. Without `project`, jobs use the project titled `Supervisor (<hub host>)`, created on first use the way agy creates `CLI Project (<host>)`. Repositories and other project resources are not set from the Supervisor; attach them to a project in the Antigravity app and name that project.
- **Mode and preset:** without options, the account's remote settings apply. `plan` sends agy's `/plan` command with each message, and `default` asks before file edits unless the preset is `always-proceed`. An explicit `mode` or `permission_preset` is stored on the job's conversation as soon as it exists.
- **Turns:** the job's `sessionId` is the conversation ID; spawning with `sessionId` (the full ID or the bare UUID agy prints) continues that conversation. A job first waits for the project's cloud environment to connect (status `starting environment`). `steer` sends a message right away, also into a running turn (`steerMode` `steer`); the job then ends when the conversation is idle after that message.
- **Statuses:** an idle conversation ends the job as `done` with the last agent reply as its result, or as `error` with the last step's error. When a step waits for a permission or other prompt, the job ends as `done` with `pending_interaction` and the prompt named in its detail; the Supervisor cannot answer these prompts, so steer a message or answer it in the Antigravity app. `usage` reports tokens.
- **Cancel and deadlines:** cancel the running turn the way agy's Escape does (`remote:cancelCascade`). The conversation stays.
- **Inventories:** `projects`, `sessions` (conversations; `project` filters by project ID), `session` (one conversation with its transcript), `models` (with remaining quota), plus `accounts` on an omp login.


#### Other cloud agents

Each backend below uses one API key (and `_FILE` variant re-read on every request) against its vendor REST API. Every backend also accepts `<PREFIX>_API_URL` and `<PREFIX>_POLL_INTERVAL` (use `COPILOT_AGENT_` for Copilot) and `machines.json` options `api_key_env`, `api_key_file`, `base_url`, and `poll_interval`. Keys never appear in job state, status, or logs.

| Kind | API and base URL | Required env vars | Spawn `options` | Steer | Cancel | Default poll | Inventories |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `jules` | Google Jules v1alpha (`jules.googleapis.com`, `X-Goog-Api-Key`) | `JULES_API_KEY` | `POST /sessions`: `source` (`sources/...`) or `repo`/`repos`, `branch`, `auto_create_pr`, `require_plan_approval` | `:sendMessage`; `approve` approves a pending plan | Deletes session | `15s` | `sessions`, `sources`, `activities` |
| `copilot` | GitHub Copilot agent tasks (`api.github.com`) | `COPILOT_AGENT_TOKEN` | `repo` (required), `repos`, `base_ref`, `head_ref`, `create_pull_request` (default `true`), `custom_agent`; `model` supported | `@copilot` PR comment | Untrack only | `20s` | `sessions` |
| `openhands` | OpenHands Cloud V1 (`app.all-hands.dev/api/v1`) | `OPENHANDS_API_KEY` | `app-conversations` with `repo`, `repos`, `branch` | `send-message` | Pauses sandbox | `15s` | `sessions`, `sandboxes` |
| `ona` | Ona (Gitpod) Connect `AgentService` (`app.ona.com/api`) | `ONA_API_KEY` (optional `ONA_AGENT_ID`, `ONA_PROJECT_ID`; machine options `agent_id`, `project_id`) | `StartAgent` + `SendToAgentExecution`: `project_id`, `environment_id`, `context_url`, `repo`, `repos`, `mode` (`execution`, `planning`) | `SendToAgentExecution` | `StopAgentExecution` | `15s` | `sessions` |
| `warp` | Warp Oz agent runs (`app.warp.dev/api/v1`) | `WARP_API_KEY` (optional `WARP_TEAM_UID`, `WARP_ENVIRONMENT_ID`; machine options `team_uid`, `environment_id`) | `POST /agent/runs`: `environment_id`, `mode` (`normal`, `plan`, `orchestrate`), `skill` | `followups` | `cancel` | `10s` | `sessions`, `environments`, `models` |
| `amp` | Amp External API v2 (`ampcode.com/api/v2`) | `AMP_API_KEY` (optional `AMP_PROJECT`) | `POST /threads`: `project`, `agent_mode`, `orb_size`, `orb_provider`, `orb_sandbox`, `space_id`, `labels` | `steer` message while working | Untrack only | `10s` | `sessions`, `projects` |
| `codegen` | Codegen API (`api.codegen.com`) | `CODEGEN_API_KEY`, `CODEGEN_ORG_ID` | `agent/run`: `repo_id`, `agent_type` (`codegen`, `claude_code`); `model` supported | `agent/run/resume` | Untrack only | `15s` | `sessions` |
| `kimi-agents` | Kimi Hosted Agents (`api.moonshot.ai/v1`, `kimi-api-version` header via `KIMI_API_VERSION`, default `2026-09-01-beta`) | `KIMI_API_KEY` (or an omp `moonshot` API key), `KIMI_AGENT_ID`, `KIMI_ENVIRONMENT_ID` | `POST /sessions` + `user.message`: `repo`, `repos`, `branch`, `mount_path`, `github_token_env`, `credential_id`, `account` | `user.message` | `user.interrupt` | `10s` | `sessions`, `agents`, `environments`, plus `accounts` on an omp key |

When a vendor state pauses for user input (idle thread or pending plan approval), the job transitions to `done` and `steer` reopens it. Collected pull request links appear in `pull_requests`, and `result` carries vendor extras such as Jules patches, OpenHands git changes, Ona outputs, and Amp usage.

### Self-hosted agent servers

Self-hosted backends are the only kinds that start a vendor CLI binary, either locally on the hub host or over SSH when the `machines.json` entry sets `sshHost`. The Supervisor speaks the agent's structured stdio protocol and never scrapes terminal output. These kinds must be configured in `machines.json`.

- **`acp`:** Any [Agent Client Protocol](https://agentclientprotocol.com) v1 agent over stdio. Known `options.agent` shortcuts: `grok` (`grok agent stdio`), `devin` (`devin acp`), `droid` (`droid exec --output-format acp`), `claude` (`claude-agent-acp`), `codex` (`codex-acp`), `gemini` (`gemini --acp`). Use `command` and `args` for any other ACP agent.
- **`grok-agent`:** Shorthand for `acp` running `grok agent stdio`. Set `auth_method: "grok.com"` and either log in on the host or point `GROK_AUTH_PROVIDER_COMMAND` in `env` at a token helper.
- **`codex-app-server`:** Drives `codex app-server` over JSON-RPC v2 (`turn/start`, `turn/steer`, `turn/interrupt`, `thread/unsubscribe`).

```json
{
	"build-grok": {
		"kind": "acp",
		"sshHost": "build-host",
		"home": "/home/me",
		"options": {
			"agent": "grok",
			"auth_method": "grok.com",
			"path": ["~/.local/bin"],
			"cwd": "~/work"
		}
	},
	"build-codex": {
		"kind": "codex-app-server",
		"sshHost": "build-host",
		"home": "/home/me",
		"options": {
			"approval_policy": "never",
			"sandbox": "workspace-write"
		}
	}
}
```

- **Shared machine options:** `agent` (ACP only) or `command` plus `args`, `path` (prepended to `PATH`), `env` (non-secret variables), `cwd` (default working directory; `~/` resolves against `home`; job `cwd` overrides it), `model`, `models` (selectors shown by `machines`), `poll_interval` (default `2s`), `idle_timeout` (default `30m`), `token_command`, and `token_env`.
- **ACP options:** `auth_method` (calls `authenticate` before the first session), `permissions` (`allow` default, or `reject`), `mode`, `effort` (`thought_level`), and `mcp_servers`. The Supervisor advertises no filesystem or terminal capability, so the agent uses its own tools and declines elicitations. Steering during an active turn queues the next prompt.
- **`codex-app-server` options:** `approval_policy` (default `never`), `sandbox` (default `workspace-write`), `effort`, `approvals` (`decline` default, or `accept`), and `login` (`api_key` or `chatgpt_tokens` paired with `token_command`, re-run on token refresh).
- **Per-launch tokens:** With `token_command` and `token_env`, the Supervisor runs `token_command` on the hub host on each start, parses a bare token or JSON (`access_token`, optional `account_id`, `plan_type`), and delivers it in `token_env` via the local environment or the first SSH stdin line, never on a command line. Nothing is persisted.
- **Effort and lifecycle:** Spawn `thinking` (or `model:level`) overrides machine `effort` (`turn/start` effort for Codex, `thought_level` for ACP agents that expose it; otherwise `status` includes `effort_note`). Self-hosted backends accept no spawn `options` keys. Processes stay warm between turns until `cancel`, deadline, or `idle_timeout`; a later `steer` or restart reconnects and resumes (`session/resume`, `session/load`, or `thread/resume`). Inventories: `sessions`, `models`, and `live`.

## Access policy

Without a policy file or machine `policy` blocks, every caller may use every tool and machine. Both `~/.omp/supervisor/policy.json` (or `SUPERVISOR_POLICY_FILE`) and `machines.json` are re-read on every call. If either file exists and fails to parse or validate, the Supervisor refuses every tool call until the file is fixed.

### Caller tokens and identity

`policy.json` maps named callers to SHA-256 digests of secret caller tokens (`printf %s "$TOKEN" | sha256sum`). Clients send their token in one of two ways:

- **`X-Supervisor-Caller-Token` header:** Set `SUPERVISOR_CALLER_TOKEN` or `caller_token` in `~/.omp/agent/supervisor-connection.json`. The `remote` and `cron` tools send it on every Supervisor call.
- **`Authorization` bearer header (`Authorization: Bearer`):** If `X-Supervisor-Caller-Token` is absent, a bearer token whose SHA-256 matches a caller identifies that caller. Listing a registry enrollment token's hash identifies clients that authenticate with it.

Requests without a recognized token are treated as `anonymous`. When `SUPERVISOR_MCP_AUTH` requires authentication, a recognized caller token also passes the `/mcp` bearer gate. Behind an MCP proxy or gateway, forward `X-Supervisor-Caller-Token` from the caller because identity is possession of the token, never the network hop. Treat caller tokens as secrets (`0600` files, private transport).

### Policy rules

Example `policy.json`:

```json
{
	"callers": {
		"ops": {
			"token_sha256": ["<sha256 of ops token>"]
		},
		"ci": {
			"token_sha256": ["<sha256 of ci token>"],
			"machines": ["build-box", "cursor"],
			"models": {
				"cursor": ["composer-2"],
				"*": ["@task", "anthropic/*"]
			},
			"ops": ["spawn", "status", "result", "events", "jobs", "machines", "models"],
			"tools": ["read", "grep", "glob", "find", "lsp"],
			"options": ["repo", "repos", "branch"]
		}
	},
	"anonymous": {
		"ops": ["machines", "status", "result"]
	}
}
```

Example machine `policy` block in `machines.json` (works on an SSH host, a backend entry, or the hub host's own ID with only `policy`):

```json
{
	"cursor": {
		"kind": "cursor",
		"policy": {
			"callers": ["ops", "ci"],
			"models": ["composer-2"],
			"options": ["repo", "branch"]
		}
	}
}
```

| Rule | Configured in | Behavior |
| --- | --- | --- |
| Machine access | Machine `policy.callers` (names, `*` for any named caller, `anonymous`) and caller `machines` (IDs or `*`/`?` globs) | Both must allow the launch. `machines` hides inaccessible targets, and `models`, `sessions`/`session`, and backend inventories on disallowed machines are refused. |
| Models | Machine `policy.models` and caller `models[<machine>]` (falling back to `models["*"]`) | Every applicable list must match. `@role` entries allow the role as configured on the destination; `provider/model` globs match the concrete model behind any route prefix. Explicit `fallback` entries must match concrete patterns even when a role is allowed. Unresolved roles run under the model guard. |
| Supervisor tools | Caller `ops` (tool names, `spawn` for `run`, `cron:<action>`, `subagents:<action>`) | `tools/list` hides unlisted tools and calls to them are refused. |
| Job tools | Machine `policy.tools` and caller `tools` | Acts as a cap. Requested `tools` must stay within every cap; omitting `tools` applies the intersection of all caps as `omp --tools`. `team`, the [messaging](#messages-between-jobs) tool of synced jobs, is named here like the others. |
| Backend options | Machine `policy.options` and caller `options` | Allowlist of spawn `options` keys. Omit `secret_env` and `github_token_env` to prevent callers from forwarding hub host variables to vendors. |
| Backend model IDs | Machine `policy.model_ids` | Maps a vendor model ID (or `default` for the vendor's default pick) to a `provider/model` policy ID. |

Omitted fields impose no restriction. An empty list allows nothing, except an empty `tools` cap, which is rejected as a configuration error. Schedules, crons, and continuations record the creating caller and re-check permissions at launch time; if that caller is later removed from `policy.json`, its stored launches are refused instead of falling back to `anonymous`.

## Model policy

### Automatic session policy forwarding

The `omp` client extension automatically forwards your session's model policy on every `spawn`, `schedule`, and `cron` (`create`, `update`, `run`) call via `caller_model_policy`. It reads:

- `modelPolicy` from your global `omp` settings (`mode`, `models` with allowed effort levels, `routes`, and `chainOnly`).
- `enabledModels` from your project or global `omp` settings (with non-glob entries resolved through the session's model registry).

`caller_model_policy` narrows launches to what your own `omp` session is permitted to run and never widens administrator rules in `policy.json` or `machines.json`. It applies whether or not `policy.json` exists.

### Modes and turning it off

`modelPolicy.mode` accepts three values on both the calling `omp` session and the destination host:

- `enforce` (default when `modelPolicy.models` is configured): refuses out-of-policy launches before starting the job and returns the reason along with the allowed roles and models.
- `report`: launches the job and records violations in `policy_violations` on `run`, `status`, and `result`.
- `off`: disables `modelPolicy` enforcement completely.

To turn off automatic model policy enforcement, set `modelPolicy.mode: off` in your `omp` settings or leave `modelPolicy` unconfigured. An older `omp` binary or host helper that does not support `omp models --policy --json` skips the destination check.

### Role resolution, routing, and model guard

Before launching on an `omp` host, the Supervisor queries `omp models --policy --json` on the destination (cached for 5 minutes; 1 minute on error) and checks `model` and `thinking` using the same rules as the `task` tool:

- Roles such as `@task` resolve against the destination's `modelRoles`. Omitting `model` runs the destination's `@default` role. A job with `sync` uses the roles of the hub's machine instead.
- Canonical `provider/id:level` selectors and explicit `fallback` entries are rewritten to the destination's configured route when the destination maps them.
- Child `omp` processes run with `OMP_MODEL_POLICY=enforce` so they apply the host policy to their own model switches.
- **`fallback` modes:** A concrete `model` defaults to `none` (no fallback chains; if another model answers, the model guard stops the job with `termination_reason` set to `model_guard` and exit code `125`). `chain` uses the destination's fallback chains (the default for roles and the default model). A comma-separated list of concrete `provider/model` selectors allows only those fallbacks in order.
- To keep a role on its configured model, pass `model: "@task", fallback: "none"`. This disables automatic fallback in the child. The separate model guard applies to concrete model IDs, not role names.

### Waiting for a provider retry

When an `omp` RPC worker announces a retry, Supervisor keeps the job running during the wait. `status` and `events` expose `retry_state` with the attempt, retry budget, delay, start time and sanitized error. The field returns to `null` when the wait ends.

The plugin notifies the parent of rate limits and other waits of at least a minute without releasing the job's result or its wave. The notification gives the next attempt time. The job deadline still applies: use `extend` if the worker needs more time, or `cancel` to stop it. Whether the worker waits for a quota reset depends on the destination's `omp` retry settings.

If normal retries run out and the provider gives a usable quota reset time, Supervisor can pause the job and resume the same session at most twice. Pauses survive a Supervisor restart. `retry_state.recoveryAttempt` identifies a pending recovery and `quota_recoveries` counts automatic resumptions. Recovery never extends the original deadline, raises the cost limit or undoes a cancellation.

### Model policy on agent backends

Agent backends participate in model rules through their model IDs:

- Map a vendor model ID (or `default` for the vendor's automatic model pick) to a policy ID using `policy.model_ids` in `machines.json`, for example `{"default": "openai/gpt-5.6"}`.
- Unmapped vendor IDs match as written (a slashless ID matches a literal trailing model name in a pattern).
- When a model rule applies, a backend launch whose default model is not mapped in `policy.model_ids` is refused.
- On `factory`, `options.reasoning_effort` counts as the launch effort for `modelPolicy` effort checks.

## Job tools, cost limits, and backend options

- **Tool allowlists (`tools`):** Pass `tools: ["read", "grep", "glob"]` on `remote` op `spawn` (MCP `run`) or `cron` to pass `omp --tools` to the child. Any `policy.json` `tools` or `machines.json` `policy.tools` caps narrow this list further, and continuations inherit the job's tool limit.
- **Cost budgets (`maxCost` / `max_cost`):** Pass a USD budget such as `"0.25"` on `spawn` or `cron` to pass `omp --max-cost`. A job that hits its budget exits with code `3` and status `error`.
- **Agent backend limits:** Cloud and self-hosted backends in this build have no per-job tool allowlist and refuse a `tools` restriction rather than silently ignoring it. `max_cost`, `continue`, and `yolo` apply to `omp` hosts only.
- **Backend `options`:** Pass vendor-specific keys inside the `options` object on `spawn`. Each backend validates keys against its allowlist (`backendSpawnOptions`) and refuses unknown keys or top-level copies of option keys. `omp` hosts refuse `options`.

## Cron and schedules

### One-shot follow-ups with `schedule`

Use `remote` op `schedule` (MCP tool `schedule`) to queue a prompt that starts when a target finishes (`done` or `error`). Canceling the target also cancels pending follow-ups.

- Schedules are persisted in `<SUPERVISOR_DATA_DIR>/schedules` and survive Supervisor restarts.
- `machine`, `cwd`, and `model` default to the target job's values (`thinking` inherits when `model` is inherited). `resume` defaults to `true` so the follow-up continues the target's `omp` session (`-r`).
- If the target job is already finished, the follow-up starts immediately. With `resume` enabled, a missing session fails the schedule instead of starting from scratch.
- Cancel a pending schedule with `remote` op `cancel` and `scheduleId: "sch_..."`.

### Recurring jobs with `cron`

The plugin registers the `cron` tool and `/supervisor cron`. If `omp` or another extension already provides a `cron` tool at session start, the plugin leaves it in place; `/supervisor cron` still manages Supervisor crons, and `/supervisor status` shows which one is in use. Each cron run is a regular Supervisor job with its own `omp` session, visible in `jobs` and readable via `result`. Definitions live under `<SUPERVISOR_DATA_DIR>/crons` and full reports under `crons/reports/<cron_id>/<job_id>.md`, so schedules keep running after `omp` exits and resume after Supervisor restarts. Replies come back as compact lines (one per cron or run, report previews cut to 200 characters); the raw reply stays in the tool result's details.

- **Schedule syntax:** `every 2m` or `every 1h30m` (minimum `1m`), `cron 0 9 * * 1-5` (5-field expression or `@hourly`, `@daily`, `@weekly`, `@monthly`), `at 2026-12-08T09:00:00Z`, `at 14:05`, or `in 2h`. Pass `tz` (IANA zone) for cron expressions and wall-clock times.
- **Per-run options:** `cwd`, `machine`, `model`, `thinking`, `fallback`, `maxTime` (default `30m`, max `24h`), `tools`, `maxCost`, and `yolo`.
- **Missed runs and retries:** An occurrence delayed past its grace window (half the period, clamped to `2m..2h`) runs once on recovery when `missed: "catch_up"` (default) or is skipped when `missed: "skip"`. A cron never overlaps itself. Failed runs retry `retries` times (`0..5`, default `1`) with backoff (`1m`, `4m`, `16m`, `1h`). At most `SUPERVISOR_CRON_MAX_CONCURRENT` (default `4`) cron runs execute concurrently.
- **Silent runs:** A run whose final message is `[SILENT]` (or starts or ends with that line) is recorded in history with status `silent` and not delivered.
- **Delivery targets (`deliver`):** Failed deliveries retry from a durable outbox (up to 6 attempts: `30s`, `2m`, `10m`, `30m`, `1h`). `${VAR}` references in `url` and `headers` expand from the Supervisor's environment so secrets stay out of cron files.
- **Management actions:** `create`, `list`, `get`, `history` (each run's job ID, report, and delivery results), `update`, `pause`, `resume`, `run` (immediate run), and `delete`.

| Type | Shorthand | Object fields | Behavior |
| --- | --- | --- | --- |
| `file` | `file` or `file:/abs/path` | `path`, `mode` (`append` or `overwrite`) | Appends or writes a Markdown report (default `crons/reports/<id>/deliveries.md`). |
| `agent` | `agent:self` or `agent:<id>` | `to`, `mode` (default `aside`, or `follow_up` for a job whose `omp` has no `aside`) | Delivers to the creating session (`agent:self`), a registered session, or a running `sub_` job. |
| `webhook` | `webhook:<url>` | `url`, `headers` | Sends a JSON POST with `event: "cron.run"`, `title`, `text`, `report`, `status`, and IDs. |
| `email` | `email:<a@b,c@d>` | `to`, `subject`, `mailbox`, `url`, `headers` | Calls `send_email` via `url` or `SUPERVISOR_EMAIL_MCP_URL`. |
| `mcp` | Object only | `url`, `tool`, `arguments`, `headers` | Calls any streamable-HTTP MCP tool, substituting `{{title}}`, `{{text}}`, `{{report}}`, `{{status}}`, `{{name}}`, and `{{job_id}}`. |

Examples:

```text
/supervisor cron add every 1h --to agent:self --to file --tools web_search --max-cost 0.10 -- Check for new dependency releases and report items needing action.
/supervisor cron list
/supervisor cron history <id or name>
/supervisor cron pause <id or name>
/supervisor cron resume <id or name>
/supervisor cron run <id or name>
/supervisor cron rm <id or name>
```

## Registry, multi-host hubs, and auth

### Multi-host hub and client setup

Run one hub service and point other `omp` machines at it over a private network such as Tailscale or a private LAN. Never bind `0.0.0.0` on a host with a public interface.

1. On the hub, bind the service to a private address:

```text
/supervisor hub 100.x.y.z
```

This saves the listen host in `~/.omp/supervisor/plugin-hub.json`, restarts a plugin-managed service on that address (leaving externally managed services untouched), updates `~/.omp/agent/supervisor-connection.json`, and prints the client setup instructions. Restart `omp` on the hub afterwards. Run `/supervisor hub` with no argument to return to loopback. Hub-admin commands (`/supervisor hub` and `/supervisor target`) refuse to run on clients of a remote hub.

2. On each client machine, copy `~/.omp/supervisor/registry-token` from the hub to a private file (for example `~/.omp/supervisor/hub-token`, mode `0600`) and export `SUPERVISOR_URL` and `SUPERVISOR_TOKEN`:

```sh
export SUPERVISOR_URL=http://100.x.y.z:18200
export SUPERVISOR_TOKEN="$(cat ~/.omp/supervisor/hub-token)"
```

```powershell
$env:SUPERVISOR_URL = "http://100.x.y.z:18200"
$env:SUPERVISOR_TOKEN = (Get-Content "$HOME/.omp/supervisor/hub-token" -Raw).Trim()
```

Environment variables reach the `remote` and `cron` tools and agent registration. Putting `url` and `token` in `~/.omp/agent/supervisor-connection.json` also works: the plugin reads the file at session start and never exports it into `process.env`. Any client whose `SUPERVISOR_URL` differs from its local hub address skips local bootstrap.

### Authentication and token model

- **`/mcp` endpoint (`SUPERVISOR_MCP_AUTH`):** Defaults to `auto`, which requires `Authorization: Bearer <token>` whenever the listen host is not loopback, and rejects unauthenticated calls with HTTP 401. Set `required` or `off` to override. `/health` always stays open. Both registry enrollment tokens and configured `policy.json` caller tokens pass the bearer gate.
- **Two-tier registry tokens:** Registration is never anonymous. If `SUPERVISOR_REGISTRY_TOKEN` is unset, the hub generates a random enrollment token into `<SUPERVISOR_DATA_DIR>/registry-token` (`0600`). Enrollment tokens only register sessions; each registration mints a per-agent token for heartbeat, inbox, ack, and unregister calls. Tokens are compared in constant time and persisted only as SHA-256 hashes.
- **Rotation:** `SUPERVISOR_REGISTRY_TOKEN` accepts a comma-separated list (and merges lines from `SUPERVISOR_REGISTRY_TOKEN_FILE`). Add a new token alongside the old one, restart the hub, update clients, remove the old token, and restart again. Existing per-agent tokens stay valid throughout.
- **Hardening and limits:** Restrict registrations with `SUPERVISOR_REGISTRY_ALLOW_MACHINES` and `SUPERVISOR_REGISTRY_ALLOW_NAMES` (comma-separated globs), or disable registration with `SUPERVISOR_REGISTRY_DISABLED=1`. Built-in caps: 64 KiB request bodies, 32 KiB per prompt, 50 queued prompts per agent, 200 concurrent agents (`SUPERVISOR_REGISTRY_MAX_AGENTS`), and HTTP 429 rate limiting after 30 failed auth attempts in 5 minutes.

### Agent registration and standalone client

Interactive sessions register automatically through the plugin extension. For headless or script-managed RPC sessions on another host, run the bundled `plugins/supervisor/src/client/omp-supervisor-agent.mjs` with Node.js 18+ or Bun:

```sh
SUPERVISOR_URL=http://100.x.y.z:18200 \
SUPERVISOR_TOKEN="$(cat ~/.omp/supervisor/hub-token)" \
SUPERVISOR_MACHINE=mac-mini \
  node plugins/supervisor/src/client/omp-supervisor-agent.mjs \
  --name mac-mini:project --cwd ~/code/project
```

Flags: `--url`, `--token`, `--name`, `--machine`, `--cwd`, `--model`, `--prompt`, `--ttl`, `--yolo`, `--verbose`.

Registry HTTP endpoints under `/api/agents`:

| Endpoint | Auth | Purpose |
| --- | --- | --- |
| `POST /api/agents/register` | Enrollment bearer | Enroll a session and mint a one-time `agent_token`. |
| `POST /api/agents/{id}/heartbeat` | Agent bearer | Keep registration live and update `host`, `model`, `title`, `cwd`, `session_id`, `busy`, and `turn_ended_at`. |
| `GET /api/agents/{id}/inbox?wait=25` | Agent bearer | Long-poll (max `60s`) for queued prompts. |
| `POST /api/agents/{id}/ack` | Agent bearer | Report delivery result or error. |
| `POST /api/agents/{id}/unregister`, `DELETE /api/agents/{id}` | Agent bearer | Graceful disconnect. |

Registrations persist under `<SUPERVISOR_DATA_DIR>/agents/`. Without a heartbeat within `ttl_seconds` (default `90`, range `15..900`), an agent becomes `stale` and is removed 10 minutes later.

## Configuration reference

### Core server, policy, and client environment variables

| Variable | Default | Scope | Description |
| --- | --- | --- | --- |
| `FASTMCP_HOST` | `127.0.0.1` | Server | Listen address for the Supervisor binary. |
| `FASTMCP_PORT` | `8000` | Server | Listen port when running the binary directly. |
| `SUPERVISOR_PORT` | `18200` | Plugin | Port used when the plugin bootstraps the local hub. |
| `SUPERVISOR_DATA_DIR` | `~/.omp/supervisor` | Server, plugin | Directory for jobs, logs, schedules, crons, agents, `registry-token`, and `hub-id`. |
| `SUPERVISOR_MACHINE` | OS hostname, then `supervisor-local` | Server, client | Local machine ID in `machines` and default reported machine alias. |
| `OMP_BIN`, `OMP_PATH` | `~/.local/bin/omp`, then `PATH`, `/usr/local/bin`, `/usr/bin` | Server, client | Path to the `omp` executable used for jobs. |
| `OMP_SESSIONS_DIR` | `~/.omp/agent/sessions` | Server | Directory scanned by `sessions` and `session`. |
| `SUPERVISOR_MCP_AUTH` | `auto` | Server | `/mcp` bearer gate: `auto` (required off loopback), `required`, or `off`. |
| `SUPERVISOR_POLICY_FILE` | `~/.omp/supervisor/policy.json` | Server | Path to the access policy file. |
| `SUPERVISOR_REMOTE_MACHINES_FILE` | `~/.omp/supervisor/machines.json` | Server, plugin | Path to the launch machines allowlist. |
| `SUPERVISOR_REPOS_FILE` | `~/.omp/supervisor/repos.json` | Server, plugin | Path to the private [`sync` config](#config-files). |
| `SUPERVISOR_GITLEAKS` | `gitleaks` on `PATH` | Server | Path to the `gitleaks` binary that scans snapshots for secrets. |
| `SUPERVISOR_TEAM_LIMIT` | `30/10` | Server | Messages and questions a synced job may send in 10 minutes. |
| `SUPERVISOR_SYNC_RECONNECT_MINUTES` | `30` | Server | Minutes (`1..1440`) a synced job tries to reach its host again after a lost connection. |
| `SUPERVISOR_CHECKOUT_DAYS` | `7` | Server | Days (`1..36500`) a finished synced job keeps its checkout on the host. |
| `SUPERVISOR_AUTH_BROKER_URL`, `OMP_AUTH_BROKER_URL` | omp's `auth.broker.url`, else `http://127.0.0.1:8765` when a broker bearer exists | Server | omp auth broker serving omp logins to `devin`, `factory`, `kimi-agents`, `gemini-agents`, and `antigravity`, and to synced jobs on [hosts without a model login](#hosts-without-a-model-login). |
| `SUPERVISOR_AUTH_BROKER_TOKEN`, `OMP_AUTH_BROKER_TOKEN` | omp's `auth.broker.token` | Server | omp auth broker bearer token. |
| `SUPERVISOR_AUTH_BROKER_TOKEN_FILE` | `~/.omp/auth-broker.token` | Server | File holding the omp auth broker bearer token. |
| `SUPERVISOR_RPC_EXIT_GRACE_SECONDS` | `60` | Server | Seconds (`1..3600`) after stdin EOF before signaling an RPC child. |
| `SUPERVISOR_REGISTRY_TOKEN` | Generated file | Server | Comma-separated enrollment tokens. |
| `SUPERVISOR_REGISTRY_TOKEN_FILE` | `<data>/registry-token` | Server, plugin | File with enrollment tokens (one per line), merged with env tokens. |
| `SUPERVISOR_REGISTRY_ALLOW_MACHINES` | Any | Server | Comma-separated glob allowlist for registered `machine` names. |
| `SUPERVISOR_REGISTRY_ALLOW_NAMES` | Any | Server | Comma-separated glob allowlist for registered agent names. |
| `SUPERVISOR_REGISTRY_MAX_AGENTS` | `200` | Server | Maximum concurrent agent registrations. |
| `SUPERVISOR_REGISTRY_DISABLED` | Unset | Server | Set to `1` to return HTTP 503 on all `/api/agents` endpoints. |
| `SUPERVISOR_CRON_MAX_CONCURRENT` | `4` | Server | Maximum concurrent cron runs (`1..64`). |
| `SUPERVISOR_CRON_TICK_SECONDS` | `15` | Server | Cron scheduler tick interval in seconds (`1..3600`). |
| `SUPERVISOR_EMAIL_MCP_URL` | Unset | Server | Email MCP endpoint for `email:` cron delivery targets. |
| `SUPERVISOR_EMAIL_MCP_HEADERS` | Unset | Server | JSON object of extra HTTP headers for `SUPERVISOR_EMAIL_MCP_URL`. |
| `SUPERVISOR_EMAIL_MCP_SERVER` | `email` | Server | Server name for code-mode email gateways. |
| `SUPERVISOR_CAPTURE_COALESCE_MS` | `1000` | Server | Coalescing window in ms (`0..60000`; `0` keeps byte-exact logs). |
| `SUPERVISOR_CAPTURE_COMPRESS` | On | Server | Set to `0`, `false`, `off`, or `no` to keep finished captures uncompressed. |
| `SUPERVISOR_CAPTURE_ARCHIVE_TARGET` | Unset | Server | Optional `user@host:/abs/path` destination for acknowledged captures. |
| `SUPERVISOR_CAPTURE_ARCHIVE_RETENTION_DAYS` | `30` | Server | Days (`1..365`) to retain archived captures before cleanup. |
| `SUPERVISOR_CAPTURE_FORBIDDEN` | Unset | Server | Path subtree blocked from capture archiving. |
| `SUPERVISOR_PUBLIC_BASE_URL` | Unset | Server | Public base URL for webhook answer callbacks. |
| `SUPERVISOR_COMPLETION_WEBHOOKS` | Unset | Server | JSON array of opt-in `grok-*` webhook peers. |
| `SUPERVISOR_CALLBACK_WEBHOOKS` | Unset | Server | JSON array of other completion targets, each with `id`, `name`, `url` and `key`. |
| `SUPERVISOR_URL` | Connection file, then local hub | Client | Hub base URL. |
| `SUPERVISOR_TOKEN` | Connection file, then local token | Client | Hub enrollment token. |
| `SUPERVISOR_CALLER_TOKEN` | Connection file `caller_token` | Client | Secret token sent in `X-Supervisor-Caller-Token` for `policy.json`. |
| `SUPERVISOR_MCP_URL` | `supervisor.mcpUrl`, then `<url>/mcp` | Client | Override MCP endpoint for `remote` and `/supervisor`. |
| `SUPERVISOR_BOOTSTRAP` | On | Plugin | Set to `0` to disable automatic binary download and local hub startup. |
| `SUPERVISOR_AGENT_FORCE` | Off | Client | Set to `1` to enable bootstrap and registration in headless sessions. |
| `SUPERVISOR_AGENT_NAME` | `<machine>:<cwd>` | Client | Default agent display name. |
| `SUPERVISOR_TTL_SECONDS` | `90` | Client | Registration heartbeat TTL in seconds (`15..900`). |
| `SUPERVISOR_AGENT_MODEL` | Unset | Standalone client | Default `--model` for `omp-supervisor-agent.mjs`. |
| `SUPERVISOR_AGENT_VERBOSE` | Off | Standalone client | Set to `1` for verbose logging in `omp-supervisor-agent.mjs`. |

### Cloud backend environment variables

Every key variable except `DEVIN_API_KEY` supports a `<VAR>_FILE` counterpart that is re-read on every request.

| Backend | Credential variables | Optional variables |
| --- | --- | --- |
| `devin` | `DEVIN_API_KEY` (or `DEVIN_SESSION_TOKEN`, `DEVIN_SESSION_TOKEN_FILE`, or the omp `devin` login with a `machines.json` entry) | `DEVIN_ORG_ID`, `DEVIN_DEFAULT_MODE`, `DEVIN_MAX_ACU_LIMIT`, `DEVIN_API_URL`, `DEVIN_POLL_INTERVAL` (`15s`) |
| `cursor` | `CURSOR_API_KEY`, `CURSOR_API_KEY_FILE` | `CURSOR_API_URL`, `CURSOR_POLL_INTERVAL` (`10s`) |
| `grok-cloud` | `GROK_CLOUD_API_KEY`, `GROK_CLOUD_API_KEY_FILE` | `GROK_CLOUD_API_URL`, `GROK_CLOUD_POLL_INTERVAL` (`10s`) |
| `factory` | `FACTORY_API_KEY`, `FACTORY_API_KEY_FILE` (or the omp `factory-droid` login with a `machines.json` entry) | `FACTORY_ORG_ID`, `FACTORY_API_URL`, `FACTORY_POLL_INTERVAL` (`5s`), `FACTORY_APPROVAL_POLICY` (`read-only`) |
| `jules` | `JULES_API_KEY`, `JULES_API_KEY_FILE` | `JULES_API_URL`, `JULES_POLL_INTERVAL` (`15s`) |
| `copilot` | `COPILOT_AGENT_TOKEN`, `COPILOT_AGENT_TOKEN_FILE` | `COPILOT_AGENT_API_URL`, `COPILOT_AGENT_POLL_INTERVAL` (`20s`) |
| `openhands` | `OPENHANDS_API_KEY`, `OPENHANDS_API_KEY_FILE` | `OPENHANDS_API_URL`, `OPENHANDS_POLL_INTERVAL` (`15s`) |
| `ona` | `ONA_API_KEY`, `ONA_API_KEY_FILE` | `ONA_AGENT_ID`, `ONA_PROJECT_ID`, `ONA_API_URL`, `ONA_POLL_INTERVAL` (`15s`) |
| `warp` | `WARP_API_KEY`, `WARP_API_KEY_FILE` | `WARP_TEAM_UID`, `WARP_ENVIRONMENT_ID`, `WARP_API_URL`, `WARP_POLL_INTERVAL` (`10s`) |
| `amp` | `AMP_API_KEY`, `AMP_API_KEY_FILE` | `AMP_PROJECT`, `AMP_API_URL`, `AMP_POLL_INTERVAL` (`10s`) |
| `codegen` | `CODEGEN_API_KEY`, `CODEGEN_API_KEY_FILE`, `CODEGEN_ORG_ID` | `CODEGEN_API_URL`, `CODEGEN_POLL_INTERVAL` (`15s`) |
| `kimi-agents` | `KIMI_API_KEY`, `KIMI_API_KEY_FILE` (or an omp `moonshot` API key), `KIMI_AGENT_ID`, `KIMI_ENVIRONMENT_ID` | `KIMI_API_URL`, `KIMI_API_VERSION` (`2026-09-01-beta`), `KIMI_POLL_INTERVAL` (`10s`) |
| `gemini-agents` | `GEMINI_AGENTS_API_KEY`, `GEMINI_AGENTS_API_KEY_FILE`, else `GEMINI_API_KEY`, `GEMINI_API_KEY_FILE` (or an omp `google` API key) | `GEMINI_AGENTS_API_URL`, `GEMINI_AGENTS_API_REVISION` (`2026-05-20`), `GEMINI_AGENTS_POLL_INTERVAL` (`10s`) |
| `antigravity` | the omp `google-antigravity` login with a `machines.json` entry, or `ANTIGRAVITY_ACCESS_TOKEN`, `ANTIGRAVITY_ACCESS_TOKEN_FILE` | `ANTIGRAVITY_API_URL`, `ANTIGRAVITY_POLL_INTERVAL` (`10s`) |

### `machines.json` fields

`machines.json` is a JSON object keyed by exact machine ID.

| Field | Applies to | Description |
| --- | --- | --- |
| `sshHost`, `command`, `home` | SSH `omp` host | Required for SSH targets. `sshHost` is the SSH destination, `command` runs `omp-rpc-host.mjs`, and `home` is the default `cwd`. |
| `kind` | Backend | Omit or set `"omp"` for SSH `omp` hosts; otherwise set a cloud or self-hosted backend kind. |
| `options` | Backend | Kind-specific machine defaults (never store raw secrets; use `*_env` or `*_file` keys). |
| `sshHost`, `home` | Self-hosted backend | Optional for `acp`, `grok-agent`, and `codex-app-server` to run the agent over SSH instead of locally. |
| `default` | Any | Boolean; at most one entry may set `true` to handle launches that omit `machine`. |
| `description`, `hostname`, `platform`, `architecture` | Any | Optional metadata returned by `machines` (`platform`: `linux`, `darwin`, `win32`; `architecture`: `arm64`, `x64`). |
| `proxyCommand`, `factoryComputer`, `sshOptions` | SSH `omp` host | Optional SSH relay settings (`proxyCommand` and `factoryComputer` are mutually exclusive). |
| `maxCommands` | SSH `omp` host | How many [setup commands](#setup) of synced jobs may run there at once (default `2`). |
| `limits`, `group`, `tags` | SSH `omp` host | What [`machine: "auto"`](#let-the-hub-choose-the-host) reads: `limits` is `{agents, min_free_mb, min_free_disk_mb, max_cpu_percent}` (default `32`, `4096`, `10240`, `80`; the [disk space](#let-the-hub-choose-the-host) also counts for a named host), `group` names a shared limit, `tags` is a list of strings. |
| `via` | SSH `omp` host | The host this one is reached through, named when it [does not answer](#when-a-host-does-not-answer). Without it, the ssh config's `ProxyJump`. |
| `start` | SSH `omp` host | The command that [starts the host](#start-a-host-that-is-off) when it gives no answer to a synced job, as a list of the program and its arguments. |
| `policy` | Any (including local hub ID) | Machine access policy (`callers`, `models`, `tools`, `options`, `model_ids`). |

## Troubleshooting

- **Check service health first:** Run `/supervisor status` in `omp`. It reports the mode, URL and MCP endpoint sources, health check, `/mcp` auth state, token source, registered agent ID, and active job tracker. Local plugin service logs live at `~/.omp/supervisor/plugin-service.log`.
- **Plugin says it is inactive:** A standalone copy exists at `~/.omp/agent/extensions/supervisor-agent.js`. Remove that file to use the plugin, or uninstall the plugin to use the standalone copy.
- **HTTP 401 on `/mcp`:** Non-loopback hubs require a bearer token under default `SUPERVISOR_MCP_AUTH=auto`. Verify `SUPERVISOR_TOKEN` matches the hub's `~/.omp/supervisor/registry-token` (or that `SUPERVISOR_CALLER_TOKEN` matches a `policy.json` digest) and restart `omp`.
- **Every Supervisor tool call is refused with a parse error:** If `~/.omp/supervisor/policy.json` or `machines.json` exists but contains invalid JSON, unknown fields, duplicate token hashes, or an empty `tools` cap, the Supervisor fails closed until the file is corrected.
- **Launch refused by `modelPolicy` or stopped with `model_guard` (exit code `125`):** Check the allowed roles and models printed in the error, or run `remote` op `models`. To allow host fallback chains for a concrete model, pass `fallback: "chain"` or an explicit comma-separated fallback list. To disable `modelPolicy` enforcement, set `modelPolicy.mode: off` in `omp` settings.
- **`/supervisor target add` fails over SSH:** Confirm `ssh -o BatchMode=yes <sshHost> echo ok` succeeds without a passphrase prompt, that `node` 18+ is on `PATH` for non-interactive shells, and that `omp` is installed on the target. On Windows targets, enable OpenSSH Server and add your public key to `authorized_keys`.
- **Cannot steer a running job:** Mid-run steering requires an RPC job whose hub has not restarted, or a backend advertising `capabilities.backend.steer: true`. A synced job reconnects by itself after a hub restart. For a print-mode job or any other job after hub restart, wait for it to finish and send `steer` to continue its session, or queue a follow-up with `schedule`.
- **A job with `sync` is refused or fails:** See [`TROUBLESHOOTING.md`](plugins/supervisor/src/client/TROUBLESHOOTING.md#synced-jobs) for each error and its fix.
- **Updated extension behavior is missing or `aside` delivery is rejected:** Quit and resume your `omp` session so `omp` loads the updated extension code. `/reload-plugins` does not reload extension code.

## Build from source and license

Build the server binary with Go from the vendored source directory:

```sh
cd plugins/supervisor/src
go build -o supervisor .
```

Licensed under the [MIT License](LICENSE). Release binaries on the [releases](https://github.com/Xytronix/omp-supervisor/releases) page are built from the source in this repository.
