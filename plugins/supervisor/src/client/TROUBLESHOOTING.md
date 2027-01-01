# Interactive Supervisor client: deployment and diagnosis

The server's remote-machine launcher and an independently opened interactive
OMP session are separate paths. A successful `run(machine=...)` does not prove
that a terminal has enrolled. Verify that terminal's session ID and PID in
`agents`, then verify a later heartbeat.

## Install and activate

Distribute the version of `supervisor-agent.extension.js` shipped with the
Supervisor release to `~/.omp/agent/extensions/supervisor-agent.js`. Back up the
previous client. Server deployment alone does not update host copies. Gracefully
quit and resume the existing OMP session to load a changed extension; preserve
the session ID, model and any unrelated processes. `/reload-plugins` is not an
extension-code reload.

The client reads `~/.omp/agent/supervisor-connection.json` at every session start.
Its keys are `url`, `machine`, and `token`. `SUPERVISOR_URL`, `SUPERVISOR_MACHINE`
and `SUPERVISOR_TOKEN` override those values. Provision credentials through an
approved administrator action; restrict the file to its owner. Never commit or
print enrollment credentials, nor replace authentication with anonymous access.

Updated clients advertise `aside` in `capabilities`. A registration lacking that
exact capability rejects aside input before queue mutation, with an error asking
you to restart the session using the updated Supervisor bridge. Distribute the
updated client, then gracefully quit/resume as above; do not retry by relabeling
the registration. `labels.client_protocol=reply-ack-v2` remains a diagnostic
label, not the capability gate.

Missing or invalid configuration produces an actionable local warning. Temporary
network/server errors retry with capped exponential backoff and jitter; HTTP
Retry-After is honored. Authentication/configuration rejections stop automated
retries and require correction by an authorized operator, followed by resume.

## Synced jobs

These are the errors of jobs started with `sync`. The README section "Running a job on a copy of your files" explains the feature and its settings. "Hub machine" is the machine the Supervisor runs on.

### The launch is refused

Nothing of your repo was sent and no job was started, unless the entry says otherwise.

**The hub or the host**

- **`sync needs a session on the hub's own machine`** (also `/supervisor repo needs ...`): the hub reads your files, and this session uses a hub elsewhere. Start the job from a session on the hub machine that uses the local hub.
- **`sync needs a Supervisor hub newer than 0.13.0`**: update the hub.
- **`the launcher on "<name>" is too old for sync`**: run the `/supervisor target add ...` command from the error on the hub machine, then launch again. Updating the hub does not update the hosts. Read [what the command rewrites](../../../../README.md#running-a-job-on-a-copy-of-your-files) before you run it.
- **`this launch targets the Supervisor host`** or **`sync needs an SSH host`**: set `machine` to an SSH `omp` host.
- **`no answer from the host to hello`**: ssh failed or the host is off. Check `ssh -o BatchMode=yes <sshHost> echo ok` on the hub machine.
- **`sync reads and writes a repository on the Supervisor host`**, followed by a policy error: the access policy does not let this caller use the hub's own machine. An administrator has to allow it.
- **`schedule does not support sync`**, **`cron does not support sync`** or **`which schedule cannot follow`**: use `spawn` for a synced job. For a follow-up, wait until the job is final and use `steer`.
- **`the launch did not finish within 8m0s`**: the hub gave up before the plugin did, so no job was started. The error ends with the step it was in: reaching the host, the model gateway, the snapshot or the secret scan.
- **`Supervisor run failed: ... timed out`**: the plugin stopped waiting (after 10 minutes for a synced job, else 60 seconds), but the launch may still go through. Look at `remote` op `jobs` before you try again. An `idempotencyKey` makes a retry safe.

**Choosing the host (`machine: "auto"`)**

- **`no host fits this job`**: the error names each host and its reason.
  - `unreachable:` ssh failed or the host did not answer in time. Check `ssh -o BatchMode=yes <sshHost> echo ok` on the hub machine.
  - `full: agent limit reached` or `full: agent limit of group "..." reached`: wait, cancel a job, or raise the limit in `limits` or `groups`. `remote` op `jobs` shows what is running.
  - `full: ... MB of memory available` or `full: CPU above ...`: something on the host uses it, perhaps another hub or you. Free it, or change `min_free_mb` or `max_cpu_percent`.
  - `refused by policy:` the access or model policy does not allow this launch there.
  - `lacks the needs:` add the tag to the host's `tags`, or install the program where the non-login ssh shell finds it. A new program is seen after at most 10 minutes. To change what the repo asks, edit `needs`.
  - `no model access:` run `omp login <provider>` on the host or on the hub machine.
  - `the launcher on "<name>" is too old for sync`: see the entry above.
- **`needs an SSH omp host, and machines.json has none`**: add one with `/supervisor target add`.
- **`machine "auto" chooses the host of a synced job`**: add `sync`, or name a machine.
- **`<host> lacks what this repository needs`**: the named host lacks each listed item: a program on its `PATH`, a tag, or the operating system. Install the program there, name another machine, or, once the user agreed, launch with `sync.allow_missing: true`.
- **`the name "auto" is reserved`** (the row's `error` in `remote` op `machines`): rename that entry in `machines.json`.
- **`limits, group and tags are read for SSH omp hosts only`**: remove them from the named backend's entry.

To run on a host regardless, name it as `machine`.

**A host that does not answer**

- **A job stays in `waiting for host`**: the hosts in `sync.waiting_for` do not answer. Check `ssh -o BatchMode=yes <sshHost> echo ok` on the hub machine, then answer **Retry**, or wait: the hub tries at least once a minute. Cancel the job to give it up. It also waits while `repos.json`, `machines.json` or `policy.json` cannot be read; the Supervisor's log names the file.
- **`is skipped for this session`**: you answered **Skip**, or a session without a user or a subagent could not reach the host. Start a new session to use it again.
- **`was skipped for this session, and no other host can take the job`**: the held job ended without running. Launch it again from a new session once the host is back.

**The repo**

- **`sync is not turned on for <folder>`**: run `/supervisor repo on` in the repo. A committed `.omp-supervisor.json` never turns it on.
- **An error that names `repos.json` or `.omp-supervisor.json`** (`unknown key`, `must be ...`, `is not valid JSON`): fix the key it names. In `repos.json` a mistake in any entry stops every synced launch.
- **`cannot be set by a committed file`**: move `enabled`, `secret_scan` or `host_copies` to the private `repos.json`.
- **`both name <folder>; keep one`**: `repos.json` has two entries for the same repo. Delete one.
- **`it must be inside a git repository`**, **`it is a bare repository`** or **`it is not inside a working tree`**: set `cwd` to a folder of a normal checkout.
- **`its history is cut off, as in a shallow clone`**: run `git fetch --unshallow <remote>`, with the remote the shortened branch came from. Without a name git asks only the default remote, and may succeed without changing anything.
- **`cannot snapshot: ... is in progress`** or **`the index has unresolved conflicts`**: finish or abort the merge, rebase, cherry-pick or revert. Or use `"sync": {"from": "commit"}`, which sends only your current commit.
- **`snapshot of "<folder>" failed`**: git could not read a file. The message names it; make it readable, or ignore it.

**The secret scan and the size limit**

- **`gitleaks is not installed`**: install it on the hub machine, or set `SUPERVISOR_GITLEAKS` to its path for the Supervisor service. To send files unscanned, set `"secret_scan": false` in the repo's entry of `repos.json`.
- **`gitleaks found secrets`**: remove each secret. For one in an earlier commit, rewrite that commit. If it is not a secret, add `path:rule:line` to `.gitleaksignore` with the values from the error.
- **`the secret scan failed`**: run `gitleaks git` in the repo to see why. git older than 2.36 causes this too. `gitleaks did not finish within 3m0s` means that there is too much to scan: push your commits first, since commits on a remote are not scanned again.
- **`over the limit of <n> MB (max_new_mb)`**: ignore or remove the files it names. If they belong in the snapshot, raise `max_new_mb`, or launch once with `"sync": {"allow_large": true}`.

**Models**

- **`names no model for ... and omp on <host> lists no model it has a login for`**: pass `model` as `provider/id`, set a default role on the hub machine, or run `omp login <provider>` on the host.
- **`has no login for <model> and this machine has none it can pass on`**: run `omp login <provider>` on the host or on the hub machine. On the hub machine, an API key that is only in the environment does not count.
- **`this machine's model gateway could not start`**: the rest of the message has the cause.
  - `is too old for omp auth-gateway serve --clients`: run `omp update` on the hub machine.
  - `the configured auth broker at <url> does not answer`: start it with `omp auth-broker serve`, or remove the setting that names it.
- **`cannot tell which models <host> has a login for`**: run `omp models --json` on the host and fix what it reports.

**Agents**

- **`No agent is named "<name>"`** or **`is disabled by task.disabledAgents`**: use one of the names in the error.
- **`needs what a remote job cannot have`**: the agent's definition names something [a job cannot run](../../../../README.md#running-as-an-agent). Run it with `task`, or remove that from its definition.
- **`would get no tool`**: the agent's tools, the `tools` of the call and the policy have none in common. Change one of them.
- **`over the limit of 256 KB`**: shorten the agent's system prompt.
- **`agent needs omp's own agent discovery`**: update `omp` on the hub machine.

### `task` subagents do not move to another host

The chat says nothing when a spawn stays. Compare the call with [when a spawn moves](../../../../README.md#subagents-on-other-hosts), then check:

- **The repo:** `/supervisor repo show` prints whether `sync` is on and the `offload` mode.
- **The log:** when a spawn that should have moved stays, `omp`'s log has `Supervisor offload failed` with each such spawn's name, the host if a launch on it failed, and the reason. Nothing is logged without the hub's token, or when `extensionHandlers.toolCallTimeoutMs` is 3000 or less:
  - a config the hub names (`repos.json`, `machines.json`, the repo's config): fix that file.
  - `unreachable`, `Supervisor place timed out`, `HTTP 401`: start the hub, or set its token. For a timeout also raise `extensionHandlers.toolCallTimeoutMs`.
  - `machines.json has no SSH omp host this session may use`: add one; `remote` op `machines` lists what there is.
  - `no host fits: ...`: each host's own reason follows. Free agents or memory on it, add the missing need or model login, or fix its SSH connection.
  - `the hosts did not answer in time`: a first call after a quiet time can miss a slow host; the next one has its answer.
  - `"offload" is "on_request"` or `"land" is "branch"`: the setting changed during the call.
  - `the time omp gives the launch was used up`, `the launch took longer than omp waits`: a large repo can take longer than `omp`'s handler limit for its snapshot and secret scan. Raise `extensionHandlers.toolCallTimeoutMs`.
  - any other text is the error as the hub or `omp` gave it, such as a secret the scan found.

### A moved subagent's work is not in the folder

The result says why. Its work is on `supervisor/<job id>`; see it with `git diff <base>..supervisor/<job id>`.

- `the session that started the job ended`: nothing is written into a folder whose session is gone. Bring in what you need by hand.
- `ignored files are in the way`: move the named files, then take the work from the branch.
- A conflict the job's agent could not solve: merge the named files by hand.
- `holds part of the change`: git was cut off while it wrote into your folder. `sync.landing.partial` names the files. Save your own edits and files there, then run its finish or its undo command; both are `git` commands.
- `git cannot write ... skip-worktree, outside the sparse checkout or a submodule`: nothing was changed. Take what you need from the branch yourself.
- `index.lock exists`: a git command ran in the folder for more than 20 seconds, or one was interrupted and left the file. Remove it once no git command runs there.

### The job ends as an error

**Before the agent ran**

- **`The synced job could not start on <host>`**: the rest of the message has the cause.
  - `is not a folder in the snapshot`: a file has the name of the folder the job should start in. Use another `cwd`.
  - `invalid path`: the repo has a file name that Windows does not allow. Rename it, or use another host.
  - `refused the port forward the model gateway needs`: set `AllowTcpForwarding yes` in the host's `sshd_config` and reload `sshd`. A `PermitListen` there, or `permitlisten` in `authorized_keys`, must allow `127.0.0.1:*` (`localhost:*` does not cover it), and `AddressFamily inet6` leaves no address for the port. Or log in to the provider on the host.
- **`Setup on <host> could not run`**, **`failed with exit code <n>`** or **`did not finish within 30m0s`**: the report ends with the last output. If a tool is not found, use its full path: the command does not run in a login shell. Fix the cause, then start a new run. Two causes of `could not run` come from `env_file`:
  - `The env file ... does not exist on this host`: create it on the host, or fix `env_file`.
  - `Line <n> of the env file ... is not KEY=VALUE`: fix that line on the host.
- **`The Supervisor restarted while this job was preparing`** or **`during setup`**: start a new run.

**While the agent started or worked**

- **`Unknown tools in --tools`**: the host's `omp` has no [tool of that name](../../../../README.md#running-as-an-agent). Remove it from the call's `tools`, the agent or the policy.
- **`The model gateway extension did not route omp on this host`**: no request was sent. Update `omp` on the host. If that does not help, log in to the provider there.
- **`the request does not go through the Supervisor's model gateway`**: the agent or a subagent asked for a provider this job has no access to. Name a model of a listed provider, or log in on the host.
- **`Windows cannot start a process in a folder with a path of <n> characters`**: start the job from a folder higher up in the repo.
- **Exit code `3` and `cost_cap`**: the job reached `maxCost`. Its work was collected. Start a new run with a higher limit; a continued job counts what the session already spent.
- **`did not come back within 30m0s`**: the host was away longer than the hub [keeps trying](../../../../README.md#lost-connections). Steer the job once the host is back.
- **`was lost again after 3 resumes in a row`**: the connection drops each time before the agent finishes a step. Fix the connection, then steer the job.
- **`Another omp on <host> holds the session`**: someone opened the job's session on the host. Close that `omp`, then steer the job.
- **`omp forked the session`**: another process wrote to the session, so `omp` moved to a new one and the job was stopped. Its work was collected. Start a new run.
- **`no OMP session was ever seen`**: the host's `omp` is older than 19.4.2 and the connection dropped early. Update `omp` there and start a new run.

### The work did not land

`sync.landing.reason` and the result say why it waits on `supervisor/<job id>`. Fix the cause, then merge or cherry-pick the branch yourself, or `steer` the job: its new result is landed again. A conflict or a failed check is first given back to the job's agent ([repair](../../../../README.md#repair)).

- **`has uncommitted or ignored content the landing would overwrite`**: commit, stash or move the named files.
- **`has a conflict with <branch>`** or **`depends on uncommitted edits you had when it started`**: merge the branch yourself, or commit your edits and steer the job.
- **`the setup of the check ...`** or **`the check ...`** `failed with exit code <n>`: the reason ends with the last output.
- **`fails without the job's change too`**: fix the check or the branch first, then steer the job. The hub remembers this for the branch tip until it restarts.
- **`after <n> repair tries`**: the agent did not solve it. Merge the branch by hand, or steer the job with advice.
- **`the job's checkout on <host> could not be prepared for a repair`**: the reason follows. The work is on its branch.
- **`the files for a repair were not sent`**: the secret scan or the size limit found something in what you committed since the launch. Remove it, or merge the branch yourself.
- **`a conflict git left no markers for is unsolved`**: the agent did not change the named files, so neither side was chosen. Merge the branch and pick the content yourself.
- **`the <name> hook`** or signing failed: run the hook or your signing setup by hand in the repo.
- **`kept moving`**: the branch changed during every check. Steer the job when it is quieter.
- **`the combined commit could not be sent`** with `gitleaks found secrets` or `over the limit`: something you committed since the launch must not or cannot go to the host. Remove it, or merge the branch yourself.
- **`the change touches ..., which belongs to the hooks folder`**: read the change on the branch, then merge it yourself.
- **`the hooks cannot run: the worktree the job started in is gone`**: merge the branch yourself in a worktree that has the hooks.
- **`index.lock': File exists`**: another git command ran in the repo for more than 20 seconds, or one was interrupted and left the file. Remove the file it names once no git command runs.
- **`may hold part of the landing`**: git was cut off while it updated your files, or could not take them back. Save your own edits in the named files, then run the commands in `sync.landing.partial` to finish or undo the update. Remove `index.lock` first if it says so.

### No check command was saved

The job named `Propose setup and check commands for <repo>` has the reason in `sync.proposal.reason`. Fix it, or set `check` (and `setup`) in the repo's entry of `repos.json`, or `"check": ""` for none. After a `failed` one the hub does not try again for 7 days unless the config changes; after a `dropped` one it tries again at the next landing.

- **`the proposed check ... can only succeed`**: the agent proposed a command that checks nothing.
- **`the job wrote no omp-supervisor-proposal.json`**: the agent found no way to check the repo, or did not finish. Read its report.
- **`... on the unchanged code`**: the setup or the check fails without any change; the reason ends with the last output. A missing tool on the host is the usual cause.
- **`no longer trusted`** in a job's warnings: a saved command now fails on the branch itself. Fix the branch or the command; an edited command is trusted again.
- **`<file>.lock is held`**: something kept writing `repos.json` for 10 seconds. A lock older than 30 seconds is taken over by itself. If it is not, remove `<file>.lock` and `<file>.lock.break` once nothing writes `repos.json`.

### The job's work is still on the host

`sync.error` names the host and the folder when the work could not be collected, or when you cancelled a second time. The hub tries again once an hour, so once the cause is fixed you can wait, or do one of these:

- **Go on with the job:** `steer` it. The new job uses the same checkout, and its result includes the earlier work.
- **Only fetch the work:** run `/supervisor checkouts rm <job id>`. It collects the work once more and removes the checkout only if all of it is in your repo. The branch is then in `status`. The job cannot be continued after that.

To fetch the work by hand, commit what is left in the folder on the host (`git status`, `git add -A`, `git commit`). Then run this in your repo, for a Linux or macOS host:

```sh
git fetch <sshHost>:<folder> HEAD:refs/heads/recovered
```

### Messages, warnings and checkouts

- **`its work is being collected`** or **`being landed`** as the answer to `steer`: send the message again when the job is final.
- **`kept: true`** as the answer to `steer`: the job cannot take input yet. The message is delivered when it can; do not send it again.
- **`busy`** from the host: another operation holds the checkout. The hub retries it; try again later if a command of yours got this answer.
- **`the checkout of job <id> ... was removed`**: the job cannot be continued. The error names the branch that holds its work. Start a new run.
- **`caller session is not a parent of this job`**: the `remote` tool only removes checkouts of its own session's jobs. Use `/supervisor checkouts rm <job id>`.
- **`the job ended before a checkout was made on the host`**: there is nothing to continue. Start a new run.
- **`ovnfs was not used, the job runs in a git checkout`**: the job works, but without the host's build folders. The warning has the reason; compare the host with [what `ovnfs` checkouts need](../../../../README.md#faster-checkouts-with-ovnfs).
- **`has ignored files of the host's own copy`**: the agent can read the named files. Move secrets out of that folder, or remove `host_copies`.
- **`The agent left an unfinished ...`**: the files were committed as they were. Look for conflict markers before you use the branch.
- **`Commits or stashes of the agent that the result does not reach`**: look at each with `git show refs/omp-supervisor/<job id>/extra/<n>`, and take what you need with `git cherry-pick`. For a stash, use `git stash apply <commit id>`.
- **`This host cannot create symlinks`**: turn on Developer Mode on the Windows host.
- **A checkout is listed as `stays: ...`**: the reason follows. If it holds work that cannot be brought back, copy what you need from the host. Then delete `~/.omp/supervisor-host/checkouts/<id>` and `~/.omp/supervisor-host/jobs/<id>.json` there, where `<id>` is the folder the row names, else the job id. For an `ovnfs` checkout, run `ovnfs rm <name>` in place of the first.
- **`this Supervisor hub cannot list or remove checkouts yet`**: update the hub to a release newer than 0.13.0.
- **The job has no `team` tool, with the warning `this host's omp has no RPC host tools`**: update `omp` on the host.
- **The job has no `team` tool and no warning**: a `tools` cap in `policy.json` or `machines.json` applies to it and does not name `team`.
- **The agent's `team` call is denied**: the host's `tools.approvalMode` asks before tools run. The hub answers every prompt with no, so set it to `yolo` there or launch with `yolo: true`.
- **`not sent: a job may send ...`**: the sender reached its limit; the message says when it is free again. `SUPERVISOR_TEAM_LIMIT` sets it.
- **`already has 20 messages waiting`**: the receiver has not read them, usually because it is reconnecting or paused.
- **A message for you is not in your session**: your session was not registered, or its queue was full. Read `sync.messages` in the job's `result`.
- **No warning about two jobs editing one file**: both must be synced jobs of one caller and repo that are working, and the host's launcher must be current (`/supervisor target add` updates it).

## Delivery is not proof of completed work

OMP's `sendUserMessage` with explicit `"steer"` or `"followUp"` is queue-only
even when idle, so the client omits those modes when idle. `"aside"` instead
starts a turn when idle and injects at an agent-step boundary when busy, without
interrupting the current tool batch. Ordinary peer IRC uses aside; parent/control
input can steer, and an explicit busy follow-up waits until the agent would
otherwise finish/yield, not merely its next tool iteration.

Peer-origin messages remain custom agent-attributed context, never human
instructions. Authoritative `source.kind`/`source.from` supply provenance;
optional sender name/title/route are display-only. A delivery without agent
source remains a genuine human prompt.

Legacy `injected into session as followUp` acknowledgments prove injection only.
For human/API prompts this client waits for a terminal assistant response, one
prompt at a time, so each reply belongs to its own prompt. Deadline/abort produces
an error rather than a stale successful response. Peer (agent-source) messages are
acked with an empty result as soon as they are injected; `prompt{wait_for:"ack"}`
to a peer proves delivery only, and the peer replies with its own message. Failed
acks retry with backoff because the server never redelivers a claimed delivery;
cached outcomes prevent duplicate injection. Verify actual file changes, upload
IDs, sizes and checksums separately: assistant text is not an artifact validator.

Shutdown cleanup is installed before the first registration request. A response
that arrives after shutdown is unregistered and cannot start orphan timers.

## Distinguish external blockers

A ChatGPT/tool safety denial is not a Supervisor authentication error. Changing
executors or using a subagent must not bypass that denial. An app's action
permission setting also does not disable platform safety checks. Scheduled
connector work separately requires persistent app access when requested.

Drive `rateLimitExceeded` is an API quota issue; respect Retry-After, throttle
requests and use bounded retries. A `file://` URL is local to the Google tool's
host. A Windows E: path is not accessible from a Linux-hosted connector. Use an
approved private transfer/staging path or an authorized uploader on Windows;
never publish private files at unauthenticated URLs as a workaround.

## Verification

Run all client tests with `bun test client` and server tests with `go test ./...`.
The regression suite covers idle/busy routing, provenance, initial registration
retry, missing credentials, session-start configuration refresh, late response
cleanup, reply deadlines and aborted turns.

### Peer replies and MCP 2026-07-28

Agent-source messages remain delivery-only by default: their acknowledgment does not
claim an assistant reply. To ask a registered agent to answer, set `source` to an
agent object, `mode: "follow_up"`, and `wait_for: "reply"`. Alternatively set
`expect_reply: true, wait_for: "none"` and poll
`agent{agent_id, request_id}`. A capable bridge advertises `peer_reply_v1`.
The bridge only acknowledges the assistant response after observing the exact
incoming delivery ID at the end of its turn; if another input shared the turn
it reports an error instead of attributing unrelated text. Existing notices and
human prompt behavior are unchanged. RPC child jobs continue to expose their
job result; tracked peer replies are currently only for registered bridges.
RPC children whose ready frame advertises `supportsAgentPromptSourceAndAside`
receive the sender as `source` and accept `aside`. Stock OMP does not advertise
it: there the sender is put in front of the text as `<from>: <text>`, and the
hub refuses `aside`; use `steer` or `follow_up`.

The HTTP endpoint accepts the existing Streamable HTTP handshake as well as
2026-07-28 stateless discovery/list/call. Modern requests carry the matching
`MCP-Protocol-Version`, `Mcp-Method`, and (for named calls) `Mcp-Name`
headers and the per-request version and client capabilities in `params._meta`.
Both paths share the bearer and caller tool-policy checks. Modern discovery and
tool listing are private and immediately stale. No dynamic change notifications
are advertised. If a browser must access the modern endpoint from a remote
origin, explicitly allow its exact origin using the comma-separated
`SUPERVISOR_MCP_ALLOWED_ORIGINS` setting. Native clients need no Origin.
