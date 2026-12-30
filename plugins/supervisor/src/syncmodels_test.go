package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	accessModel = "anthropic/claude-haiku-5-5"
	accessTask  = "openai/gpt-test"
)

// accessFakeOmpHead makes a fake omp of a host answer `models --json` from its home, and load the
// extension a gateway launch passes with -e the way omp does, recording what the launch gave it.
const accessFakeOmpHead = `#!/usr/bin/env node
(() => {
  const fs = require("fs"), path = require("path"), args = process.argv.slice(2);
  if (args[0] === "models") {
    let listed = [];
    try { listed = JSON.parse(fs.readFileSync(path.join(process.env.HOME, "host-models"), "utf8")); } catch {}
    process.stdout.write(JSON.stringify({ models: listed.map(selector => ({ selector })) }));
    process.exit(0);
  }
  if (!args.includes("--mode=rpc")) return;
  const flag = args.find(arg => arg.startsWith("--config="));
  const launch = { args, token: process.env.OMP_SUPERVISOR_GATEWAY_TOKEN || "", providers: {},
    config: flag ? JSON.parse(fs.readFileSync(flag.slice(9), "utf8")) : null };
  const record = () => fs.appendFileSync(RECORD, JSON.stringify(launch) + "\n");
  const at = args.indexOf("-e");
  if (at < 0) return record();
  import(args[at + 1]).then(async ({ default: extension }) => {
    const handlers = {};
    extension({ registerProvider: (name, config) => launch.providers[name] = { baseUrl: config.baseUrl, apiKey: config.apiKey, transport: config.transport },
      on: (event, handler) => handlers[event] = handler, setModel: async () => true });
    record();
    await handlers.session_start({}, { model: undefined, modelRegistry: { getAll: () => [], find: () => undefined } });
  });
})();
`

// accessSSH records its arguments, allocates a port for a remote forward or refuses it as ssh does,
// and hands the connection to the fake ssh it stands in front of.
const accessSSH = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const dir = DIR, args = process.argv.slice(2);
fs.appendFileSync(path.join(dir, "args.jsonl"), JSON.stringify(args) + "\n");
const at = args.indexOf("-R");
if (at >= 0 && fs.existsSync(path.join(dir, "mute-forward"))) {
  fs.writeFileSync(path.join(dir, "hung-forward"), String(process.pid));
  // A helper that keeps stderr open makes the start go on for a while after this ssh is killed.
  if (fs.readFileSync(path.join(dir, "mute-forward"), "utf8") === "linger")
    require("child_process").spawn(process.execPath, ["-e", "setTimeout(() => {}, 4000)"], { detached: true, stdio: ["ignore", "ignore", "inherit"] }).unref();
  return setInterval(() => {}, 1000);
}
if (at >= 0) {
  if (fs.existsSync(path.join(dir, "refuse-forward"))) {
    process.stderr.write("Error: remote port forwarding failed for listen port 0\r\n");
    process.exit(255);
  }
  const port = 40000 + fs.readFileSync(path.join(dir, "args.jsonl"), "utf8").split("\n").length;
  process.stderr.write("Allocated port " + port + " for remote forward to " + args[at + 1].slice(2) + "\r\n");
}
const child = cp.spawn(path.join(dir, "ssh.behind"), args, { stdio: "inherit" });
child.on("exit", code => process.exit(code ?? 1));
`

type accessLaunch struct {
	Args      []string                     `json:"args"`
	Token     string                       `json:"token"`
	Providers map[string]map[string]string `json:"providers"`
	Config    struct {
		ModelRoles map[string]string `json:"modelRoles"`
		Retry      struct {
			FallbackChains map[string][]string `json:"fallbackChains"`
		} `json:"retry"`
		Media *struct {
			Enabled bool `json:"enabled"`
		} `json:"media"`
	} `json:"config"`
}

type accessEnv struct {
	*syncEnv
	gateway *gatewayFixture
}

// newAccessEnv gives env's hub the given roles, a login for accessModel and accessTask, a fake
// gateway and a host whose omp has a login for the listed models.
func newAccessEnv(t *testing.T, env *syncEnv, fake string, roles map[string]string, hostModels ...string) accessEnv {
	t.Helper()
	fixture := newGatewayFixture(t)

	oldLoad, oldGateway := loadMachineModels, globalModelGateway
	machineModelsMu.Lock()
	machineModelsCache = map[string]machineModelsEntry{}
	machineModelsMu.Unlock()
	loadMachineModels = func(context.Context, *remoteMachine, bool) (machineModels, error) {
		return machineModels{Roles: roles, FallbackChains: map[string][]string{}, Catalog: []ompModel{
			{Provider: "anthropic", ID: "claude-haiku-5-5", Selector: accessModel},
			{Provider: "openai", ID: "gpt-test", Selector: accessTask},
		}}, nil
	}
	globalModelGateway = fixture.gateway(t)
	t.Cleanup(func() {
		env.drain()
		env.awaitTasks()
		loadMachineModels, globalModelGateway = oldLoad, oldGateway
		machineModelsMu.Lock()
		machineModelsCache = map[string]machineModelsEntry{}
		machineModelsMu.Unlock()
	})

	e := accessEnv{env, fixture}
	record, _ := json.Marshal(filepath.Join(e.host.Dir, "launches.jsonl"))
	head := strings.Replace(accessFakeOmpHead, "RECORD", string(record), 1)
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, head+strings.TrimPrefix(fake, "#!/usr/bin/env node\n"))
	host := filepath.Join(e.host.Dir, "ssh.real")
	script, err := os.ReadFile(host)
	if err != nil {
		t.Fatal(err)
	}
	script = regexp.MustCompile(`'OMP_BIN=[^']*'`).ReplaceAllLiteral(script, []byte(shellQuote("OMP_BIN="+omp)))
	if err := os.WriteFile(host, script, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(e.host.Dir, "ssh"), filepath.Join(e.host.Dir, "ssh.behind")); err != nil {
		t.Fatal(err)
	}
	dir, _ := json.Marshal(e.host.Dir)
	writeFake(t, filepath.Join(e.host.Dir, "ssh"), strings.Replace(accessSSH, "DIR", string(dir), 1))
	listed, _ := json.Marshal(append([]string{}, hostModels...))
	if err := os.WriteFile(filepath.Join(e.host.Home, "host-models"), listed, 0600); err != nil {
		t.Fatal(err)
	}
	return e
}

func jsonLines[T any](t *testing.T, path string) []T {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var out []T
	for _, line := range strings.Split(string(data), "\n") {
		var entry T
		if line != "" && json.Unmarshal([]byte(line), &entry) == nil {
			out = append(out, entry)
		}
	}
	return out
}

func (e accessEnv) launches() []accessLaunch {
	return jsonLines[accessLaunch](e.t, filepath.Join(e.host.Dir, "launches.jsonl"))
}

// forwards returns the -R argument of each ssh that asked for one.
func (e accessEnv) forwards() []string {
	var out []string
	for _, args := range jsonLines[[]string](e.t, filepath.Join(e.host.Dir, "args.jsonl")) {
		if at := slices.Index(args, "-R"); at >= 0 {
			if !slices.Contains(args[:at], "ExitOnForwardFailure=yes") {
				e.t.Errorf("a forward without ExitOnForwardFailure: %v", args)
			}
			out = append(out, args[at+1])
		}
	}
	return out
}

func (e accessEnv) runModel(prompt, model string) (bool, map[string]any) {
	e.t.Helper()
	args := e.args(prompt)
	if model != "" {
		args["model"] = model
	}
	res, receipt := callTool(e.t, handleRun, args)
	return res.IsError, receipt
}

func (e accessEnv) start(prompt, model string) *Job {
	e.t.Helper()
	refused, receipt := e.runModel(prompt, model)
	if refused {
		e.t.Fatalf("run: %v", receipt)
	}
	return e.job(receipt)
}

func readMaybeGzipped(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if !strings.HasSuffix(path, ".gz") {
		return io.ReadAll(file)
	}
	unpacked, err := gzip.NewReader(file)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(unpacked)
}

// noFileHolds fails for every file below roots that holds secret.
func noFileHolds(t *testing.T, secret string, roots ...string) {
	t.Helper()
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			data, err := readMaybeGzipped(path)
			if err == nil && strings.Contains(string(data), secret) {
				t.Errorf("%s holds the gateway token", path)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestSyncedJobRunsOnTheHostsOwnLogin(t *testing.T) {
	roles := map[string]string{"smol": accessModel + ":low", "task": accessTask, "web": "web/parallel"}
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, roles, accessModel)

	refused, receipt := e.runModel("hello", "@smol")
	if refused || receipt["model"] != accessModel {
		t.Fatalf("the receipt does not name the model this machine resolved @smol to: %v", receipt)
	}
	result := e.final(e.job(receipt))
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	warnings, _ := json.Marshal(syncOf(t, result)["warnings"])
	if !strings.Contains(string(warnings), accessTask) || strings.Contains(string(warnings), "web/parallel") {
		t.Errorf("the host's missing subagent model is not named alone: %s", warnings)
	}
	launches := e.launches()
	if len(launches) != 1 || !slices.Contains(launches[0].Args, "--model="+accessModel) || !slices.Contains(launches[0].Args, "--thinking=low") {
		t.Fatalf("launches: %+v", launches)
	}
	if got := e.forwards(); len(got) != 0 || launches[0].Token != "" {
		t.Errorf("a host with its own login was given the gateway: %v", got)
	}
	if _, err := os.Stat(filepath.Join(e.gateway.fake, "calls.log")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the gateway was contacted: %v", err)
	}
}

func TestSyncedJobReachesItsModelThroughTheGateway(t *testing.T) {
	roles := map[string]string{"default": accessModel, "task": accessTask, "slow": "nologin/model"}
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, roles)

	job := e.start("hello", "")
	result := e.final(job)
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	e.awaitTasks()
	launches := e.launches()
	if len(launches) != 1 || launches[0].Token == "" {
		t.Fatalf("launches: %+v", launches)
	}
	forwards := e.forwards()
	if len(forwards) != 1 || !strings.HasPrefix(forwards[0], "0:127.0.0.1:") {
		t.Fatalf("forwards: %v", forwards)
	}
	for _, provider := range []string{"anthropic", "openai"} {
		got := launches[0].Providers[provider]
		if got["transport"] != "pi-native" || !strings.HasPrefix(got["baseUrl"], "http://127.0.0.1:400") || got["apiKey"] != "OMP_SUPERVISOR_GATEWAY_TOKEN" {
			t.Errorf("%s is routed as %v", provider, got)
		}
	}
	want := map[string]string{"default": accessModel, "task": accessTask}
	if got := launches[0].Config.ModelRoles; len(got) != len(want) || got["default"] != accessModel || got["task"] != accessTask {
		t.Errorf("roles on the host: %v", got)
	}
	if media := launches[0].Config.Media; media == nil || media.Enabled {
		t.Errorf("paid media stays on beside a token that covers no media model: %+v", media)
	}
	warnings, _ := json.Marshal(syncOf(t, result)["warnings"])
	if !strings.Contains(string(warnings), "nologin/model") {
		t.Errorf("no warning for the model neither side has: %s", warnings)
	}
	encoded, _ := json.Marshal(result)
	if strings.Contains(string(encoded), launches[0].Token) {
		t.Error("the result holds the gateway token")
	}
	noFileHolds(t, launches[0].Token, syncDataDir(), e.host.Home, e.gateway.data, filepath.Join(e.host.Dir, "args.jsonl"))
	stderr, err := os.ReadFile(job.LogPath + ".stderr")
	if err != nil || !strings.Contains(string(stderr), "Allocated port ") {
		t.Errorf("the port line is lost from the stderr log: %q %v", stderr, err)
	}
	if entries := e.gateway.entries(t); len(entries) != 0 {
		t.Errorf("the job's access outlived it: %v", entries)
	}
}

func TestTwoGatewayJobsEachGetTheirOwnPortAndToken(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	first := e.start("[hold]", accessModel)
	e.held(first, 1)
	second := e.start("[hold]", accessModel)
	e.held(second, 2)

	launches := e.launches()
	if len(launches) != 2 || launches[0].Token == launches[1].Token || launches[0].Providers["anthropic"]["baseUrl"] == launches[1].Providers["anthropic"]["baseUrl"] {
		t.Fatalf("launches share a port or a token: %+v", launches)
	}
	entries := e.gateway.entries(t)
	if len(entries) != 2 || !slices.Equal(entries[first.ID].Models, []string{accessModel}) {
		t.Fatalf("entries: %v", entries)
	}
	globalStore.cancelSyncJob(first)
	e.final(first)
	e.until("the canceled job's access to end", func() bool { _, held := e.gateway.entries(t)[first.ID]; return !held })
	if _, held := e.gateway.entries(t)[second.ID]; !held {
		t.Error("canceling one job took the other's access")
	}
}

func TestSyncIsRefusedWhenNeitherSideHasALogin(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	writeRepoFile(t, e.repo, "dirty.txt", "not committed\n")

	refused, receipt := e.runModel("hello", "nologin/model")
	message, _ := receipt["__error_text"].(string)
	if !refused {
		t.Fatalf("not refused: %v", receipt)
	}
	if !strings.Contains(message, "on "+e.host.Alias+" with `omp login nologin`") || !strings.Contains(message, "on this machine with `omp login nologin`") {
		t.Errorf("the message does not name both logins: %s", message)
	}
	if refs := e.refs("refs/omp-supervisor/"); refs != "" {
		t.Errorf("a snapshot was taken: %s", refs)
	}
	if e.ops("sync_receive") != 0 || len(e.forwards()) != 0 {
		t.Errorf("something was sent: receive %d, forwards %v", e.ops("sync_receive"), e.forwards())
	}
}

func TestRefusedForwardNamesTheSshdSetting(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	if err := os.WriteFile(filepath.Join(e.host.Dir, "refuse-forward"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	job := e.start("hello", accessModel)
	result := e.final(job)
	report, _ := result["report"].(string)
	if result["status"] != "error" || !strings.Contains(report, "AllowTcpForwarding") {
		t.Fatalf("result: %v", result)
	}
	e.awaitTasks()
	if entries := e.gateway.entries(t); len(entries) != 0 {
		t.Errorf("the failed start left access: %v", entries)
	}
}

func TestResumedGatewayJobGetsNewAccess(t *testing.T) {
	base := newReconnectEnv(t)
	e := newAccessEnv(t, base.syncEnv, reconnectFakeOmp, nil)
	job := e.start("[hold]", accessModel)
	base.ready(job, 1)
	base.lose("")
	result := e.final(job)
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	launches := e.launches()
	if len(launches) != 2 || launches[1].Token == "" || launches[0].Token == launches[1].Token {
		t.Fatalf("the resumed omp has no access of its own: %+v", launches)
	}
	if got := e.forwards(); len(got) != 2 {
		t.Errorf("forwards: %v", got)
	}
	e.awaitTasks()
	if entries := e.gateway.entries(t); len(entries) != 0 {
		t.Errorf("the job's access outlived it: %v", entries)
	}
}

func TestHubStartDropsTheAccessOfJobsThatAreOver(t *testing.T) {
	e := newSyncEnv(t)
	fixture := newGatewayFixture(t)
	earlier := fixture.gateway(t)
	acquireGateway(t, earlier, "job_live")
	acquireGateway(t, earlier, "job_done")
	acquireGateway(t, earlier, "job_unknown")
	earlier.Close()

	old := globalModelGateway
	globalModelGateway = fixture.gateway(t)
	t.Cleanup(func() { globalModelGateway = old })
	globalStore.add(&Job{ID: "job_live", Status: "running"})
	globalStore.add(&Job{ID: "job_done", Status: "done"})
	pruneModelGateway(globalStore)
	e.awaitTasks()

	if entries := fixture.entries(t); len(entries) != 1 || entries["job_live"].TokenSHA256 == "" {
		t.Fatalf("after the start: %v", entries)
	}
}

func TestForwardStderrFindsThePortAndKeepsTheLog(t *testing.T) {
	run := func(script string, limit time.Duration) (int, string, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "stderr")
		log, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()
		cmd := exec.Command("sh", "-c", script)
		configureChildProcess(cmd)
		port, wait, err := startForward(context.Background(), cmd, log, "the-host", limit)
		if wait == nil {
			t.Fatal(err)
		}
		killProcessGroup(cmd.Process.Pid)
		_ = wait()
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatal(readErr)
		}
		return port, string(data), err
	}

	port, logged, err := run(`printf 'banner\nAllocated po' >&2; sleep 0.1; printf 'rt 4321 for remote forward to 127.0.0.1:1\r\nafter\n' >&2; sleep 5`, 20*time.Second)
	if err != nil || port != 4321 {
		t.Errorf("port %d, %v", port, err)
	}
	if !strings.HasPrefix(logged, "banner\nAllocated port 4321 for remote forward to 127.0.0.1:1\r\nafter\n") {
		t.Errorf("log: %q", logged)
	}
	var unreachable *hostUnreachable
	if _, _, err := run(`echo 'connect to host: refused' >&2; exit 255`, 20*time.Second); !errors.As(err, &unreachable) || !strings.Contains(err.Error(), "refused") {
		t.Errorf("ssh that ended without a port: %v", err)
	}
	began := time.Now()
	if _, _, err := run(`sleep 30`, 200*time.Millisecond); !errors.As(err, &unreachable) || time.Since(began) > 10*time.Second {
		t.Errorf("ssh that names no port: %v after %s", err, time.Since(began))
	}
}

func TestSyncedModelMustPassTheRulesOfTheCaller(t *testing.T) {
	roles := map[string]string{"default": accessTask, "smol": accessModel, "task": accessTask}
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, roles)
	target, err := resolveRemoteMachine(e.host.Alias)
	if err != nil {
		t.Fatal(err)
	}
	rules := []modelRule{{Patterns: []string{"anthropic/*"}, Source: "the test rule"}}
	choose := func(raw string) (*modelAccess, error) {
		access, lease, _, err := chooseModelAccess(context.Background(), target, e.host.Alias, "job_rules",
			modelWanted{Raw: raw, Plan: fallbackPlan{Policy: accessTask}, Rules: rules})
		if lease != nil {
			hubGateway().Revoke("job_rules")
		}
		return access, err
	}

	if _, err := choose(""); err == nil || !strings.Contains(err.Error(), accessTask) || !strings.Contains(err.Error(), "the test rule") {
		t.Errorf("a default role outside the rules was not refused: %v", err)
	}
	access, err := choose("@smol")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(access.Gateway, []string{accessModel}) || len(access.Roles) != 1 || access.Roles["smol"] != accessModel {
		t.Errorf("a model outside the rules reaches the job's token or roles: %v %v", access.Gateway, access.Roles)
	}
}

func TestCancelWhileWaitingForThePortEndsTheStart(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	mute := filepath.Join(e.host.Dir, "mute-forward")
	if err := os.WriteFile(mute, nil, 0600); err != nil {
		t.Fatal(err)
	}
	job := e.start("hello", accessModel)
	e.until("ssh to be asked for the forward", func() bool { return e.mutedPid() > 0 })
	globalStore.cancelSyncJob(job)
	// The port limit is 40 s, so an end after it says nothing about the cancel.
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if status, _ := syncState(job); status != "running" {
			break
		}
		if time.Now().After(deadline) {
			killProcessGroup(e.mutedPid())
			t.Fatal("the job went on waiting for the port after the cancel")
		}
	}
	result := e.final(job)
	e.awaitTasks()
	if result["status"] != "canceled" {
		t.Fatalf("result: %v", result)
	}
	if isProcessAlive(e.mutedPid()) || len(e.launches()) != 0 {
		t.Errorf("ssh or omp outlived the cancel: %v", e.launches())
	}
	if entries := e.gateway.entries(t); len(entries) != 0 {
		t.Errorf("the canceled start left access: %v", entries)
	}
}

// mutedPid is the pid of the ssh that never named a port, or 0.
func (e accessEnv) mutedPid() int {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "hung-forward"))
	pid, _ := strconv.Atoi(string(data))
	return pid
}

// quotaPaused waits until the job waits for its quota and its worker is gone.
func (e accessEnv) quotaPaused(job *Job) {
	e.t.Helper()
	e.until("the quota pause", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.quotaPausedLocked() && job.monitorDone == nil
	})
}

func (e accessEnv) ownAccess(n int) {
	e.t.Helper()
	launches := e.launches()
	if len(launches) != n || len(e.forwards()) != n {
		e.t.Fatalf("launches %+v, forwards %v", launches, e.forwards())
	}
	last := launches[n-1]
	if last.Token == "" || last.Token == launches[n-2].Token {
		e.t.Fatalf("the new omp has no access of its own: %+v", launches)
	}
	e.awaitTasks()
	if entries := e.gateway.entries(e.t); len(entries) != 0 {
		e.t.Errorf("access outlived its job: %v", entries)
	}
}

func TestQuotaResumeGetsNewAccess(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	job := e.start("[quota]", accessModel)
	e.quotaPaused(job)
	globalStore.resumeAfterQuota(job)
	if result := e.final(job); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	e.ownAccess(2)
}

func TestCancelDuringAQuotaResumeEndsItsStart(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	job := e.start("[quota]", accessModel)
	e.quotaPaused(job)
	if err := os.WriteFile(filepath.Join(e.host.Dir, "mute-forward"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	resumed := make(chan struct{})
	go func() {
		defer close(resumed)
		globalStore.resumeAfterQuota(job)
	}()
	e.until("ssh to be asked for the forward", func() bool { return e.mutedPid() > 0 })
	globalStore.cancelSyncJob(job)
	select {
	case <-resumed:
	case <-time.After(15 * time.Second):
		killProcessGroup(e.mutedPid())
		<-resumed
		t.Fatal("the resume went on waiting for the port after the cancel")
	}
	if result := e.final(job); result["status"] != "canceled" {
		t.Fatalf("result: %v", result)
	}
}

func TestACancelDuringAQuotaResumeCollectsOnlyAfterItsStartEnded(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	job := e.start("[quota]", accessModel)
	e.quotaPaused(job)
	if err := os.WriteFile(filepath.Join(e.host.Dir, "mute-forward"), []byte("linger"), 0600); err != nil {
		t.Fatal(err)
	}
	resumed := make(chan struct{})
	go func() {
		defer close(resumed)
		globalStore.resumeAfterQuota(job)
	}()
	e.until("ssh to be asked for the forward", func() bool { return e.mutedPid() > 0 })
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	time.Sleep(time.Second)
	select {
	case <-resumed:
		t.Fatal("the start ended too soon to be overtaken")
	default:
	}
	if n := e.ops("sync_collect"); n != 0 {
		t.Fatalf("collected %d times while the start still ran", n)
	}
	<-resumed
	if result := e.final(job); result["status"] != "canceled" || e.ops("sync_collect") == 0 {
		t.Fatalf("result: %v", result)
	}
}

func TestContinuationGetsNewAccess(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	first := e.start("hello", accessModel)
	e.final(first)
	res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "again"})
	if res.IsError || out["continued"] != true {
		t.Fatalf("steer: %v", out)
	}
	if result := e.final(e.job(out)); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	e.ownAccess(2)
}

func TestTheTokenAnAgentPrintsReachesNothingOfTheHub(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	job := e.start("[env]", accessModel)
	result := e.final(job)
	e.awaitTasks()
	launches := e.launches()
	if len(launches) != 1 || launches[0].Token == "" {
		t.Fatalf("launches: %+v", launches)
	}
	token := launches[0].Token
	_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	// The default result cuts the report before the variable.
	_, result = callTool(t, handleResult, map[string]any{"job_id": job.ID, "max_chars": 200000})
	_, events := callTool(t, handleEvents, map[string]any{"job_id": job.ID})
	for name, answer := range map[string]map[string]any{"status": status, "result": result, "events": events} {
		data, _ := json.Marshal(answer)
		if strings.Contains(string(data), token) {
			t.Errorf("%s holds the token", name)
		}
		if name != "status" && !strings.Contains(string(data), "OMP_SUPERVISOR_GATEWAY_TOKEN is [redacted]") {
			t.Errorf("%s does not show the printed environment at all: %s", name, data)
		}
	}
	noFileHolds(t, token, syncDataDir(), e.host.Home)
	stderr, err := os.ReadFile(job.LogPath + ".stderr")
	if err != nil || !strings.Contains(string(stderr), "OMP_SUPERVISOR_GATEWAY_TOKEN is [redacted]") {
		t.Errorf("stderr log: %v", err)
	}
}

// finishedPlain runs a job without sync to its end.
func (e accessEnv) finishedPlain() *Job {
	e.t.Helper()
	res, receipt := callTool(e.t, handleRun, map[string]any{"machine": e.host.Alias, "prompt": "plain"})
	if res.IsError {
		e.t.Fatalf("plain run: %v", receipt)
	}
	job := e.job(receipt)
	e.final(job)
	return job
}

func (e accessEnv) muteForward() {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Dir, "mute-forward"), nil, 0600); err != nil {
		e.t.Fatal(err)
	}
}

type steered struct {
	refused bool
	out     map[string]any
}

// steer sends a message to a job from a goroutine of its own.
func (e accessEnv) steer(jobID string) <-chan steered {
	answer := make(chan steered, 1)
	go func() {
		res, out := callTool(e.t, handleSteer, map[string]any{"job_id": jobID, "text": "again"})
		answer <- steered{res.IsError, out}
	}()
	return answer
}

// soon receives from answer, well before the 40 s a gateway start may wait for its port.
func (e accessEnv) soon(answer <-chan steered, what string) steered {
	e.t.Helper()
	select {
	case got := <-answer:
		return got
	case <-time.After(15 * time.Second):
		if pid := e.mutedPid(); pid > 0 {
			killProcessGroup(pid)
		}
		<-answer
		e.t.Fatal(what)
		return steered{}
	}
}

func TestAGatewayContinuationStartsWithoutHoldingUpOthers(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	first := e.start("hello", accessModel)
	e.final(first)
	plain := e.finishedPlain()
	e.muteForward()

	gateway := e.steer(first.ID)
	e.until("ssh to be asked for the forward", func() bool { return e.mutedPid() > 0 })
	other := e.soon(e.steer(plain.ID), "the continuation of a job without sync waited for the gateway job's")
	if other.refused || other.out["continued"] != true {
		t.Fatalf("plain continuation: %v", other.out)
	}
	e.final(e.job(other.out))
	receipt := e.soon(gateway, "the continuation did not answer before its omp started")
	if receipt.refused || receipt.out["continued"] != true || syncOf(t, receipt.out)["phase"] != syncPreparing {
		t.Fatalf("receipt: %v", receipt.out)
	}

	next := e.job(receipt.out)
	globalStore.cancelSyncJob(next)
	if status, _ := syncState(next); status != "canceled" {
		t.Errorf("a continuation that ran nothing is %s after the cancel", status)
	}
	e.awaitTasks()
	if e.ops("sync_remove") != 0 || len(e.launches()) != 3 {
		t.Errorf("removals %d, launches %d: canceling must leave the checkout and start nothing", e.ops("sync_remove"), len(e.launches()))
	}
	if entries := e.gateway.entries(t); len(entries) != 0 {
		t.Errorf("the canceled continuation left access: %v", entries)
	}
}

func TestTwoContinuationsAtOnceGiveOneJob(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	first := e.start("hello", accessModel)
	e.final(first)
	e.muteForward()
	count := func() int {
		globalStore.mu.RLock()
		defer globalStore.mu.RUnlock()
		return len(globalStore.jobs)
	}
	before := count()

	a, b := e.steer(first.ID), e.steer(first.ID)
	one := e.soon(a, "a continuation did not answer")
	two := e.soon(b, "a continuation did not answer")
	if one.out["kept"] == true {
		one, two = two, one
	}
	if one.refused || two.refused || count() != before+1 {
		t.Fatalf("%d new jobs: %v and %v", count()-before, one.out, two.out)
	}
	// The second message is kept for the job the first one made.
	if two.out["job_id"] != one.out["job_id"] || two.out["kept"] != true {
		t.Errorf("the second continuation was told: %v", two.out)
	}
	globalStore.cancelSyncJob(e.job(one.out))
}

func TestAQuotaResumeStartsWithoutHoldingUpOthers(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil)
	job := e.start("[quota]", accessModel)
	e.quotaPaused(job)
	plain := e.finishedPlain()
	e.muteForward()
	resume := func() <-chan steered {
		done := make(chan steered, 1)
		go func() {
			globalStore.resumeAfterQuota(job)
			done <- steered{}
		}()
		return done
	}
	first := resume()
	e.until("ssh to be asked for the forward", func() bool { return e.mutedPid() > 0 })

	other := e.soon(e.steer(plain.ID), "the continuation of a job without sync waited for the quota resume")
	if other.refused {
		t.Fatalf("plain continuation: %v", other.out)
	}
	e.final(e.job(other.out))
	e.soon(resume(), "a second resume of the job waited instead of leaving it to the first")
	if got := len(e.forwards()); got != 2 {
		t.Errorf("the job was started twice over: forwards %v", e.forwards())
	}
	globalStore.cancelSyncJob(job)
	e.soon(first, "the resume went on after the cancel")
}

// catalogs gives the hub and the host of e their own omp models answers.
func (e accessEnv) catalogs(hub machineModels, host ...string) {
	machineModelsMu.Lock()
	machineModelsCache = map[string]machineModelsEntry{}
	machineModelsMu.Unlock()
	loadMachineModels = func(_ context.Context, target *remoteMachine, _ bool) (machineModels, error) {
		if target == nil {
			return hub, nil
		}
		var listed machineModels
		for _, selector := range host {
			listed.Catalog = append(listed.Catalog, ompModel{Selector: selector})
		}
		return listed, nil
	}
}

func TestNoModelAnywhereNeedsAHostThatListsOne(t *testing.T) {
	for name, listed := range map[string][]string{"a host with models": {accessModel}, "a host with none": nil} {
		t.Run(name, func(t *testing.T) {
			e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, nil, listed...)
			e.catalogs(machineModels{}, listed...)

			refused, receipt := e.runModel("hello", "")

			if listed == nil {
				if !refused || !strings.Contains(fmt.Sprint(receipt), "Pass model") {
					t.Fatalf("a job no model can run was accepted: %v", receipt)
				}
				if refs := e.refs("refs/omp-supervisor"); refs != "" {
					t.Errorf("refs left: %s", refs)
				}
				return
			}
			if refused {
				t.Fatalf("refused: %v", receipt)
			}
			warnings, _ := json.Marshal(syncOf(t, e.final(e.job(receipt)))["warnings"])
			if !strings.Contains(string(warnings), "names no model") {
				t.Errorf("warnings: %s", warnings)
			}
		})
	}
}

func TestTheHostsRolesDoNotPickTheModelOfASyncedJob(t *testing.T) {
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, map[string]string{"task": accessModel}, accessModel, accessTask)
	target, err := resolveRemoteMachine(e.host.Alias)
	if err != nil {
		t.Fatal(err)
	}

	access, _, _, err := chooseModelAccess(context.Background(), target, e.host.Alias, "job_roles",
		modelWanted{Raw: "@task", Model: "@task", Destination: &modelPolicy{Roles: []policyRole{{Role: "task", Model: accessTask}}}})

	if err != nil || access == nil || access.Model != accessModel {
		t.Errorf("access = %+v %v, want this machine's @task %s", access, err, accessModel)
	}
}

func TestAHostWithItsOwnLoginGetsThisMachinesFallbackChains(t *testing.T) {
	roles := map[string]string{"default": accessModel}
	e := newAccessEnv(t, newSyncEnv(t), syncFakeOmp, roles, accessModel, accessTask)
	hub := machineModels{Roles: roles, FallbackChains: map[string][]string{"default": {accessTask, "nologin/model"}}, Catalog: []ompModel{
		{Selector: accessModel}, {Selector: accessTask}, {Selector: "nologin/model"},
	}}
	e.catalogs(hub, accessModel, accessTask)

	result := e.final(e.start("hello", ""))

	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	launches := e.launches()
	if len(launches) != 1 || !slices.Equal(launches[0].Config.Retry.FallbackChains["default"], []string{accessTask}) || launches[0].Config.Media != nil {
		t.Errorf("launches: %+v", launches)
	}
}
