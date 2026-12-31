package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// newOffloadEnv is a placing env whose own machine is full once it has one agent, whatever this
// computer's load is.
func newOffloadEnv(t *testing.T) *placeEnv {
	t.Helper()
	e := newPlaceEnv(t)
	placeLimit, placeAskLimit, globalAgents = 20*time.Second, 20*time.Second, nil
	e.private["local"] = map[string]any{"limits": map[string]any{"agents": 1, "min_free_mb": 0, "max_cpu_percent": 100}}
	e.setEntry(nil)
	return e
}

func (e *placeEnv) setEntry(extra map[string]any) {
	entry := map[string]any{"enabled": true, "secret_scan": false}
	for key, value := range extra {
		entry[key] = value
	}
	e.private[e.repo] = entry
	e.save()
}

// place asks for n spawns and returns the machine of each, "" for one that stays.
func (e *placeEnv) place(n, running int, extra map[string]any) ([]string, []string) {
	e.t.Helper()
	spawns := make([]any, n)
	for i := range spawns {
		spawns[i] = map[string]any{}
	}
	args := map[string]any{"cwd": e.repo, "spawns": spawns, "running": float64(running), "caller_root_session_id": "parent", "ask_hosts": true}
	for key, value := range extra {
		args[key] = value
	}
	res, out := callTool(e.t, handlePlace, args)
	if res.IsError {
		e.t.Fatalf("place: %v", out["__error_text"])
	}
	var machines, slots []string
	for _, item := range out["spawns"].([]any) {
		spawn := item.(map[string]any)
		machine, _ := spawn["machine"].(string)
		slot, _ := spawn["slot"].(string)
		machines, slots = append(machines, machine), append(slots, slot)
	}
	return machines, slots
}

func (e *placeEnv) expect(want []string, got []string) {
	e.t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		e.t.Fatalf("placed %q, want %q", got, want)
	}
}

func TestPlaceMovesOnlyWhatThisMachineHasNoRoomFor(t *testing.T) {
	e := newOffloadEnv(t)
	away := e.host.Alias
	machines, _ := e.place(3, 0, nil)
	e.expect([]string{"", away, away}, machines)
	machines, _ = e.place(2, 1, nil)
	e.expect([]string{away, away}, machines)
}

func TestPlaceThatStaysHereAsksNoHost(t *testing.T) {
	e := newOffloadEnv(t)
	for _, c := range []struct {
		name  string
		entry map[string]any
		n     int
	}{
		{"room here", nil, 1},
		{"on request", map[string]any{"offload": "on_request"}, 3},
		{"work must wait on its branch", map[string]any{"land": "branch"}, 3},
		{"the branch is protected", map[string]any{"protected": []string{"other", "Main"}}, 3},
	} {
		e.setEntry(c.entry)
		machines, slots := e.place(c.n, 0, nil)
		if strings.Join(machines, "") != "" || strings.Join(slots, "") != "" || e.ops("hello") != 0 {
			t.Fatalf("%s: %q %q, %d hellos", c.name, machines, slots, e.ops("hello"))
		}
	}
}

func TestPlaceRemoteFirstMovesEverySpawnAHostTakes(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	machines, _ := e.place(2, 0, nil)
	e.expect([]string{e.host.Alias, ""}, machines)
}

func TestPlaceReservesEachSpawnUntilItsLaunch(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	machines, slots := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, machines)
	if again, _ := e.place(1, 0, nil); again[0] != "" {
		t.Fatalf("the reserved place was given again: %q", again)
	}
	args := e.args("[hold]")
	args["sync"] = map[string]any{"land": "apply", "slot": slots[0]}
	job := e.applying(args)
	e.holding(job, 1)
	if again, _ := e.place(1, 0, nil); again[0] != "" {
		t.Fatalf("a running job does not count: %q", again)
	}
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
	e.until("the place to be free", func() bool { machines, _ := e.place(1, 0, nil); return machines[0] != "" })
}

func TestPlaceSlotOfALaunchThatNeverCameIsFreedAgain(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	placeSlotLife = 100 * time.Millisecond
	first, _ := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, first)
	e.until("the reserved place to be given up", func() bool { machines, _ := e.place(1, 0, nil); return machines[0] == e.host.Alias })
}

func TestPlaceSlotOfARefusedLaunchIsFreedAtOnce(t *testing.T) {
	for name, c := range map[string]struct{ key, value string }{
		"by the model check": {"model", "openai/no-such-model"},
		"at the door":        {"max_time", "soon"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newOffloadEnv(t)
			e.setEntry(map[string]any{"offload": "remote_first"})
			e.limit(1)
			_, slots := e.place(1, 0, nil)
			args := e.args("never")
			args["sync"] = map[string]any{"slot": slots[0]}
			args[c.key] = c.value
			if res, out := callTool(t, handleRun, args); !res.IsError {
				t.Fatalf("launched: %v", out)
			}
			machines, _ := e.place(1, 0, nil)
			e.expect([]string{e.host.Alias}, machines)
		})
	}
}

func TestPlaceCountsWhatRegisteredSessionsOfThisMachineReport(t *testing.T) {
	e := newOffloadEnv(t)
	e.private["local"] = map[string]any{"limits": map[string]any{"agents": 3, "min_free_mb": 0, "max_cpu_percent": 100}}
	e.save()
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	reg, err := newAgentRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	globalAgents = reg
	register := func(name, session, hostname string, subagents int) {
		ag, _, err := reg.register(registration{Name: name, Machine: name, Harness: "omp-tty", SessionID: session, Host: &hostIdentity{Hostname: hostname}, TTLSeconds: 60}, "127.0.0.1")
		if err != nil {
			t.Fatal(err)
		}
		reg.mu.Lock()
		live := reg.agents[ag.ID]
		reg.mu.Unlock()
		reg.touch(live, &heartbeat{Subagents: &subagents})
	}
	register("other", "other", host, 2)
	register("elsewhere", "elsewhere", "not-"+host, 9)
	register("asking", "parent", host, 9)
	machines, _ := e.place(2, 0, nil)
	e.expect([]string{"", e.host.Alias}, machines)
}

func TestPlaceMovesWhenThisMachineIsLowOnMemory(t *testing.T) {
	e := newOffloadEnv(t)
	// No computer has this much memory to spare.
	e.private["local"] = map[string]any{"limits": map[string]any{"agents": 30, "min_free_mb": 1 << 30}}
	e.save()
	machines, _ := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, machines)
}

func TestPlaceAnswersInTimeWhenHostsDoNot(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	placeAskLimit = 500 * time.Millisecond
	e.cut("hello", "hang")
	started := time.Now()
	machines, _ := e.place(1, 0, nil)
	if took := time.Since(started); took > 3*time.Second || machines[0] != "" {
		t.Fatalf("placed %q after %s", machines, took)
	}
	e.uncut("hello")
	if pid := e.hung("hello"); pid > 0 {
		killProcessGroup(pid)
	}
}

func TestOffloadModeIsTheUsersToSet(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "sometimes"})
	res, out := callTool(t, handlePlace, map[string]any{"cwd": e.repo, "spawns": []any{map[string]any{}}})
	if !res.IsError || !strings.Contains(out["__error_text"].(string), `"offload"`) {
		t.Fatalf("place: %v", out)
	}
	e.setEntry(nil)
	writeRepoFile(t, e.repo, ".omp-supervisor.json", `{"offload": "remote_first"}`)
	commitAll(t, e.repo, "config")
	// The first spawn has room here, so the broken config is told of the second alone.
	if got := reasons(e.askHosts(false, "", "")); !strings.HasPrefix(got, "|") || !strings.Contains(got, "committed") {
		t.Fatalf("%q", got)
	}
	if err := os.Remove(filepath.Join(e.repo, ".omp-supervisor.json")); err != nil {
		t.Fatal(err)
	}
}

// askHosts is one call of place with ask_hosts set as given.
func (e *placeEnv) askHosts(more bool, models ...string) map[string]any {
	e.t.Helper()
	var spawns []any
	for _, model := range models {
		spawns = append(spawns, map[string]any{"model": model})
	}
	res, out := callTool(e.t, handlePlace, map[string]any{"cwd": e.repo, "spawns": spawns, "ask_hosts": more})
	if res.IsError {
		e.t.Fatalf("place: %v", out["__error_text"])
	}
	return out
}

func placedOn(out map[string]any) string {
	var machines []string
	for _, item := range out["spawns"].([]any) {
		machine, _ := item.(map[string]any)["machine"].(string)
		machines = append(machines, machine)
	}
	return strings.Join(machines, ",")
}

// asks says whether place marked a spawn to be asked about again.
func asks(out map[string]any) bool {
	return slices.ContainsFunc(out["spawns"].([]any), func(spawn any) bool { return spawn.(map[string]any)["ask"] == true })
}

// reasons is each spawn's reason to stay, "|" between them.
func reasons(out map[string]any) string {
	var all []string
	for _, item := range out["spawns"].([]any) {
		reason, _ := item.(map[string]any)["reason"].(string)
		all = append(all, reason)
	}
	return strings.Join(all, "|")
}

func TestPlaceSaysWhyASpawnThatShouldLeaveStays(t *testing.T) {
	e := newOffloadEnv(t)
	// The first spawn has room here, so only the second is one that should leave.
	delete(e.machines, e.host.Alias)
	e.save()
	if got := reasons(e.askHosts(true, "", "")); got != "|machines.json has no SSH omp host this session may use" {
		t.Fatalf("%q", got)
	}
	e.addHost("secret-host", map[string]any{"policy": hidden()})
	e.addHost("jumping", nil)
	e.write(filepath.Join(e.bin, "jumping"), "echo 'ssh: connect to host secret-host port 22: refused' >&2; exit 255\n")
	got := reasons(e.askHosts(true, "", ""))
	if !strings.HasPrefix(got, "|no host fits: jumping: unreachable:") || !strings.Contains(got, "another host") || strings.Contains(got, "secret-host") {
		t.Fatalf("%q", got)
	}
	e.setEntry(map[string]any{"offload": "on_request"})
	if got := reasons(e.askHosts(false, "")); got != "" {
		t.Fatalf("%q", got)
	}
}

func TestPlaceAsksNoHostUntilTheCallerSaysItWaits(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	if out := e.askHosts(false, ""); !asks(out) || placedOn(out) != "" || e.ops("hello") != 0 {
		t.Fatalf("%v, %d hellos", out, e.ops("hello"))
	}
	e.setEntry(nil)
	if out := e.askHosts(false, ""); asks(out) || placedOn(out) != "" {
		t.Fatalf("a spawn with room here: %v", out)
	}
}

func TestPlaceTakesWhatAHostSaidAWhileAgo(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	if got := placedOn(e.askHosts(true, placeModel)); got != e.host.Alias {
		t.Fatalf("placed %q", got)
	}
	// The host answers nothing from here on, so asking it again would leave the spawn here.
	placeAskLimit = 2 * time.Second
	ops := []string{"hello", "host_load", "sync_have", "model_access"}
	for _, op := range ops {
		e.cut(op, "hang")
	}
	if got := placedOn(e.askHosts(true, placeModel)); got != e.host.Alias {
		t.Fatalf("placed %q", got)
	}
}

func TestPlaceGoesByEachSpawnsOwnModel(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	e.addHost("other", nil, "openai/only-there")
	if got := placedOn(e.askHosts(true, placeModel, "openai/only-there", "openai/nowhere")); got != e.host.Alias+",other," {
		t.Fatalf("placed %q", got)
	}
}

func TestPlaceMeasuresThisMachineAlsoWhileSpawnsStay(t *testing.T) {
	e := newOffloadEnv(t)
	placementSampleEvery = 50 * time.Millisecond
	if got := placedOn(e.askHosts(false, "")); got != "" {
		t.Fatalf("placed %q", got)
	}
	e.until("this machine to be measured again", func() bool { return len(globalStore.placing().loads.of(localMachineName())) >= 2 })
}

func TestCommittedLandBranchKeepsSpawnsHereAndRefusesApply(t *testing.T) {
	e := newOffloadEnv(t)
	e.setEntry(map[string]any{"offload": "remote_first"})
	writeRepoFile(t, e.repo, ".omp-supervisor.json", `{"land": "branch"}`)
	commitAll(t, e.repo, "config")
	out := e.askHosts(true, "")
	if placedOn(out) != "" || !strings.Contains(reasons(out), `"land" is "branch"`) || e.ops("hello") != 0 {
		t.Fatalf("%v", out)
	}
	if res, run := callTool(t, handleRun, e.applyArgs("never")); !res.IsError || !strings.Contains(run["__error_text"].(string), `"land" is "branch"`) {
		t.Fatalf("run: %v", run)
	}
}
