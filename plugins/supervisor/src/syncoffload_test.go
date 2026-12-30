package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// newOffloadEnv is a placing env whose own machine is full once it has one agent, whatever this
// computer's load is.
func newOffloadEnv(t *testing.T) *placeEnv {
	t.Helper()
	e := newPlaceEnv(t)
	oldLimit, oldLife, oldAgents := placeLimit, placeSlotLife, globalAgents
	t.Cleanup(func() { placeLimit, placeSlotLife, globalAgents = oldLimit, oldLife, oldAgents })
	placeLimit, globalAgents = 20*time.Second, nil
	e.private["local"] = map[string]any{"limits": map[string]any{"agents": 1, "min_free_mb": 0, "max_cpu_percent": 100}}
	e.entry(nil)
	return e
}

func (e *placeEnv) entry(extra map[string]any) {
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
	args := map[string]any{"cwd": e.repo, "spawns": spawns, "running": float64(running), "caller_root_session_id": "parent"}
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
	} {
		e.entry(c.entry)
		machines, slots := e.place(c.n, 0, nil)
		if strings.Join(machines, "") != "" || strings.Join(slots, "") != "" || e.ops("hello") != 0 {
			t.Fatalf("%s: %q %q, %d hellos", c.name, machines, slots, e.ops("hello"))
		}
	}
}

func TestPlaceRemoteFirstMovesEverySpawnAHostTakes(t *testing.T) {
	e := newOffloadEnv(t)
	e.entry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	machines, _ := e.place(2, 0, nil)
	e.expect([]string{e.host.Alias, ""}, machines)
}

func TestPlaceReservesEachSpawnUntilItsLaunch(t *testing.T) {
	e := newOffloadEnv(t)
	e.entry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	machines, slots := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, machines)
	if again, _ := e.place(1, 0, nil); again[0] != "" {
		t.Fatalf("the reserved place was given again: %q", again)
	}
	args := e.args("[hold]")
	args["sync"] = map[string]any{"land": "apply", "slot": slots[0]}
	job := e.applying(args)
	e.held(job, 1)
	if again, _ := e.place(1, 0, nil); again[0] != "" {
		t.Fatalf("a running job does not count: %q", again)
	}
	_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
	e.until("the place to be free", func() bool { machines, _ := e.place(1, 0, nil); return machines[0] != "" })
	_ = out
}

func TestPlaceSlotOfALaunchThatNeverCameIsFreedAgain(t *testing.T) {
	e := newOffloadEnv(t)
	e.entry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	placeSlotLife = 100 * time.Millisecond
	first, _ := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, first)
	time.Sleep(300 * time.Millisecond)
	second, _ := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, second)
}

func TestPlaceSlotOfARefusedLaunchIsFreedAtOnce(t *testing.T) {
	e := newOffloadEnv(t)
	e.entry(map[string]any{"offload": "remote_first"})
	e.limit(1)
	_, slots := e.place(1, 0, nil)
	args := e.args("never")
	args["sync"] = map[string]any{"slot": slots[0]}
	args["model"] = "openai/no-such-model"
	if res, out := callTool(t, handleRun, args); !res.IsError {
		t.Fatalf("launched: %v", out)
	}
	machines, _ := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, machines)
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
	e.private["local"] = map[string]any{"limits": map[string]any{"agents": 30, "min_free_mb": 4096}}
	e.save()
	globalStore.placing().loads.record(localMachineName(), hostLoad{MemAvailableMB: 10, MemTotalMB: 100, CPUs: 1})
	machines, _ := e.place(1, 0, nil)
	e.expect([]string{e.host.Alias}, machines)
}

func TestPlaceAnswersInTimeWhenHostsDoNot(t *testing.T) {
	e := newOffloadEnv(t)
	e.entry(map[string]any{"offload": "remote_first"})
	placeLimit = 500 * time.Millisecond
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
	e.entry(map[string]any{"offload": "sometimes"})
	res, out := callTool(t, handlePlace, map[string]any{"cwd": e.repo, "spawns": []any{map[string]any{}}})
	if !res.IsError || !strings.Contains(out["__error_text"].(string), `"offload"`) {
		t.Fatalf("place: %v", out)
	}
	e.entry(nil)
	writeRepoFile(t, e.repo, ".omp-supervisor.json", `{"offload": "remote_first"}`)
	commitAll(t, e.repo, "config")
	if res, out := callTool(t, handlePlace, map[string]any{"cwd": e.repo, "spawns": []any{map[string]any{}, map[string]any{}}}); !res.IsError || !strings.Contains(out["__error_text"].(string), "committed") {
		t.Fatalf("place: %v", out)
	}
	if err := os.Remove(filepath.Join(e.repo, ".omp-supervisor.json")); err != nil {
		t.Fatal(err)
	}
}
