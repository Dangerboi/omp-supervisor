package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const placeModel = "openai/gpt-place"

func noteTexts(notes []hostNote) []string {
	texts := make([]string, len(notes))
	for i, note := range notes {
		texts[i] = note.Text
	}
	return texts
}

// stopPlacement ends the sampling of a test's store.
func (s *JobStore) stopPlacement() {
	p := s.placing()
	p.mu.Lock()
	p.stop()
	p.mu.Unlock()
	p.wg.Wait()
}

// placeEnv is a sync env with several hosts, each the real launcher under its own home behind the
// fake ssh. The env's own host keeps its wrapper, which records the ops.
type placeEnv struct {
	*syncEnv
	bin      string
	machines map[string]map[string]any
	private  map[string]any
}

func newPlaceEnv(t *testing.T) *placeEnv {
	t.Helper()
	e := &placeEnv{syncEnv: newSyncEnv(t), bin: t.TempDir(), machines: map[string]map[string]any{}, private: map[string]any{}}
	// What ssh made of a destination is remembered across the tests otherwise.
	sshResolutions.Clear()

	forgetModels()
	loadMachineModels = func(context.Context, *remoteMachine, bool) (machineModels, error) {
		return machineModels{Catalog: []ompModel{{Provider: "anthropic", ID: "claude-haiku-5-5", Selector: "anthropic/claude-haiku-5-5"}}}, nil
	}
	placementSampleEvery = time.Hour
	t.Cleanup(func() {
		for _, store := range e.stores {
			store.stopPlacement()
		}
		e.drain()
		e.awaitTasks()
	})

	var entries map[string]any
	data, err := os.ReadFile(os.Getenv("SUPERVISOR_REPOS_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatal(err)
	}
	e.private = entries

	// ssh -G, which only reads the config, answers what a test wrote for that host, else to "config".
	dispatch := fmt.Sprintf(`[ "$1" = -G ] && { host=; prev=; for a; do [ "$prev" = -- ] && host=$a; prev=$a; done; cat %[1]s-"$host" 2>/dev/null || cat %[1]s 2>/dev/null; exit 0; }
while [ "$1" != "--" ]; do shift; done
[ "$2" = %[2]s ] && exec %[3]s "$@"
exec %[4]s/"$2"
`, shellQuote(filepath.Join(e.bin, "config")), shellQuote(e.host.Alias), shellQuote(filepath.Join(e.host.Dir, "ssh")), shellQuote(e.bin))
	installFakeSSH(t, t.TempDir(), dispatch)

	e.script(filepath.Join(e.host.Dir, "ssh.real"), e.host.Home, "anthropic/claude-haiku-5-5", placeModel)
	e.setMachine(e.host.Alias, e.host.Home, nil)
	return e
}

// script writes a host: the real launcher, with an omp that has a login for models.
func (e *placeEnv) script(path, home string, models ...string) {
	e.t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		e.t.Skip("node is not installed")
	}
	listed, _ := json.Marshal(models)
	if err := os.WriteFile(filepath.Join(home, "host-models"), listed, 0600); err != nil {
		e.t.Fatal(err)
	}
	e.write(path, hostScript(e.t, node, home, e.omp, filepath.Join(home, "bin")+":"+os.Getenv("PATH")))
}

func (e *placeEnv) write(path, script string) {
	e.t.Helper()
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script), 0700); err != nil {
		e.t.Fatal(err)
	}
}

// setMachine writes a machine's entry. Its load never makes it full unless extra says so.
func (e *placeEnv) setMachine(alias, home string, extra map[string]any) {
	e.t.Helper()
	entry := map[string]any{"sshHost": alias, "command": "omp-rpc-host", "home": home,
		"limits": map[string]any{"min_free_mb": 0, "min_free_disk_mb": 0, "max_cpu_percent": 100}}
	for key, value := range extra {
		if key == "limits" {
			limits := entry["limits"].(map[string]any)
			for name, limit := range value.(map[string]any) {
				limits[name] = limit
			}
			continue
		}
		entry[key] = value
	}
	e.machines[alias] = entry
	e.save()
}

func (e *placeEnv) save() {
	e.t.Helper()
	for path, value := range map[string]any{os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE"): e.machines, os.Getenv("SUPERVISOR_REPOS_FILE"): e.private} {
		data, err := json.Marshal(value)
		if err != nil {
			e.t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			e.t.Fatal(err)
		}
	}
}

// host adds another host with a login for the models.
func (e *placeEnv) addHost(alias string, extra map[string]any, models ...string) string {
	e.t.Helper()
	if len(models) == 0 {
		models = []string{"anthropic/claude-haiku-5-5", placeModel}
	}
	home := e.t.TempDir()
	e.script(filepath.Join(e.bin, alias), home, models...)
	e.setMachine(alias, home, extra)
	return home
}

func (e *placeEnv) limit(agents int) {
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"limits": map[string]any{"agents": agents}})
}

func (e *placeEnv) auto(prompt string, extra map[string]any) (bool, map[string]any) {
	e.t.Helper()
	args := e.args(prompt)
	args["machine"] = "auto"
	for key, value := range extra {
		args[key] = value
	}
	res, out := callTool(e.t, handleRun, args)
	return res.IsError, out
}

func (e *placeEnv) launched(prompt string, extra map[string]any) (*Job, map[string]any) {
	e.t.Helper()
	refused, receipt := e.auto(prompt, extra)
	if refused {
		e.t.Fatalf("run: %v", receipt["__error_text"])
	}
	return e.job(receipt), receipt
}

func (e *placeEnv) refused(extra map[string]any, want ...string) string {
	e.t.Helper()
	refused, out := e.auto("never", extra)
	if !refused {
		e.t.Fatalf("started: %v", out)
	}
	text := out["__error_text"].(string)
	for _, part := range want {
		if !strings.Contains(text, part) {
			e.t.Fatalf("refusal lacks %q: %s", part, text)
		}
	}
	return text
}

func leftOutOf(t *testing.T, receipt map[string]any) (string, map[string]string) {
	t.Helper()
	chosen, ok := receipt["placement"].(map[string]any)
	if !ok {
		t.Fatalf("no placement in %v", receipt)
	}
	out := map[string]string{}
	for _, item := range chosen["left_out"].([]any) {
		host := item.(map[string]any)
		out[host["machine"].(string)] = host["reason"].(string)
	}
	if receipt["machine"] != chosen["machine"] {
		t.Fatalf("machine %v, placement %v", receipt["machine"], chosen)
	}
	return chosen["machine"].(string), out
}

func TestAutoPlacementSaysWhyEachHostWasLeftOut(t *testing.T) {
	e := newPlaceEnv(t)
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"tags": []string{"gpu"}})
	gpu := map[string]any{"tags": []string{"gpu"}}
	e.addHost("broke", gpu)
	e.write(filepath.Join(e.bin, "broke"), "echo 'ssh: connect to host broke port 22: Connection refused' >&2\nexit 255\n")
	e.addHost("full", map[string]any{"tags": []string{"gpu"}, "limits": map[string]any{"min_free_mb": 1 << 30}})
	e.addHost("strict", map[string]any{"tags": []string{"gpu"}, "policy": map[string]any{"models": []string{"anthropic/*"}}})
	e.addHost("plain", nil)
	e.addHost("nologin", gpu, "anthropic/claude-haiku-5-5")
	e.addHost("old", gpu)
	e.write(filepath.Join(e.bin, "old"), `read line
echo '{"type":"hello","protocol":2,"features":["sync","agent","launch_id"],"platform":"linux"}'
`)
	// A backend and this machine are no hosts.
	e.machines["cloud"] = map[string]any{"kind": "devin"}
	e.machines["hub-test"] = map[string]any{"sshHost": "hub-test", "command": "x", "home": "/x"}
	e.save()

	job, receipt := e.launched("[write placed.txt]", map[string]any{"model": placeModel, "sync": map[string]any{"needs": []any{"gpu"}}})
	chosen, out := leftOutOf(t, receipt)
	if chosen != e.host.Alias {
		t.Fatalf("chose %s: %v", chosen, out)
	}
	if reason := receipt["placement"].(map[string]any)["reason"].(string); !strings.HasPrefix(reason, "0 of 32 agents in use, ") {
		t.Fatalf("reason: %s", reason)
	}
	for machine, want := range map[string]string{
		"broke":   "unreachable: ",
		"full":    "full: ",
		"strict":  "refused by policy: ",
		"plain":   "lacks the needs: gpu",
		"nologin": "no model access: no login for " + placeModel + " there, and none on this machine to pass on",
		"old":     `the launcher on "old" is too old for sync. Update it`,
	} {
		if !strings.HasPrefix(out[machine], want) {
			t.Errorf("%s: %q, want %q", machine, out[machine], want)
		}
	}
	if len(out) != 6 {
		t.Errorf("left out: %v", out)
	}
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "placed.txt") != "placed.txt" {
		t.Fatalf("result: %v", result)
	}
	if view, _ := leftOutOf(t, result); view != e.host.Alias {
		t.Fatalf("result placement: %v", result["placement"])
	}

	text := e.refused(map[string]any{"sync": map[string]any{"needs": []any{"darwin"}}}, "no host fits this job, so nothing was started.", e.host.Alias+": lacks the needs: darwin", "plain: lacks the needs: darwin")
	if strings.Contains(text, "cloud") || strings.Contains(text, "hub-test:") {
		t.Errorf("a machine that is no host was named: %s", text)
	}
	if refs := e.refs("refs/omp-supervisor"); strings.Count(refs, "/base") != 1 {
		t.Errorf("a refused launch left refs: %s", refs)
	}
}

// hidden is a machine entry that the anonymous caller of these tests may not see.
func hidden() map[string]any { return map[string]any{"callers": []string{"someone-else"}} }

func TestAHostTheCallersPolicyHidesIsNamedNowhere(t *testing.T) {
	e := newPlaceEnv(t)
	e.addHost("secret-host", map[string]any{"policy": hidden()})
	// Its settings are wrong as well, which must not show.
	e.setMachine("secret-host", t.TempDir(), map[string]any{"policy": hidden(), "tags": "not-a-list"})
	e.addHost("later-hidden", nil)
	e.write(filepath.Join(e.bin, "later-hidden"), "exit 255\n")
	silent := func(what string, value any, names ...string) {
		t.Helper()
		data, _ := json.Marshal(value)
		for _, name := range append(names, "secret-host") {
			if strings.Contains(string(data), name) {
				t.Errorf("%s names %s: %s", what, name, data)
			}
		}
	}
	key := map[string]any{"idempotency_key": "one"}
	job, receipt := e.launched("[write a.txt]", key)
	silent("the receipt", receipt)
	if _, out := leftOutOf(t, receipt); len(out) != 1 {
		t.Fatalf("left out: %v", out)
	}
	e.final(job)
	silent("a refusal", e.refused(map[string]any{"sync": map[string]any{"needs": []any{"darwin"}}}))
	_, table := callTool(t, handleMachines, nil)
	silent("the machines list", table)

	// The policy changes between the launch and what is read of it later.
	e.setMachine("later-hidden", t.TempDir(), map[string]any{"policy": hidden()})
	_, again := e.launched("[write a.txt]", key)
	silent("the repeat", again, "later-hidden")
	_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	silent("status", status, "later-hidden")
	_, result := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	silent("result", result, "later-hidden")

	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"policy": hidden()})
	refused, repeat := e.auto("[write a.txt]", key)
	if !refused {
		t.Fatalf("repeated on a hidden host: %v", repeat)
	}
	silent("the refused repeat", repeat["__error_text"], e.host.Alias, "later-hidden")
	silent("a launch with every host hidden", e.refused(nil, "machines.json has none"), e.host.Alias, "later-hidden")
}

func TestAutoPlacementLooksUpTheReposNeedsOnEachHost(t *testing.T) {
	e := newPlaceEnv(t)
	e.addHost("bare", nil)
	bin := filepath.Join(e.host.Home, "bin")
	if err := os.Mkdir(bin, 0700); err != nil {
		t.Fatal(err)
	}
	e.write(filepath.Join(bin, "my-tool"), "exit 0\n")
	// Not committed: the snapshot holds it all the same.
	if err := os.WriteFile(filepath.Join(e.repo, ".omp-supervisor.json"), []byte(`{"needs":["my-tool"]}`), 0600); err != nil {
		t.Fatal(err)
	}
	e.addHost("abare", nil)
	_, receipt := e.launched("[hold]", nil)
	chosen, out := leftOutOf(t, receipt)
	if chosen != e.host.Alias || out["bare"] != "lacks the needs: my-tool" || out["abare"] != "lacks the needs: my-tool" {
		t.Fatalf("chose %s: %v", chosen, out)
	}
}

func TestNamedHostThatLacksANeedStartsNothing(t *testing.T) {
	e := newPlaceEnv(t)
	bin := filepath.Join(e.host.Home, "bin")
	if err := os.Mkdir(bin, 0700); err != nil {
		t.Fatal(err)
	}
	e.write(filepath.Join(bin, "my-tool"), "exit 0\n")
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"tags": []string{"gpu"}})
	other := "win32"
	if runtime.GOOS == "windows" {
		other = "linux"
	}
	named := func(config string, sync map[string]any) (bool, map[string]any, string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(e.repo, ".omp-supervisor.json"), []byte(config), 0600); err != nil {
			t.Fatal(err)
		}
		args := e.args("[hold]")
		args["sync"] = sync
		res, out := callTool(t, handleRun, args)
		lacks, _ := json.Marshal(res.StructuredContent)
		return res.IsError, out, string(lacks)
	}
	jobs := func() int {
		globalStore.mu.RLock()
		defer globalStore.mu.RUnlock()
		return len(globalStore.jobs)
	}
	before := jobs()
	for _, c := range []struct {
		config string
		sync   map[string]any
		lacks  string
	}{
		{`{"needs":["my-tool","zz-none","gpu"]}`, map[string]any{}, `{"lacks":{"machine":"` + e.host.Alias + `","programs":["zz-none"]}}`},
		{`{}`, map[string]any{"needs": []any{"zz-none", "zz-none", other}}, `{"lacks":{"machine":"` + e.host.Alias + `","programs":["zz-none"],"other":["` + other + `"]}}`},
	} {
		refused, out, lacks := named(c.config, c.sync)
		if !refused || lacks != c.lacks || !strings.Contains(out["__error_text"].(string), "Nothing was started") {
			t.Errorf("%s %v: refused %v, %s, %v", c.config, c.sync, refused, lacks, out)
		}
	}
	// A tag of another host is nothing to install, and free text of the repository stays one quoted line.
	e.addHost("tagged", map[string]any{"tags": []string{"rack-a"}})
	if _, _, lacks := named(`{"needs":["rack-a","yes\nno"]}`, map[string]any{}); lacks != `{"lacks":{"machine":"`+e.host.Alias+`","other":["rack-a","\"yes\\nno\""]}}` {
		t.Errorf("lacks %s", lacks)
	}
	if now := jobs(); now != before {
		t.Fatalf("%d jobs were kept", now-before)
	}
	// The user's yes goes out under the same key, which then answers the first try.
	args := e.args("[hold]")
	args["idempotency_key"], args["sync"] = "same", map[string]any{"needs": []any{"zz-none"}}
	if res, _ := callTool(t, handleRun, args); !res.IsError || res.StructuredContent == nil {
		t.Fatal("a launch with a key does not say what the host lacks")
	}
	args["sync"] = map[string]any{"needs": []any{"zz-none"}, "allow_missing": true}
	_, agreed := callTool(t, handleRun, args)
	args["sync"] = map[string]any{"needs": []any{"zz-none"}}
	if _, again := callTool(t, handleRun, args); agreed["job_id"] == nil || again["job_id"] != agreed["job_id"] {
		t.Errorf("agreed %v, again %v", agreed, again)
	}
	for _, c := range []struct {
		config string
		sync   map[string]any
	}{
		{`{"needs":["my-tool","gpu"]}`, map[string]any{}},
		{`{"needs":["zz-none"]}`, map[string]any{"allow_missing": true}},
	} {
		if refused, out, _ := named(c.config, c.sync); refused {
			t.Errorf("%s %v: %v", c.config, c.sync, out["__error_text"])
		}
	}
}

// intercept runs action in a host's script before it passes one op on.
func (e *placeEnv) intercept(script, op, action string) {
	e.t.Helper()
	data, err := os.ReadFile(script)
	if err != nil {
		e.t.Fatal(err)
	}
	wait := `IFS= read -r line
case "$line" in *'"op":"` + op + `"'*) ` + action + ` ;; esac
{ printf '%s\n' "$line"; exec cat; } | env`
	e.write(script, strings.Replace(strings.TrimPrefix(string(data), "#!/bin/sh\n"), "exec env", wait, 1))
}

func TestBurstOfAutoLaunchesCannotOverbook(t *testing.T) {
	e := newPlaceEnv(t)
	e.limit(4)
	e.addHost("zweite", map[string]any{"limits": map[string]any{"agents": 2}})
	// A launch asks each host about the model before it chooses, and the chosen one again before the
	// job exists. Both are held: the first until all ten launches are asking, so that they choose
	// together, the second while only the reservations say that the places are taken.
	probes, chosen, asked := filepath.Join(e.bin, "probes"), filepath.Join(e.bin, "chosen"), filepath.Join(e.bin, "asked")
	for _, gate := range []string{probes, chosen} {
		if err := os.WriteFile(gate, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, script := range []string{filepath.Join(e.host.Dir, "ssh.real"), filepath.Join(e.bin, "zweite")} {
		e.intercept(script, "model_access", fmt.Sprintf("gate=%s; [ -e %s ] || gate=%s; echo >> %s; while [ -e \"$gate\" ]; do sleep 0.02; done",
			shellQuote(probes), shellQuote(probes), shellQuote(chosen), shellQuote(asked)))
	}
	asking := func() int {
		data, _ := os.ReadFile(asked)
		return strings.Count(string(data), "\n")
	}

	var burst sync.WaitGroup
	results := make([]map[string]any, 10)
	var answered atomic.Int32
	for i := range results {
		args := e.args("[hold]")
		args["machine"], args["model"] = "auto", placeModel
		burst.Add(1)
		go func() {
			defer burst.Done()
			_, results[i] = callTool(t, handleRun, args)
			answered.Add(1)
		}()
	}
	e.until("every launch to ask both hosts", func() bool { return asking() == 20 })
	if err := os.Remove(probes); err != nil {
		t.Fatal(err)
	}
	// Six wait at their hosts and four are refused; a seventh asking its host is one too many.
	e.until("the refusals", func() bool { return answered.Load() >= 4 || asking() > 26 })
	if err := os.Remove(chosen); err != nil {
		t.Fatal(err)
	}
	burst.Wait()
	counts := map[string]int{}
	for _, result := range results {
		if text, refused := result["__error_text"].(string); refused {
			if !strings.Contains(text, "agent limit reached (4 of 4 in use)") || !strings.Contains(text, "agent limit reached (2 of 2 in use)") {
				t.Errorf("refusal: %s", text)
			}
			counts["refused"]++
			continue
		}
		counts[result["machine"].(string)]++
	}
	if counts[e.host.Alias] != 4 || counts["zweite"] != 2 || counts["refused"] != 4 {
		t.Fatalf("placed: %v", counts)
	}
}

// agentsOn waits until the machines tool counts n agents on a host.
func (e *placeEnv) agentsOn(alias string, n int) {
	e.t.Helper()
	e.until(fmt.Sprintf("%d agents on %s", n, alias), func() bool {
		_, out := callTool(e.t, handleMachines, nil)
		return slices.ContainsFunc(out["machines"].([]any), func(item any) bool {
			view := item.(map[string]any)
			state, _ := view["placement"].(map[string]any)
			return view["id"] == alias && state["agents"] == float64(n)
		})
	})
}

func TestSubagentsOfAJobTakePlacesUntilTheyEnd(t *testing.T) {
	e := newPlaceEnv(t)
	e.limit(3)
	job, _ := e.launched("[write a.txt] [hold]", nil)
	e.holding(job, 1)
	e.steer(job, "[sub one started] [sub two started] [hold]")
	e.agentsOn(e.host.Alias, 3)
	e.refused(nil, "agent limit reached (3 of 3 in use)")
	e.steer(job, "[sub two completed] [hold]")
	e.agentsOn(e.host.Alias, 2)

	// A lost connection ends the omp and its subagents, which never says so.
	job.mu.RLock()
	pid := job.PID
	job.mu.RUnlock()
	probes, sent := e.ops("host_load"), len(e.prompts())
	if err := os.WriteFile(filepath.Join(e.host.Home, "stay"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	killProcessGroup(pid)
	e.until("the job to be resumed", func() bool { return len(e.prompts()) > sent })
	e.until("the job to work again", func() bool {
		_, phase := syncState(job)
		return phase == syncWorking
	})
	if got := e.ops("host_load"); got != probes {
		t.Fatalf("a reconnect chose again: %d measurements, then %d", probes, got)
	}
	job.mu.RLock()
	machine := job.Machine
	job.mu.RUnlock()
	if machine != e.host.Alias {
		t.Fatalf("moved to %s", machine)
	}
	e.limit(2)
	e.launched("[hold]", nil)
}

func TestAChosenHostIsKept(t *testing.T) {
	e := newPlaceEnv(t)
	extra := map[string]any{"idempotency_key": "one"}
	job, first := e.launched("[write first.txt]", extra)
	if first["machine"] != e.host.Alias {
		t.Fatalf("chose %v", first["machine"])
	}
	e.final(job)
	// From here on a new choice could only take the other host.
	e.addHost("other", nil)
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"limits": map[string]any{"min_free_mb": 1 << 30}})
	probes := e.ops("host_load")

	_, again := e.launched("[write first.txt]", extra)
	if again["job_id"] != first["job_id"] || again["idempotent_replay"] != true || again["machine"] != e.host.Alias {
		t.Fatalf("replay: %v", again)
	}
	if chosen, _ := leftOutOf(t, again); chosen != e.host.Alias {
		t.Fatalf("replayed placement: %v", again)
	}

	out := e.steer(job, "[write second.txt]")
	if out["continued"] != true {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	result := e.final(next)
	if result["status"] != "done" || result["machine"] != e.host.Alias || result["placement"] != nil {
		t.Fatalf("continuation: %v", result)
	}
	if got := e.ops("host_load"); got != probes {
		t.Fatalf("chose again: %d measurements, then %d", probes, got)
	}
}

func TestANamedMachineIsUsedAlsoWhenFull(t *testing.T) {
	e := newPlaceEnv(t)
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"limits": map[string]any{"agents": 1, "min_free_mb": 1 << 30}})
	e.run("[hold]")
	second := e.run("[write named.txt]")
	result := e.final(second)
	if result["status"] != "done" || result["placement"] != nil || e.ops("host_load") != 0 {
		t.Fatalf("named launch: %v", result)
	}
}

func TestPlacesFollowFromTheSavedJobsAfterARestart(t *testing.T) {
	e := newPlaceEnv(t)
	e.limit(1)
	job, _ := e.launched("[write a.txt] [hold]", nil)
	e.holding(job, 1)
	if e.restart(job) == nil {
		t.Fatal("the job was not loaded")
	}
	e.refused(nil, "agent limit reached (1 of 1 in use)")
}

func TestARefusedLaunchFreesItsPlace(t *testing.T) {
	e := newPlaceEnv(t)
	e.limit(1)
	e.private[e.repo] = map[string]any{"enabled": true, "secret_scan": false, "land": "branch", "max_new_mb": 1}
	e.save()
	big := filepath.Join(e.repo, "big.bin")
	if err := os.WriteFile(big, make([]byte, 2<<20), 0600); err != nil {
		t.Fatal(err)
	}
	// Refused by the size check, after the place was reserved.
	e.refused(nil, "allow_large")
	if err := os.Remove(big); err != nil {
		t.Fatal(err)
	}
	e.launched("[hold]", nil)
	e.refused(nil, "agent limit reached (1 of 1 in use)")
}

func TestHostsThatDoNotAnswerDoNotSlowEachOther(t *testing.T) {
	e := newPlaceEnv(t)
	for _, alias := range []string{"hang-a", "hang-b", "hang-c"} {
		e.addHost(alias, nil)
		e.write(filepath.Join(e.bin, alias), "exec sleep 60\n")
	}
	placementProbeLimit = 4 * time.Second
	start := time.Now()
	_, receipt := e.launched("[hold]", nil)
	elapsed := time.Since(start)
	chosen, out := leftOutOf(t, receipt)
	if chosen != e.host.Alias || len(out) != 3 || !strings.HasPrefix(out["hang-a"], "unreachable: ") {
		t.Fatalf("chose %s: %v", chosen, out)
	}
	if elapsed > 2*placementProbeLimit {
		t.Fatalf("the hosts were asked one after another: %s", elapsed)
	}
}

// localSubagentOmp starts one subagent on its prompt and stays at work.
const localSubagentOmp = `#!/usr/bin/env node
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
send({ type: "ready" });
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  const { id, type } = JSON.parse(line);
  send({ type: "response", id, command: type, success: true, data: { sessionId: "fake", isStreaming: true } });
  if (type === "prompt") send({ type: "subagent_lifecycle", payload: { id: "one", status: "started" } });
});
`

func TestAGroupSharedWithThisMachine(t *testing.T) {
	e := newPlaceEnv(t)
	e.private["groups"] = map[string]any{"rack": map[string]any{"agents": 2}}
	e.private["local"] = map[string]any{"group": "rack"}
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"group": "rack"})
	// A job of this machine with one subagent: two agents.
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, localSubagentOmp)
	t.Setenv("OMP_BIN", omp)
	res, receipt := callTool(t, handleRun, map[string]any{"prompt": "work", "cwd": e.repo, "steerable": true})
	if res.IsError {
		t.Fatalf("local run: %v", receipt)
	}
	local := e.job(receipt)
	e.agentsOn("hub-test", 2)
	e.refused(nil, `agent limit of group "rack" reached (2 of 2 in use)`)
	// The settings are no repository entries to a launch.
	e.final(e.run("[write named.txt]"))
	callTool(t, handleCancel, map[string]any{"job_id": local.ID})
	e.final(local)
	e.launched("[hold]", nil)
}

func TestPlacementRefusals(t *testing.T) {
	e := newPlaceEnv(t)
	refuse := func(args map[string]any, want string) {
		t.Helper()
		res, out := callTool(t, handleRun, args)
		if !res.IsError || !strings.Contains(out["__error_text"].(string), want) {
			t.Errorf("%v: %v, want %q", args, out, want)
		}
	}
	plain := map[string]any{"machine": "auto", "prompt": "x", "cwd": e.repo}
	refuse(plain, "add sync")
	with := func(key string, value any) map[string]any {
		args := e.args("x")
		args["machine"] = "auto"
		args[key] = value
		return args
	}
	refuse(with("continue", true), "a session stays on its host")
	refuse(with("session_id", "abc"), "a session stays on its host")
	refuse(with("sync", map[string]any{"needs": "gpu"}), "sync.needs must be a list")

	e.private["groups"] = map[string]any{"rack": map[string]any{}}
	e.save()
	refuse(with("yolo", false), `"agents"`)
	delete(e.private, "groups")
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"group": "rack"})
	refuse(with("yolo", false), `does not define`)
	e.final(e.run("[write named.txt]"))

	e.machines = map[string]map[string]any{}
	e.save()
	refuse(with("yolo", false), "machines.json has none")
	if got := strings.Count(e.refs("refs/omp-supervisor"), "/base"); got != 1 {
		t.Errorf("refused launches left %d snapshots beside the named job's", got-1)
	}
}

func TestMachinesShowsTheHostsPlaces(t *testing.T) {
	e := newPlaceEnv(t)
	row := func(id string) map[string]any {
		t.Helper()
		_, out := callTool(t, handleMachines, nil)
		for _, item := range out["machines"].([]any) {
			if view := item.(map[string]any); view["id"] == id {
				state, _ := view["placement"].(map[string]any)
				return state
			}
		}
		t.Fatalf("no machine %s: %v", id, out)
		return nil
	}
	delete(e.machines[e.host.Alias], "limits")
	e.save()
	if state := row(e.host.Alias); state != nil {
		t.Fatalf("a host table where nothing is set about placing: %v", state)
	}
	e.setMachine(e.host.Alias, e.host.Home, map[string]any{"limits": map[string]any{"agents": 1}, "tags": []string{"gpu"}})
	if state := row(e.host.Alias); state["agents"] != 0.0 || state["agent_limit"] != 1.0 || state["full"] != nil || state["mem_available_mb"] != nil {
		t.Fatalf("idle: %v", state)
	}
	e.launched("[hold]", nil)
	state := row(e.host.Alias)
	if state["agents"] != 1.0 || state["full"] != "agent limit reached (1 of 1 in use)" || state["mem_available_mb"] == nil || state["disk_free_mb"] == nil || !slices.Equal(state["tags"].([]any), []any{"gpu"}) {
		t.Fatalf("after a launch: %v", state)
	}
	if local := row("hub-test"); local["agent_limit"] != 32.0 {
		t.Fatalf("this machine: %v", local)
	}
}

func TestPlacingKeepsMeasuringForAWhile(t *testing.T) {
	e := newPlaceEnv(t)
	placementSampleEvery, placementSampleFor = 100*time.Millisecond, time.Hour
	e.launched("[hold]", nil)
	// The launch measured once; a busy CPU shows only in readings over time.
	e.until("more measurements", func() bool { return e.ops("host_load") >= 3 })
	// Once nothing has been placed for a while, the hosts are left alone: no new reading for a second.
	placementSampleFor = 500 * time.Millisecond
	e.launched("[hold]", nil)
	seen, since := 0, time.Now()
	e.until("the measuring to end", func() bool {
		if n := e.ops("host_load"); n != seen {
			seen, since = n, time.Now()
		}
		return time.Since(since) > time.Second
	})
}
