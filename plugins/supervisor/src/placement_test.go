package main

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func candidate(machine string) hostCandidate {
	return hostCandidate{Machine: machine, Platform: "linux", Limits: testLimits}
}

func withMemory(c hostCandidate, mb int) hostCandidate {
	c.History = loadHistory{}.add(loadStart, hostLoad{MemAvailableMB: mb})
	return c
}

func TestChoosePlacementReasons(t *testing.T) {
	groups := agentGroups{limits: map[string]int{"rack": 3}, of: map[string]string{"grouped": "rack", "other": "rack"}}
	used := map[string]int{"busy": 32, "other": 3}
	for _, tc := range []struct {
		edit func(*hostCandidate)
		want string
		kind leftKind
	}{
		{func(c *hostCandidate) { c.Unreachable = "connection refused" }, "unreachable: connection refused", leftUnreachable},
		{func(c *hostCandidate) { *c = withMemory(*c, 100) }, "full: 100 MB of memory available, under the minimum of 4096 MB", leftFull},
		{func(c *hostCandidate) { c.Machine = "busy" }, "full: agent limit reached (32 of 32 in use)", leftFull},
		{func(c *hostCandidate) { c.Machine = "grouped" }, `full: agent limit of group "rack" reached (3 of 3 in use)`, leftFull},
		{func(c *hostCandidate) { c.Refused = "caller is not listed" }, "refused by policy: caller is not listed", leftOther},
		{func(c *hostCandidate) { c.Skipped = true }, "skipped for this session", leftOther},
		{func(c *hostCandidate) { c.NoModel = "no login for x/y" }, "no model access: no login for x/y", leftOther},
		// The first rule that applies names the reason.
		{func(c *hostCandidate) { c.Unreachable, c.Machine, c.Skipped = "timeout", "busy", true }, "unreachable: timeout", leftUnreachable},
		{func(c *hostCandidate) { c.Machine, c.Refused = "busy", "no" }, "full: agent limit reached (32 of 32 in use)", leftFull},
		{func(c *hostCandidate) { c.Refused, c.Skipped = "no", true }, "refused by policy: no", leftOther},
	} {
		c := candidate("a")
		tc.edit(&c)
		got := choosePlacement(placementRequest{}, []hostCandidate{c}, used, groups, loadStart)
		want := []leftOutHost{{c.Machine, tc.want, tc.kind}}
		if got.Machine != "" || !reflect.DeepEqual(got.LeftOut, want) {
			t.Errorf("got %q %+v, want left out with %q", got.Machine, got.LeftOut, tc.want)
		}
	}
}

func TestChoosePlacementNeeds(t *testing.T) {
	c := candidate("a")
	c.Tags, c.Tools = []string{"gpu", "darwin"}, []string{"docker"}
	for _, tc := range []struct {
		needs []string
		want  string
	}{
		{[]string{"gpu", "docker", "linux"}, ""},
		{[]string{"darwin"}, "lacks the needs: darwin"},
		{[]string{"fpga", "docker", "nix"}, "lacks the needs: fpga, nix"},
		{[]string{"win32"}, "lacks the needs: win32"},
	} {
		got := choosePlacement(placementRequest{Needs: tc.needs}, []hostCandidate{c}, nil, agentGroups{}, loadStart)
		reason := ""
		if len(got.LeftOut) == 1 {
			reason = got.LeftOut[0].Reason
		}
		if reason != tc.want || (got.Machine == "a") != (tc.want == "") {
			t.Errorf("needs %v: chose %q, reason %q, want %q", tc.needs, got.Machine, reason, tc.want)
		}
	}
}

func TestChoosePlacementOrder(t *testing.T) {
	repo := func(c hostCandidate) hostCandidate { c.HasRepo = true; return c }
	limit := func(c hostCandidate, n int) hostCandidate { c.Limits.Agents = n; return c }
	for _, tc := range []struct {
		name       string
		candidates []hostCandidate
		used       map[string]int
		want       string
	}{
		{"the repository beats a free host", []hostCandidate{withMemory(candidate("a"), 90000), repo(candidate("b"))}, map[string]int{"b": 9}, "b"},
		{"the repository holder stays against a later free host", []hostCandidate{repo(candidate("a")), withMemory(candidate("b"), 90000)}, map[string]int{"a": 9}, "a"},
		{"the lower share, not the lower count", []hostCandidate{limit(candidate("a"), 4), limit(candidate("b"), 40)}, map[string]int{"a": 1, "b": 2}, "b"},
		{"the share beats memory", []hostCandidate{withMemory(candidate("a"), 90000), withMemory(candidate("b"), 5000)}, map[string]int{"a": 1}, "b"},
		{"then the most memory", []hostCandidate{withMemory(candidate("a"), 5000), withMemory(candidate("b"), 6000)}, nil, "b"},
		{"equal hosts keep their order", []hostCandidate{candidate("z"), candidate("a")}, nil, "z"},
	} {
		if got := choosePlacement(placementRequest{}, tc.candidates, tc.used, agentGroups{}, loadStart); got.Machine != tc.want {
			t.Errorf("%s: chose %q, want %q", tc.name, got.Machine, tc.want)
		}
	}
}

func TestChoosePlacementReceipt(t *testing.T) {
	c := withMemory(candidate("b"), 6000)
	c.HasRepo = true
	skipped := candidate("a")
	skipped.Skipped = true
	got, err := json.Marshal(choosePlacement(placementRequest{}, []hostCandidate{skipped, c}, map[string]int{"b": 2}, agentGroups{}, loadStart))
	const want = `{"machine":"b","reason":"holds a copy of the repository, 2 of 32 agents in use, 6000 MB of memory available","left_out":[{"machine":"a","reason":"skipped for this session"}]}`
	if err != nil || string(got) != want {
		t.Fatalf("receipt %s, %v", got, err)
	}
}

func noneRunning() runningAgents { return nil }

func limited(machine string, agents int) hostCandidate {
	c := candidate(machine)
	c.Limits.Agents = agents
	return c
}

// burst reserves from many goroutines at once and returns how many each machine got.
func burst(s *reservations, candidates []hostCandidate, groups agentGroups) map[string]int {
	const launches = 64
	var wg sync.WaitGroup
	start := make(chan struct{})
	chosen := make(chan string, launches)
	for range launches {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p, _ := s.reserve(context.Background(), placementRequest{}, candidates, groups, noneRunning, loadStart)
			chosen <- p.Machine
		}()
	}
	close(start)
	wg.Wait()
	got := map[string]int{}
	for range launches {
		if machine := <-chosen; machine != "" {
			got[machine]++
		}
	}
	return got
}

func TestReservationsDoNotOverbookInABurst(t *testing.T) {
	for range 200 {
		if got := burst(&reservations{}, []hostCandidate{limited("a", 4)}, agentGroups{}); got["a"] != 4 {
			t.Fatalf("a limit of 4 took %d", got["a"])
		}
		groups := agentGroups{limits: map[string]int{"g": 5}, of: map[string]string{"a": "g", "b": "g"}}
		if got := burst(&reservations{}, []hostCandidate{limited("a", 4), limited("b", 4)}, groups); got["a"]+got["b"] != 5 {
			t.Fatalf("a group limit of 5 took %v", got)
		}
	}
}

func TestReservationLifecycle(t *testing.T) {
	var s reservations
	running := runningAgents{}
	reserve := func(ctx context.Context) *reservation {
		_, r := s.reserve(ctx, placementRequest{}, []hostCandidate{limited("a", 1)}, agentGroups{}, func() runningAgents { return running }, loadStart)
		return r
	}
	background := context.Background()

	ctx, cancel := context.WithCancel(background)
	if reserve(ctx) == nil {
		t.Fatal("an empty host took nothing")
	}
	if reserve(background) != nil {
		t.Fatal("a held place was given twice")
	}
	cancel()
	r := reserve(background)
	if r == nil {
		t.Fatal("a place whose holder ended without a job stayed held")
	}
	r.release()

	ctx, cancel = context.WithCancel(background)
	r = reserve(ctx)
	if r == nil {
		t.Fatal("a released place stayed held")
	}
	r.attach("job1")
	cancel()
	if reserve(background) != nil {
		t.Fatal("the place of a job not yet counted was freed with the context")
	}
	// The job and its subagent are saved; the job counts once, not beside its reservation.
	running = runningAgents{"a": {"job1": 1}}
	_, second := s.reserve(background, placementRequest{}, []hostCandidate{limited("a", 2)}, agentGroups{}, func() runningAgents { return running }, loadStart)
	if second == nil {
		t.Fatal("a counted job was counted again by its reservation")
	}
	second.release()
	running = runningAgents{"a": {"job1": 2}}
	if p, _ := s.reserve(background, placementRequest{}, []hostCandidate{limited("a", 2)}, agentGroups{}, func() runningAgents { return running }, loadStart); p.Machine != "" {
		t.Fatal("the subagents of a job were not counted")
	}
	running = runningAgents{}
	if reserve(background) == nil {
		t.Fatal("an ended job still holds its place")
	}
}

func TestParsePlacementConfig(t *testing.T) {
	groups, err := parseGroups(json.RawMessage(`{"rack":{"agents":8}}`), "repos.json")
	if err != nil || !reflect.DeepEqual(groups, map[string]int{"rack": 8}) {
		t.Fatalf("groups %v, %v", groups, err)
	}
	local, err := parseLocal(json.RawMessage(`{"limits":{"agents":2,"min_free_mb":0,"max_cpu_percent":100},"group":"rack","tags":["gpu"]}`), "repos.json", groups)
	want := machinePlacement{hostLimits{2, 0, defaultHostLimits.MinFreeDiskMB, 100}, "rack", []string{"gpu"}}
	if err != nil || !reflect.DeepEqual(local, want) {
		t.Fatalf("local %+v, %v", local, err)
	}
	if local, err = parseLocal(nil, "repos.json", nil); err != nil || local.Limits != (hostLimits{32, 4096, defaultHostLimits.MinFreeDiskMB, 80}) {
		t.Fatalf("defaults %+v, %v", local, err)
	}
	if limits, err := parseLimits(json.RawMessage(`{"agents":3}`), "m"); err != nil || limits != (hostLimits{3, 4096, defaultHostLimits.MinFreeDiskMB, 80}) {
		t.Fatalf("one limit set: %+v, %v", limits, err)
	}
	for input, want := range map[string]string{"": "when_full", `"remote_first"`: "remote_first", `"on_request"`: "on_request"} {
		var raw json.RawMessage
		if input != "" {
			raw = json.RawMessage(input)
		}
		if mode, err := parseOffload(raw, "repos.json"); err != nil || mode != want {
			t.Errorf("offload %s: %q, %v", input, mode, err)
		}
	}
}

func TestTheLocalMachineHasNoDiskLimit(t *testing.T) {
	for _, limit := range []string{"1", "10240"} {
		if _, err := parseLocal(json.RawMessage(`{"limits":{"min_free_disk_mb":`+limit+`}}`), "repos.json", nil); err == nil || !strings.Contains(err.Error(), "for SSH omp hosts only") {
			t.Errorf("%s: %v", limit, err)
		}
	}
}

func TestPlacementConfigRefusesBadValues(t *testing.T) {
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", "/cfg/machines.json")
	// load reads repos.json with these entries, and one machine of machines.json.
	load := func(t *testing.T, entries map[string]any, target remoteMachine) (string, error) {
		file := writePrivateRepos(t, entries)
		_, err := loadPlacementConfig(map[string]remoteMachine{"win": target}, func(string) bool { return true })
		return file, err
	}
	rack := map[string]any{"groups": json.RawMessage(`{"rack":{"agents":1}}`)}
	machine := func(set func(*remoteMachine, json.RawMessage)) func(*testing.T, string) (string, error) {
		return func(t *testing.T, raw string) (string, error) {
			var target remoteMachine
			set(&target, json.RawMessage(raw))
			_, err := load(t, rack, target)
			return `/cfg/machines.json: "win": `, err
		}
	}
	limits := machine(func(m *remoteMachine, raw json.RawMessage) { m.Limits = raw })
	group := machine(func(m *remoteMachine, raw json.RawMessage) { m.Group = raw })
	tags := machine(func(m *remoteMachine, raw json.RawMessage) { m.Tags = raw })
	entry := func(key string) func(*testing.T, string) (string, error) {
		return func(t *testing.T, raw string) (string, error) {
			file, err := load(t, map[string]any{key: json.RawMessage(raw)}, remoteMachine{})
			return file + ": ", err
		}
	}
	groups, local := entry("groups"), entry("local")
	offload := func(t *testing.T, raw string) (string, error) {
		file := writePrivateRepos(t, map[string]any{"/r": map[string]any{"offload": json.RawMessage(raw)}})
		_, err := privateEntry(file, "/r")
		return file + `: "/r": `, err
	}
	for _, tc := range []struct {
		load      func(*testing.T, string) (string, error)
		raw, want string
	}{
		{limits, `7`, `"limits" must be a JSON object`},
		{limits, `null`, `"limits" must be a JSON object`},
		{limits, `{"agent":1}`, `"limits": unknown key "agent"`},
		{limits, `{"agents":0}`, `"limits": "agents" must be a whole number of at least 1`},
		{limits, `{"agents":1.5}`, `"limits": "agents" must be a whole number of at least 1`},
		{limits, `{"min_free_mb":-1}`, `"limits": "min_free_mb" must be a whole number of at least 0`},
		{limits, `{"min_free_disk_mb":-1}`, `"limits": "min_free_disk_mb" must be a whole number of at least 0`},
		{limits, `{"max_cpu_percent":0}`, `"limits": "max_cpu_percent" must be a number above 0 and at most 100`},
		{limits, `{"max_cpu_percent":101}`, `"limits": "max_cpu_percent" must be a number above 0 and at most 100`},
		{limits, `{"max_cpu_percent":"80"}`, `"limits": "max_cpu_percent" must be a number above 0 and at most 100`},
		{groups, `[]`, `"groups" must be a JSON object`},
		{groups, `{"":{"agents":1}}`, `"groups": "": a group needs a name`},
		{groups, `{"rack":{}}`, `"groups": "rack": "agents" must be a whole number of at least 1`},
		{groups, `{"rack":{"agents":1,"tags":[]}}`, `"groups": "rack": unknown key "tags"`},
		{group, `1`, `"group" must be the name of a group`},
		{group, `"rak"`, `"group" names "rak", which "groups" in `},
		{tags, `"gpu"`, `"tags" must be a list of non-empty strings`},
		{tags, `["gpu",""]`, `"tags" must be a list of non-empty strings`},
		{local, `{"agents":1}`, `"local": unknown key "agents"`},
		{local, `{"limits":{"agents":0}}`, `"local": "limits": "agents" must be`},
		{local, `{"group":"rack"}`, `"local": "group" names "rack"`},
		{local, `{"tags":1}`, `"local": "tags" must be`},
		{offload, `"always"`, `"offload" must be "when_full", "remote_first" or "on_request"`},
		{offload, `true`, `"offload" must be`},
	} {
		if where, err := tc.load(t, tc.raw); err == nil || !strings.Contains(err.Error(), where+tc.want) {
			t.Errorf("%s: %v, want %q", tc.raw, err, where+tc.want)
		}
	}
}
