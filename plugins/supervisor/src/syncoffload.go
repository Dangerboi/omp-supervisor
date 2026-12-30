package main

import (
	"context"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

var (
	// The plugin waits 3 s for place, whatever the hosts do.
	placeLimit = 2800 * time.Millisecond
	// A reserved place that no launch took is free again after this.
	placeSlotLife = 90 * time.Second
)

// spawnAsk is one spawn of a task call.
type spawnAsk struct {
	model, thinking string
}

type spawnPlace struct {
	// Machine is "" for a spawn that stays on this machine.
	Machine string `json:"machine"`
	Slot    string `json:"slot,omitempty"`
}

type placeAsk struct {
	caller  callerIdentity
	cwd     string
	session string
	// running is the number of subagents the asking session has on this machine.
	running int
	spawns  []spawnAsk
}

type placeAnswer struct {
	Spawns []spawnPlace `json:"spawns"`
	// Reason says why every spawn stays here, when the hosts were not the question.
	Reason string `json:"reason,omitempty"`
}

func handlePlace(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := request.GetArguments()
	ask := placeAsk{caller: callerFrom(ctx), cwd: getStringArg(args, "cwd", ""), session: getStringArg(args, "caller_root_session_id", "")}
	if n, ok := args["running"].(float64); ok && n > 0 && n < 1000 {
		ask.running = int(n)
	}
	list, _ := args["spawns"].([]any)
	if len(list) == 0 || len(list) > 100 || ask.cwd == "" {
		return mcp.NewToolResultError("place takes cwd and 1 to 100 spawns"), nil
	}
	for _, item := range list {
		spawn, ok := item.(map[string]any)
		if !ok {
			return mcp.NewToolResultError("each spawn is an object"), nil
		}
		ask.spawns = append(ask.spawns, spawnAsk{model: getStringArg(spawn, "model", ""), thinking: getStringArg(spawn, "thinking", "")})
	}
	ctx, cancel := context.WithTimeout(ctx, placeLimit)
	defer cancel()
	answer, err := globalStore.placeSpawns(ctx, ask)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	return jsonToolResult(map[string]any{"spawns": answer.Spawns, "reason": answer.Reason})
}

// placeSpawns says for each spawn whether it stays on this machine or takes a reserved place on a
// host. Hosts are only asked when at least one spawn may leave.
func (s *JobStore) placeSpawns(ctx context.Context, ask placeAsk) (placeAnswer, error) {
	answer := placeAnswer{Spawns: make([]spawnPlace, len(ask.spawns))}
	stay := func(format string, args ...any) (placeAnswer, error) {
		answer.Reason = fmt.Sprintf(format, args...)
		return answer, nil
	}
	if err := checkSyncAccess(ask.caller); err != nil {
		return answer, err
	}
	cwd, err := resolveJobCwd(ask.cwd)
	if err != nil {
		return answer, err
	}
	commonDir, err := repoCommonDir(ctx, cwd)
	if err != nil {
		return answer, err
	}
	private, err := enabledEntry(commonDir)
	if err != nil {
		return answer, err
	}
	mode := offloadWhenFull
	if private.offload != "" {
		mode = private.offload
	}
	switch {
	case mode == offloadOnRequest:
		return stay(`"offload" is "on_request"`)
	case private.land != nil && *private.land == "branch":
		return stay(`"land" is "branch", so no work may reach the folder`)
	}
	targets, err := loadRemoteMachines()
	if err != nil {
		return answer, err
	}
	visible, err := seenBy(ask.caller, targets)
	if err != nil {
		return answer, err
	}
	config, err := loadPlacementConfig(targets, visible)
	if err != nil {
		return answer, err
	}
	p := s.placing()
	here := localMachineName()
	var moving []int
	if mode == offloadRemoteFirst {
		for i := range ask.spawns {
			moving = append(moving, i)
		}
	} else {
		local := hostCandidate{Machine: here, Limits: config.machines[here].Limits, History: p.loads.of(here)}
		if _, ok := local.History.latest(time.Now()); !ok {
			if load, err := measureLocalLoad(ctx); err == nil {
				p.loads.record(here, load)
				local.History = p.loads.of(here)
			}
		}
		agents := s.runningAgents()
		// The asking session's own count is newer than the one of its heartbeat.
		if ask.session != "" {
			delete(agents[here], heartbeatHolder+ask.session)
		}
		used := map[string]int{}
		for machine, holders := range agents {
			for _, n := range holders {
				used[machine] += n
			}
		}
		used[here] += ask.running
		for i := range ask.spawns {
			if local.leftOut(placementRequest{}, used, config.groups, time.Now()) == "" {
				used[here]++
				continue
			}
			moving = append(moving, i)
		}
	}
	if len(moving) == 0 {
		return answer, nil
	}
	hosts, all := map[string]*remoteMachine{}, map[string]*remoteMachine{}
	for alias, target := range targets {
		if !placeableHost(alias, target) {
			continue
		}
		all[alias] = &target
		if visible(alias) {
			hosts[alias] = &target
		}
	}
	if len(hosts) == 0 {
		return stay("machines.json has no SSH omp host")
	}
	needs, commonRoot, err := placeNeeds(ctx, cwd, commonDir, private)
	if err != nil {
		return answer, err
	}
	hub, err := hubID()
	if err != nil {
		return answer, fmt.Errorf("cannot read this hub's id: %w", err)
	}
	first := ask.spawns[moving[0]]
	spec := jobSpec{Caller: ask.caller, CWD: commonRoot, RootSessionID: ask.session, RawModel: first.model, Thinking: first.thinking,
		HostDown: hostDownSkip, Sync: &syncSpec{}}
	aliases := slices.Sorted(maps.Keys(hosts))
	// The probes outlive this answer, so that what they learn is there for the next call.
	var candidates []hostCandidate
	done := make(chan struct{})
	p.mu.Lock()
	if p.ctx.Err() != nil {
		p.mu.Unlock()
		return stay("the Supervisor is stopping")
	}
	p.wg.Add(1)
	p.mu.Unlock()
	go func() {
		defer p.wg.Done()
		defer close(done)
		probing, cancel := context.WithTimeout(p.ctx, placementProbeLimit)
		defer cancel()
		candidates, _ = p.probeAll(probing, s.placementAsk(probing, spec, needs, syncRepoKey(hub, commonDir)), config, aliases, targets)
	}()
	p.sample(all)
	select {
	case <-done:
	case <-ctx.Done():
		return stay("the hosts did not answer in time")
	}
	for _, i := range moving {
		slot, cancel := context.WithTimeout(context.Background(), placeSlotLife)
		chosen, reserved := p.slots.reserve(slot, placementRequest{Needs: needs}, candidates, config.groups, s.runningAgents, time.Now())
		if reserved == nil {
			cancel()
			log.Printf("place: no host takes a spawn: %v", noHostFits(chosen))
			continue
		}
		answer.Spawns[i] = spawnPlace{Machine: chosen.Machine, Slot: p.offer(reserved, cancel)}
	}
	return answer, nil
}

// placeNeeds is what a host must have for this repository, read from the files of HEAD.
func placeNeeds(ctx context.Context, cwd, commonDir string, private *configKeys) ([]string, string, error) {
	root, err := gitOutput(ctx, cwd, nil, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, "", err
	}
	head, err := gitCommit(ctx, root, "HEAD")
	if err != nil || head == "" {
		return private.needs, root, err
	}
	repo, err := loadRepoConfig(ctx, &repoSnapshot{Root: root, CommonDir: commonDir, Base: head}, "")
	if err != nil {
		return nil, "", err
	}
	return repo.Needs, root, nil
}

type offeredSlot struct {
	r      *reservation
	cancel context.CancelFunc
}

// offer keeps a reservation for the launch that names it.
func (p *placer) offer(r *reservation, cancel context.CancelFunc) string {
	id := newLaunchID()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.offered == nil {
		p.offered = map[string]offeredSlot{}
	}
	for old, slot := range p.offered {
		if slot.r.ctx.Err() != nil {
			delete(p.offered, old)
		}
	}
	p.offered[id] = offeredSlot{r, cancel}
	return id
}

// takeSlot gives the launch on machine the place that place reserved for it, or nil.
func (s *JobStore) takeSlot(id, machine string) *reservation {
	if id == "" {
		return nil
	}
	p := s.placing()
	p.mu.Lock()
	slot, ok := p.offered[id]
	delete(p.offered, id)
	p.mu.Unlock()
	if !ok {
		return nil
	}
	defer slot.cancel()
	if slot.r.machine != machine {
		slot.r.release()
		return nil
	}
	slot.r.keep()
	return slot.r
}

// heartbeatHolder marks the agents a registered session reports, among those that hold a place.
const heartbeatHolder = "session:"

// reportedSubagents are the subagents that registered sessions of this machine say they run.
func reportedSubagents() map[string]int {
	out := map[string]int{}
	if globalAgents == nil {
		return out
	}
	host, err := os.Hostname()
	if err != nil {
		return out
	}
	now := time.Now()
	for _, ag := range globalAgents.list() {
		if ag.Subagents > 0 && ag.Host != nil && strings.EqualFold(ag.Host.Hostname, host) && ag.status(now) == "live" {
			out[heartbeatHolder+ag.SessionID] += ag.Subagents
		}
	}
	return out
}
