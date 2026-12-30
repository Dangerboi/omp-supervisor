package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

var (
	// The plugin waits 3 s for the first answer of place, and 10 s once it asks the hosts.
	placeLimit    = 2800 * time.Millisecond
	placeAskLimit = 9500 * time.Millisecond
	// A reserved place that no launch took is free again after this.
	placeSlotLife = 90 * time.Second
)

// The plugin's key for a moved spawn begins with offloadKeyPrefix.
const (
	offloadKeyPrefix = "offload:"
	offloadKeyKept   = 24 * time.Hour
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
	// askHosts says the caller waits long enough for the hosts to be asked.
	askHosts bool
}

type placeAnswer struct {
	Spawns []spawnPlace `json:"spawns"`
	// AskHosts says that a spawn may leave, so the call is to be made again with ask_hosts.
	AskHosts bool `json:"ask_hosts,omitempty"`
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
	ask.askHosts, _ = args["ask_hosts"].(bool)
	limit := placeLimit
	if ask.askHosts {
		limit = placeAskLimit
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	answer, err := globalStore.placeSpawns(ctx, ask)
	if err != nil {
		return toolError(ctx, err), nil
	}
	return jsonToolResult(ctx, answer)
}

// placeSpawns says for each spawn whether it stays on this machine or takes a reserved place on a
// host. Hosts are only asked when at least one spawn may leave, and the caller said it waits.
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
	if mode == offloadOnRequest {
		return stay(`"offload" is "on_request"`)
	}
	// The plugin asks for every task here, so a repository whose config keeps work away answers
	// before any host or load is asked. A config that cannot be read is told only when it matters.
	const landsOnBranch = `"land" is "branch", so no work may reach the folder`
	if private.keepsFromLanding() {
		return stay(landsOnBranch)
	}
	repo, commonRoot, repoErr := placeConfig(ctx, cwd, commonDir, private)
	if repoErr == nil && repo.Land == landBranch {
		return stay(landsOnBranch)
	}
	pool, err := loadHostPool(ask.caller)
	if err != nil {
		return answer, err
	}
	config := pool.config
	p := s.placing()
	here := localMachineName()
	// Also for spawns that stay: CPU only counts once it has been measured for a while.
	p.sample(pool.all)
	var moving []int
	if mode == offloadRemoteFirst {
		for i := range ask.spawns {
			moving = append(moving, i)
		}
	} else {
		local := hostCandidate{Machine: here, Limits: config.machines[here].Limits, History: p.loads.of(here)}
		if !local.History.fresh(time.Now()) {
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
		used := agents.counts()
		used[here] += ask.running
		for i := range ask.spawns {
			if local.full(used, config.groups, time.Now()) == "" {
				used[here]++
				continue
			}
			moving = append(moving, i)
		}
	}
	if len(moving) == 0 {
		return answer, nil
	}
	if len(pool.hosts) == 0 {
		return stay("machines.json has no SSH omp host")
	}
	if repoErr != nil {
		return answer, repoErr
	}
	if !ask.askHosts {
		answer.AskHosts = true
		return answer, nil
	}
	needs := repo.Needs
	hub, err := hubID()
	if err != nil {
		return answer, fmt.Errorf("cannot read this hub's id: %w", err)
	}
	// The probes outlive this answer, so that what they learn is there for the next call.
	// Each spawn goes by its own model.
	candidates := map[spawnAsk][]hostCandidate{}
	for _, i := range moving {
		candidates[ask.spawns[i]] = nil
	}
	wanted := slices.Collect(maps.Keys(candidates))
	var broken error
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
		var models sync.WaitGroup
		var mu sync.Mutex
		for _, spawn := range wanted {
			models.Add(1)
			go func() {
				defer models.Done()
				spec := jobSpec{Caller: ask.caller, CWD: commonRoot, RootSessionID: ask.session, RawModel: spawn.model, Thinking: spawn.thinking,
					HostDown: hostDownSkip, Sync: &syncSpec{}}
				question := s.placementAsk(probing, spec, needs, syncRepoKey(hub, commonDir))
				question.cached = true
				found, _, err := p.probeAll(probing, question, pool)
				mu.Lock()
				candidates[spawn] = found
				broken = cmp.Or(broken, err)
				mu.Unlock()
			}()
		}
		models.Wait()
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return stay("the hosts did not answer in time")
	}
	if broken != nil {
		return answer, broken
	}
	for _, i := range moving {
		slot, cancel := context.WithTimeout(context.Background(), placeSlotLife)
		chosen, reserved := p.slots.reserve(slot, placementRequest{Needs: needs}, candidates[ask.spawns[i]], config.groups, s.runningAgents, time.Now())
		if reserved == nil {
			cancel()
			log.Printf("place: no host takes a spawn: %v", noHostFits(chosen))
			continue
		}
		answer.Spawns[i] = spawnPlace{Machine: chosen.Machine, Slot: p.offer(reserved, cancel)}
	}
	return answer, nil
}

// placeConfig is the repository's config as the files of HEAD and the private entry give it.
func placeConfig(ctx context.Context, cwd, commonDir string, private *configKeys) (*repoConfig, string, error) {
	root, err := gitOutput(ctx, cwd, nil, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, "", err
	}
	head, err := gitCommit(ctx, root, "HEAD")
	if err != nil || head == "" {
		return &repoConfig{Needs: private.needs}, root, err
	}
	repo, err := loadRepoSettings(ctx, &repoSnapshot{Root: root, CommonDir: commonDir, Base: head})
	return repo, root, err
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

// takeSlot gives job jobID on machine the place that place reserved for its launch, or nil.
func (s *JobStore) takeSlot(id, machine, jobID string) *reservation {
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
	slot.r.attach(jobID)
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
