package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const autoMachine = "auto"

const hostToolsTTL = 10 * time.Minute

var (
	placementProbeLimit  = 30 * time.Second
	placementSampleEvery = 10 * time.Second
	placementSampleFor   = 10 * time.Minute
)

// toolName is a need the host can be asked to look up on its PATH.
var toolName = regexp.MustCompile(`^[A-Za-z0-9_+][A-Za-z0-9_.+-]{0,63}$`)

type placer struct {
	slots reservations
	loads *loadHistories
	ctx   context.Context
	stop  context.CancelFunc
	wg    sync.WaitGroup

	mu       sync.Mutex
	hellos   map[string]knownHello
	sampled  map[string]*remoteMachine
	busy     map[string]bool
	offered  map[string]offeredSlot
	facts    map[string]hostFact
	starts   map[string]*hostStart
	until    time.Time
	sampling bool
}

type knownHello struct {
	hello *hostHello
	asked []string
	at    time.Time
}

func (s *JobStore) placing() *placer {
	s.placeOnce.Do(func() {
		ctx, stop := context.WithCancel(context.Background())
		s.place = &placer{loads: newLoadHistories(time.Now), ctx: ctx, stop: stop, hellos: map[string]knownHello{}, busy: map[string]bool{}}
	})
	return s.place
}

// runningAgents counts every job with its running subagents. A job that has ended is listed with
// none, which ends the reservation that became it.
func (s *JobStore) runningAgents() runningAgents {
	reported := reportedSubagents()
	s.mu.RLock()
	defer s.mu.RUnlock()
	agents := runningAgents{}
	if len(reported) > 0 {
		agents[localMachineName()] = reported
	}
	for id, j := range s.jobs {
		j.mu.RLock()
		// A held job takes no place, and is not listed: a place reserved for it stays until it starts.
		if j.phaseLocked() == syncWaiting && j.Status == "running" {
			j.mu.RUnlock()
			continue
		}
		machine, n := j.Machine, 0
		// A record can go on saying running for a process that ended under an earlier hub.
		if j.Status == "running" && j.aliveLocked() {
			n = 1
			for i := range j.Subagents {
				if r := &j.Subagents[i]; r.EndedAt == nil && r.Status != "" {
					n++
				}
			}
		}
		j.mu.RUnlock()
		if agents[machine] == nil {
			agents[machine] = map[string]int{}
		}
		agents[machine][id] = n
	}
	return agents
}

func placeableHost(alias string, target remoteMachine) bool {
	return alias != localMachineName() && alias != autoMachine && (target.Kind == "" || target.Kind == "omp")
}

// Hosts the caller may not see are left out.
func (j *Job) addHostAnswers(out map[string]any, view *hostView) {
	j.mu.RLock()
	var chosen *placement
	var waiting []string
	if j.Sync != nil {
		chosen = j.Sync.Placement
		if j.phaseLocked() == syncWaiting && j.Status == "running" {
			waiting = slices.Clone(j.Sync.Held.Hosts)
		}
	}
	j.mu.RUnlock()
	if chosen == nil && waiting == nil {
		return
	}
	targets, err := loadRemoteMachines()
	if err != nil {
		return
	}
	visible, err := seenBy(view.caller, targets)
	if err != nil {
		return
	}
	if shownSync, ok := out["sync"].(map[string]any); ok && waiting != nil {
		shownSync["waiting_for"] = slices.DeleteFunc(waiting, func(machine string) bool { return !visible(machine) })
	}
	if chosen == nil || !visible(chosen.Machine) {
		return
	}
	shown := *chosen
	shown.LeftOut = slices.DeleteFunc(slices.Clone(chosen.LeftOut), func(host leftOutHost) bool { return !visible(host.Machine) })
	for i, host := range shown.LeftOut {
		shown.LeftOut[i].Reason = view.text(hostNote{host.Machine, host.Reason})
	}
	out["placement"] = shown
}

func (j *Job) addHostDown(out map[string]any, view *hostView) {
	j.mu.RLock()
	down := j.hostDown
	if down == nil && j.phaseLocked() == syncWaiting && j.Status == "running" {
		down = j.Sync.Held.Down
	}
	j.mu.RUnlock()
	if len(down) == 0 {
		return
	}
	targets, err := loadRemoteMachines()
	if err != nil {
		return
	}
	visible, err := seenBy(view.caller, targets)
	if err != nil {
		return
	}
	shown := []hostDownInfo{}
	for _, host := range down {
		if visible(host.Machine) {
			host.Reason = view.text(hostNote{host.Machine, host.Reason})
			host.Via = slices.DeleteFunc(slices.Clone(host.Via), func(name string) bool {
				_, configured := targets[name]
				return configured && !visible(name)
			})
			for i, name := range host.Via {
				host.Via[i] = view.clean(name)
			}
			shown = append(shown, host)
		}
	}
	out["host_down"] = shown
}

type hostPool struct {
	// all also has the hosts the caller does not see, which the hub goes on measuring.
	all, hosts map[string]*remoteMachine
	aliases    []string
	config     placementConfig
}

func loadHostPool(caller callerIdentity) (hostPool, error) {
	pool := hostPool{all: map[string]*remoteMachine{}, hosts: map[string]*remoteMachine{}}
	targets, err := loadRemoteMachines()
	if err != nil {
		return pool, err
	}
	visible, err := seenBy(caller, targets)
	if err != nil {
		return pool, err
	}
	if pool.config, err = loadPlacementConfig(targets, visible); err != nil {
		return pool, err
	}
	for _, alias := range slices.Sorted(maps.Keys(targets)) {
		target := targets[alias]
		if !placeableHost(alias, target) {
			continue
		}
		pool.all[alias] = &target
		if visible(alias) {
			pool.hosts[alias] = &target
			pool.aliases = append(pool.aliases, alias)
		}
	}
	return pool, nil
}

type placementAsk struct {
	spec      jobSpec
	tools     []string
	repoKey   string
	hubRoles  map[string]string
	hubServes func() map[string]bool
	// agent says that the launcher must support agents.
	agent bool
	// cached takes what a host said a while ago, for an asker that cannot wait; a launch asks.
	cached  bool
	skipped func(string) bool
}

func (s *JobStore) placementAsk(ctx context.Context, spec jobSpec, needs []string, repoKey string) placementAsk {
	ask := placementAsk{
		spec:      spec,
		repoKey:   repoKey,
		agent:     spec.Sync.agent != nil,
		skipped:   func(string) bool { return false },
		hubRoles:  hubModels(ctx, false).Roles,
		hubServes: sync.OnceValue(func() map[string]bool { return hubServed(ctx) }),
	}
	if session := sessionKey(spec.Caller, spec.RootSessionID); session != "" && spec.canAnswer() {
		skips := s.skips()
		ask.skipped = func(machine string) bool { return skips.has(session, machine) }
	}
	for _, need := range needs {
		if !slices.Contains(osNeeds, need) && toolName.MatchString(need) && !slices.Contains(ask.tools, need) {
			ask.tools = append(ask.tools, need)
		}
	}
	slices.Sort(ask.tools)
	return ask
}

func (p *placer) probeAll(ctx context.Context, ask placementAsk, pool hostPool) ([]hostCandidate, []*hostHello, error) {
	candidates := make([]hostCandidate, len(pool.aliases))
	errs := make([]error, len(pool.aliases))
	hellos := make([]*hostHello, len(pool.aliases))
	var probes sync.WaitGroup
	for i, alias := range pool.aliases {
		probes.Add(1)
		go func() {
			defer probes.Done()
			candidates[i], hellos[i], errs[i] = p.probeOne(ctx, ask, pool, alias)
		}()
	}
	probes.Wait()
	return candidates, hellos, cmp.Or(errs...)
}

func (p *placer) probeOne(ctx context.Context, ask placementAsk, pool hostPool, alias string) (hostCandidate, *hostHello, error) {
	host, target := pool.config.machines[alias], *pool.hosts[alias]
	c := hostCandidate{Machine: alias, Platform: canonicalPlatform(target.Platform), Tags: host.Tags, Limits: host.Limits}
	hello, err := p.probe(ctx, ask, &target, &c)
	c.History = p.loads.of(alias)
	return c, hello, err
}

func (p *placer) couldMeet(c hostCandidate, target *remoteMachine, needs []string) bool {
	p.mu.Lock()
	known := p.hellos[helloKey(c.Machine, target)]
	p.mu.Unlock()
	if known.hello != nil {
		c.Platform, c.Tools = cmp.Or(c.Platform, known.hello.Platform), known.hello.Tools
	}
	for _, need := range needs {
		switch {
		case c.meets(need):
		case slices.Contains(osNeeds, need):
			if c.Platform != "" {
				return false
			}
		case !toolName.MatchString(need), known.hello != nil && slices.Contains(known.asked, need):
			return false
		}
	}
	return true
}

func (s *JobStore) placeSyncJob(spec jobSpec) (_ *preparedLaunch, err error) {
	release := spec.release
	switch {
	case spec.Sync == nil:
		return nil, fmt.Errorf(`machine "auto" chooses the host of a synced job; add sync, or name a machine`)
	case spec.Continue || normalizeSessionID(spec.SessionID) != "":
		return nil, fmt.Errorf(`machine "auto" starts a new job, and a session stays on its host; name that machine, or drop session_id and continue`)
	}
	var jobID string
	if release != nil {
		jobID = release.job.ID
	} else {
		jobID = generateJobID()
	}
	// The choice and the launch that follows share the launch's one limit.
	placed, err := openLaunch(spec, jobID)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = placed.late(err)
			placed.done()
		}
	}()
	ctx := placed.ctx
	pool, err := loadHostPool(spec.Caller)
	if err != nil {
		return nil, err
	}
	if len(pool.hosts) == 0 {
		return nil, fmt.Errorf(`machine "auto" needs an SSH omp host, and machines.json has none`)
	}
	if release == nil {
		if placed.snap, err = takeSnapshot(ctx, placed.cwd, placed.jobID, spec.Sync.From == "commit"); err != nil {
			return nil, err
		}
	}
	repo, err := loadRepoSettings(ctx, placed.snap)
	if err != nil {
		return nil, err
	}
	needs := slices.Concat(repo.Needs, spec.Sync.Needs)
	hub, err := hubID()
	if err != nil {
		return nil, fmt.Errorf("cannot read this hub's id: %w", err)
	}
	p := s.placing()
	ask := s.placementAsk(ctx, spec, needs, syncRepoKey(hub, placed.snap.CommonDir))
	asked := time.Now()
	candidates, hellos, err := p.probeAll(ctx, ask, pool)
	p.sample(pool.all)
	if err != nil {
		return nil, err
	}

	choose := func(among []hostCandidate) (placement, *reservation) {
		return p.slots.reserve(ctx, placementRequest{Needs: needs}, among, pool.config.groups, s.runningAgents, time.Now())
	}
	chosen, slot := choose(candidates)
	// Hosts that are off are started one after the other, and all of them share one limit: that of a single start, and a
	// little more, so that the first one ends by its own and can say what happened.
	startCtx, endStarts := context.WithTimeout(ctx, hostStartLimit+hostStartProbe)
	defer endStarts()
	tried := map[string]bool{}
	for i := 0; slot == nil && i < len(candidates) && startCtx.Err() == nil; i++ {
		c := &candidates[i]
		target := pool.hosts[c.Machine]
		// What it last said of its memory was before it went off.
		off := hostCandidate{Machine: c.Machine, Limits: c.Limits}
		if c.Unreachable == "" || !p.couldMeet(*c, target, needs) || off.full(s.runningAgents().counts(), pool.config.groups, time.Now()) != "" {
			continue
		}
		answers, why, err := s.wakeHost(startCtx, spec, c.Machine, target, asked)
		if err != nil {
			return nil, err
		}
		if why != "" {
			tried[c.Machine] = why != startUnfinished
			c.Unreachable = withWhy(c.Unreachable, why)
		}
		if answers {
			if *c, hellos[i], err = p.probeOne(ctx, ask, pool, c.Machine); err != nil {
				return nil, err
			}
		}
		if answers || why != "" {
			// The others were turned down by what they said before the start, which is no reason to take one now.
			again, got := choose(candidates[i : i+1])
			others := slices.DeleteFunc(chosen.LeftOut, func(host leftOutHost) bool { return host.Machine == c.Machine })
			again.LeftOut = append(others, again.LeftOut...)
			chosen, slot, placed.woken = again, got, got != nil
		}
	}
	placed.placement, placed.slot = &chosen, slot
	var could []string
	if spec.canAnswer() && release == nil {
		for i, c := range candidates {
			if c.Unreachable == "" {
				continue
			}
			target := pool.hosts[c.Machine]
			fits := p.couldMeet(candidates[i], target, needs)
			if target.Start != nil && !tried[c.Machine] && (slot != nil || !fits || spec.HostDown == hostDownSkip) {
				// A job that needs it starts it, so there is nothing to ask, and no reason to skip it.
				continue
			}
			placed.down = append(placed.down, s.noteHostDown(ctx, spec, c.Machine, c.Unreachable, target))
			if fits {
				could = append(could, c.Machine)
			}
		}
	}
	full := chosen.leftFor(leftFull)
	if placed.slot == nil && release != nil && (full || chosen.leftFor(leftUnreachable)) {
		// A host that is full or away takes the job later.
		return nil, errStillWaiting
	}
	if placed.slot == nil {
		// Held only for a job that no host could take even with room, but one that is away.
		if full {
			could = nil
		}
		if placed.held, err = heldOrRefused(spec, true, could, placed.down, noHostFits(chosen)); err != nil {
			return nil, err
		}
		placed.machine = could[0]
		return placed, nil
	}
	placed.machine = chosen.Machine
	placed.hello = hellos[slices.Index(pool.aliases, placed.machine)]
	return placed, nil
}

// launchPolicy is what policy grants a launch on target, without asking the host: the grant, whose tools
// are those of an agent definition, and what the model check needs.
func launchPolicy(spec jobSpec, target *remoteMachine) (want modelWanted, thinking string, grant launchGrant, err error) {
	want.Raw, want.Model, thinking = askedModel(spec.RawModel, spec.Thinking)
	if grant, err = authorizeOmpLaunch(spec, target, want.Raw); err != nil {
		return
	}
	if spec.Sync != nil && spec.Sync.agent != nil {
		agent := spec.Sync.agent
		grant.Tools, err = agentTools(agent.Name, grant.Tools, agent.Tools, len(agent.Spawns) == 0)
	}
	want.Rules = slices.Concat(spec.InheritedModelRules, grant.ModelRules)
	return
}

func (p *placer) probe(ctx context.Context, ask placementAsk, target *remoteMachine, c *hostCandidate) (*hostHello, error) {
	if err := validateRemoteCommand(target); err != nil || target.Home == "" {
		c.Unusable = "its entry in machines.json is not usable"
		return nil, nil
	}
	spec := ask.spec
	spec.Machine = c.Machine
	want, _, _, err := launchPolicy(spec, target)
	var config configError
	if errors.As(err, &config) {
		return nil, err
	}
	if err != nil {
		c.Refused = err.Error()
		return nil, nil
	}
	if c.Skipped = ask.skipped(c.Machine); c.Skipped {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, probeLimit(target))
	defer cancel()
	hello, fresh, err := p.hello(ctx, c.Machine, target, ask.tools)
	if err != nil {
		var refusal *hostError
		switch {
		case hostAway(err):
			c.Unreachable = hostText(err.Error())
		case errors.As(err, &refusal) && refusal.Code == "old_launcher":
			c.Unusable = refusal.Message
		default:
			c.Unusable = hostText(err.Error())
		}
		return nil, nil
	}
	c.Platform, c.Tools = hello.Platform, hello.Tools
	want.Destination = policyForMachine(c.Machine, target)
	if _, err := checkLaunchPolicy(c.Machine, target, want.Raw, ask.spec.Thinking); err != nil {
		c.Refused = err.Error()
		return hello, nil
	}

	var calls sync.WaitGroup
	var loadErr, haveErr, modelErr error
	calls.Add(3)
	key := helloKey(c.Machine, target)
	go func() {
		defer calls.Done()
		if ask.cached && p.loads.of(c.Machine).fresh(time.Now()) {
			return
		}
		var load hostLoad
		if load, loadErr = hostLoadOf(ctx, target); loadErr == nil {
			p.loads.record(c.Machine, load)
		}
	}()
	go func() {
		defer calls.Done()
		// Only a preference: a host that cannot say is taken to hold nothing.
		var commits []string
		commits, haveErr = cachedFact(p, ask.cached, "have\x00"+key+"\x00"+ask.repoKey, func() ([]string, error) { return hostHave(ctx, target, ask.repoKey) })
		c.HasRepo = haveErr == nil && len(commits) > 0
	}()
	go func() {
		defer calls.Done()
		access := func(ctx context.Context, models []string) ([]string, error) {
			return cachedFact(p, ask.cached, "access\x00"+key+"\x00"+strings.Join(models, "\x00"), func() ([]string, error) { return hostModelAccess(ctx, target, models) })
		}
		var fit modelFit
		fit, modelErr = fitModel(ctx, target, want, ask.hubRoles, ask.hubServes, access)
		c.NoModel = fit.refusalThere()
	}()
	calls.Wait()
	// Our own limit running out on one question says nothing about a host that answered another.
	answered := ctx.Err() != nil && (fresh || loadErr == nil || haveErr == nil)
	for _, err := range []error{loadErr, modelErr} {
		switch {
		case err == nil:
		case hostAway(err) && !answered:
			c.Unreachable = hostText(err.Error())
		case c.Unusable == "":
			c.Unusable = hostText(err.Error())
		}
	}
	return hello, nil
}

type hostFact struct {
	value any
	at    time.Time
}

func cachedFact[T any](p *placer, use bool, key string, ask func() (T, error)) (T, error) {
	p.mu.Lock()
	known, ok := p.facts[key]
	p.mu.Unlock()
	if use && ok && time.Since(known.at) < hostToolsTTL {
		return known.value.(T), nil
	}
	value, err := ask()
	if err == nil {
		p.mu.Lock()
		if p.facts == nil {
			p.facts = map[string]hostFact{}
		}
		p.facts[key] = hostFact{value, time.Now()}
		p.mu.Unlock()
	}
	return value, err
}

func hostAway(err error) bool {
	var unreachable *hostUnreachable
	return errors.As(err, &unreachable)
}

func probeLimit(target *remoteMachine) time.Duration {
	return placementProbeLimit + remoteConnectLimit(target) - remoteConnectLimit(&remoteMachine{})
}

func helloKey(alias string, target *remoteMachine) string {
	return strings.Join([]string{alias, target.SSHHost, target.Command}, "\x00")
}

// hello keeps a host's answer, with the tools found on its PATH, for hostToolsTTL. It reports
// whether the host was asked now.
func (p *placer) hello(ctx context.Context, alias string, target *remoteMachine, tools []string) (*hostHello, bool, error) {
	key := helloKey(alias, target)
	p.mu.Lock()
	known := p.hellos[key]
	p.mu.Unlock()
	if known.hello != nil && time.Since(known.at) < hostToolsTTL && !slices.ContainsFunc(tools, func(tool string) bool { return !slices.Contains(known.asked, tool) }) {
		return known.hello, false, nil
	}
	hello, err := probeHost(ctx, alias, target, tools...)
	if err != nil {
		return nil, false, err
	}
	p.mu.Lock()
	p.hellos[key] = knownHello{hello, tools, time.Now()}
	p.mu.Unlock()
	return hello, true, nil
}

func hostLoadOf(ctx context.Context, target *remoteMachine) (hostLoad, error) {
	const op = "host_load"
	var load hostLoad
	host, request := diskHost(target), map[string]any{"op": op}
	if skip := hungDisks.of(host, time.Now()); len(skip) > 0 {
		request["skip_disks"] = skip
	}
	err := hostCall(ctx, target, op, request, nil, func(line []byte, _ io.Reader) error {
		err := hostReply(op, line, &load, func() bool { return load.MemTotalMB > 0 })
		hungDisks.note(host, load.Hangs, time.Now())
		return err
	})
	return load, err
}

// A busy CPU only shows in more than one reading, so measuring goes on for placementSampleFor.
func (p *placer) sample(hosts map[string]*remoteMachine) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sampled, p.until = hosts, time.Now().Add(placementSampleFor)
	if p.sampling || p.ctx.Err() != nil {
		return
	}
	p.sampling = true
	p.wg.Add(1)
	go p.sampleLoop()
}

func (p *placer) sampleLoop() {
	defer p.wg.Done()
	tick := time.NewTicker(placementSampleEvery)
	defer tick.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-tick.C:
		}
		p.mu.Lock()
		if time.Now().After(p.until) {
			p.sampling = false
			p.mu.Unlock()
			return
		}
		p.sampleOneLocked(localMachineName(), placementProbeLimit, measureLocalLoad)
		for alias, target := range p.sampled {
			p.sampleOneLocked(alias, probeLimit(target), func(ctx context.Context) (hostLoad, error) { return hostLoadOf(ctx, target) })
		}
		p.mu.Unlock()
	}
}

func (p *placer) sampleOneLocked(machine string, limit time.Duration, measure func(context.Context) (hostLoad, error)) {
	if p.busy[machine] {
		return
	}
	p.busy[machine] = true
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ctx, cancel := context.WithTimeout(p.ctx, limit)
		defer cancel()
		if load, err := measure(ctx); err == nil {
			p.loads.record(machine, load)
		}
		p.mu.Lock()
		delete(p.busy, machine)
		p.mu.Unlock()
	}()
}

type hostState struct {
	Agents         int      `json:"agents"`
	AgentLimit     int      `json:"agent_limit"`
	Group          string   `json:"group,omitempty"`
	GroupLimit     int      `json:"group_limit,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	MemAvailableMB *int     `json:"mem_available_mb,omitempty"`
	CPUPercent     *float64 `json:"cpu_percent,omitempty"`
	DiskFreeMB     *int     `json:"disk_free_mb,omitempty"`
	Full           string   `json:"full,omitempty"`
}

func (s *JobStore) describeHosts(views []machineView) error {
	targets, err := loadRemoteMachines()
	if err != nil {
		return nil
	}
	config, err := loadPlacementConfig(targets, func(alias string) bool {
		return slices.ContainsFunc(views, func(view machineView) bool { return view.ID == alias })
	})
	if err != nil {
		return err
	}
	p := s.placing()
	p.mu.Lock()
	used := p.sampled != nil
	p.mu.Unlock()
	if !used && !config.set {
		return nil
	}
	counts := s.runningAgents().counts()
	now := time.Now()
	for i := range views {
		host, ok := config.machines[views[i].ID]
		if !ok {
			continue
		}
		c := hostCandidate{Machine: views[i].ID, Limits: host.Limits, History: p.loads.of(views[i].ID)}
		state := &hostState{Agents: counts[c.Machine], AgentLimit: host.Limits.Agents, Group: host.Group, GroupLimit: config.groups.limits[host.Group], Tags: host.Tags}
		if load, ok := c.History.latest(now); ok {
			state.MemAvailableMB, state.CPUPercent, state.DiskFreeMB = &load.MemAvailableMB, &load.CPUPercent, load.DiskFreeMB
		}
		state.Full = cmp.Or(c.full(counts, config.groups, now), c.diskTooFull(now))
		views[i].Placement = state
	}
	return nil
}
