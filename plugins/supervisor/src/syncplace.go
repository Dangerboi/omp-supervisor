package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// autoMachine asks the hub to choose the SSH host of a synced job.
const autoMachine = "auto"

var (
	// placementProbeLimit bounds all a choice asks of one host; a host behind a proxy gets its
	// connect time on top.
	placementProbeLimit  = 30 * time.Second
	placementSampleEvery = 10 * time.Second
	placementSampleFor   = 10 * time.Minute
	hostToolsTTL         = 10 * time.Minute
)

// toolName is a need the host can be asked to look up on its PATH.
var toolName = regexp.MustCompile(`^[A-Za-z0-9_+][A-Za-z0-9_.+-]{0,63}$`)

// placer is what choosing hosts keeps in memory.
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

func (s *JobStore) stopPlacement() {
	p := s.placing()
	p.mu.Lock()
	p.stop()
	p.mu.Unlock()
	p.wg.Wait()
}

// runningAgents counts every job with its running subagents. A job that has ended is listed with
// none, which ends the reservation that became it.
func (s *JobStore) runningAgents() runningAgents {
	s.mu.RLock()
	defer s.mu.RUnlock()
	agents := runningAgents{}
	for id, j := range s.jobs {
		j.mu.RLock()
		machine, n := j.Machine, 0
		if j.Status == "running" {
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

// placeableHost reports a configured machine that a synced job could run on.
func placeableHost(alias string, target remoteMachine) bool {
	return alias != localMachineName() && alias != autoMachine && (target.Kind == "" || target.Kind == "omp")
}

// seenBy returns which of the configured machines the caller may use. Placing answers as if the
// others were not configured.
func seenBy(caller callerIdentity, targets map[string]remoteMachine) (func(string) bool, error) {
	policy, err := loadAccessPolicy()
	if err != nil {
		return nil, err
	}
	caller = policy.resolve(caller)
	return func(alias string) bool {
		target, ok := targets[alias]
		return ok && machineAccessError(policy, caller, alias, target.Policy) == nil
	}, nil
}

// addPlacement adds how the job's host was chosen, without the hosts that caller may not see.
func (j *Job) addPlacement(out map[string]any, caller callerIdentity) {
	j.mu.RLock()
	var chosen *placement
	if j.Sync != nil {
		chosen = j.Sync.Placement
	}
	j.mu.RUnlock()
	if chosen == nil {
		return
	}
	targets, err := loadRemoteMachines()
	if err != nil {
		return
	}
	visible, err := seenBy(caller, targets)
	if err != nil || !visible(chosen.Machine) {
		return
	}
	shown := *chosen
	shown.LeftOut = slices.DeleteFunc(slices.Clone(chosen.LeftOut), func(host leftOutHost) bool { return !visible(host.Machine) })
	out["placement"] = shown
}

type placementConfig struct {
	groups agentGroups
	// machines has every SSH omp host and this machine.
	machines map[string]machinePlacement
	// set says that something about placing is configured.
	set bool
}

// A mistake in the entry of a host that visible does not report is passed over, since naming it
// would show the host. Its agents still count toward its group.
func loadPlacementConfig(targets map[string]remoteMachine, visible func(string) bool) (placementConfig, error) {
	cfg := placementConfig{groups: agentGroups{of: map[string]string{}}, machines: map[string]machinePlacement{}}
	file := reposFile()
	entries, err := privateEntries(file)
	if err != nil {
		return cfg, err
	}
	cfg.set = entries["groups"] != nil || entries["local"] != nil
	if cfg.groups.limits, err = parseGroups(entries["groups"], file); err != nil {
		return cfg, err
	}
	local, err := parseLocal(entries["local"], file, cfg.groups.limits)
	if err != nil {
		return cfg, err
	}
	cfg.machines[localMachineName()] = local
	machinesFile, err := remoteMachinesFile()
	if err != nil {
		return cfg, err
	}
	for _, alias := range slices.Sorted(maps.Keys(targets)) {
		target := targets[alias]
		if !placeableHost(alias, target) {
			continue
		}
		if !visible(alias) {
			if group, err := parseGroup(target.Group, "", cfg.groups.limits); err == nil && group != "" {
				cfg.groups.of[alias] = group
			}
			continue
		}
		cfg.set = cfg.set || target.Limits != nil || target.Group != nil || target.Tags != nil
		where := machinesFile + ": " + strconv.Quote(alias)
		var host machinePlacement
		if host.Limits, err = parseLimits(target.Limits, where); err != nil {
			return cfg, err
		}
		if host.Group, err = parseGroup(target.Group, where, cfg.groups.limits); err != nil {
			return cfg, err
		}
		if host.Tags, err = parseTags(target.Tags, where); err != nil {
			return cfg, err
		}
		cfg.machines[alias] = host
	}
	for machine, host := range cfg.machines {
		if host.Group != "" {
			cfg.groups.of[machine] = host.Group
		}
	}
	return cfg, nil
}

// placedLaunch is a launch whose host has been chosen, with what startSyncJob takes over.
type placedLaunch struct {
	ctx            context.Context
	cancel         context.CancelFunc
	jobID, machine string
	hello          *hostHello
	snap           *repoSnapshot
	chosen         placement
	slot           *reservation
}

// done frees what the launch still holds. A job it started is counted by now.
func (p *placedLaunch) done() {
	p.slot.release()
	p.snap.discard()
	p.cancel()
}

// placementAsk is what every candidate is asked about.
type placementAsk struct {
	spec      jobSpec
	tools     []string
	repoKey   string
	hubRoles  map[string]string
	hubServes func() map[string]bool
}

// placeSyncJob chooses the host of a synced job and reserves its place there.
func (s *JobStore) placeSyncJob(spec jobSpec) (_ *placedLaunch, err error) {
	switch {
	case spec.Sync == nil:
		return nil, fmt.Errorf(`machine "auto" chooses the host of a synced job; add sync, or name a machine`)
	case spec.Continue || normalizeSessionID(spec.SessionID) != "":
		return nil, fmt.Errorf(`machine "auto" starts a new job, and a session stays on its host; name that machine, or drop session_id and continue`)
	case strings.TrimSpace(spec.CWD) == "":
		return nil, fmt.Errorf("sync needs cwd: the folder on the Supervisor host of the repository to copy")
	}
	if err := checkSyncAccess(spec.Caller); err != nil {
		return nil, err
	}
	cwd, err := resolveJobCwd(spec.CWD)
	if err != nil {
		return nil, err
	}
	// The choice and the launch that follows share the launch's one limit.
	ctx, cancel := context.WithTimeout(context.Background(), syncLaunchLimit)
	placed := &placedLaunch{ctx: ctx, cancel: cancel, jobID: generateJobID()}
	defer func() {
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			err = fmt.Errorf("the launch did not finish within %s, so nothing was started: %w", syncLaunchLimit, err)
		}
		if placed.snap != nil {
			placed.snap.discard()
		}
		cancel()
	}()
	commonDir, err := repoCommonDir(ctx, cwd)
	if err != nil {
		return nil, err
	}
	if err := repoEnabled(commonDir); err != nil {
		return nil, err
	}
	targets, err := loadRemoteMachines()
	if err != nil {
		return nil, err
	}
	visible, err := seenBy(spec.Caller, targets)
	if err != nil {
		return nil, err
	}
	config, err := loadPlacementConfig(targets, visible)
	if err != nil {
		return nil, err
	}
	// The hub goes on measuring every host, also those this caller does not see.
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
		return nil, fmt.Errorf(`machine "auto" needs an SSH omp host, and machines.json has none`)
	}
	if placed.snap, err = takeSnapshot(ctx, cwd, placed.jobID, spec.Sync.From == "commit"); err != nil {
		return nil, err
	}
	// Needs do not depend on the platform, which no host is chosen for yet.
	repo, err := loadRepoConfig(ctx, placed.snap, "")
	if err != nil {
		return nil, err
	}
	needs := slices.Concat(repo.Needs, spec.Sync.Needs)
	hub, err := hubID()
	if err != nil {
		return nil, fmt.Errorf("cannot read this hub's id: %w", err)
	}
	ask := placementAsk{
		spec:     spec,
		repoKey:  syncRepoKey(hub, placed.snap.CommonDir),
		hubRoles: hubModels(ctx, false).Roles,
		hubServes: sync.OnceValue(func() map[string]bool {
			served := map[string]bool{}
			for _, model := range hubModels(ctx, true).Catalog {
				served[model.Selector] = true
			}
			return served
		}),
	}
	for _, need := range needs {
		if !slices.Contains(osNeeds, need) && toolName.MatchString(need) && !slices.Contains(ask.tools, need) {
			ask.tools = append(ask.tools, need)
		}
	}
	slices.Sort(ask.tools)

	p := s.placing()
	aliases := slices.Sorted(maps.Keys(hosts))
	candidates := make([]hostCandidate, len(aliases))
	hellos := make([]*hostHello, len(aliases))
	var probes sync.WaitGroup
	for i, alias := range aliases {
		host := config.machines[alias]
		candidates[i] = hostCandidate{Machine: alias, Platform: canonicalPlatform(hosts[alias].Platform), Tags: host.Tags, Limits: host.Limits}
		probes.Add(1)
		go func() {
			defer probes.Done()
			hellos[i] = p.probe(ctx, ask, hosts[alias], &candidates[i])
			candidates[i].History = p.loads.of(alias)
		}()
	}
	probes.Wait()
	p.sample(all)

	placed.chosen, placed.slot = p.slots.reserve(ctx, placementRequest{Needs: needs}, candidates, config.groups, s.runningAgents, time.Now())
	if placed.slot == nil {
		reasons := make([]string, len(placed.chosen.LeftOut))
		for i, host := range placed.chosen.LeftOut {
			reasons[i] = host.Machine + ": " + host.Reason
		}
		return nil, fmt.Errorf("no host fits this job, so nothing was started. %s", strings.Join(reasons, "; "))
	}
	placed.machine = placed.chosen.Machine
	placed.hello = hellos[slices.Index(aliases, placed.machine)]
	return placed, nil
}

// launchRefusal says why policy keeps this launch off the host, without asking the host. It also
// returns what the model check needs.
func launchRefusal(spec jobSpec, alias string, target *remoteMachine) (string, modelWanted) {
	spec.Machine = alias
	raw := strings.TrimSpace(spec.RawModel)
	model, _, _ := parseModelAndThinking(raw, spec.Thinking)
	if raw == "" || raw == defaultModelSelector {
		raw, model = defaultModelSelector, ""
	}
	want := modelWanted{Raw: raw, Model: model}
	grant, err := authorizeOmpLaunch(spec, target, raw)
	if err == nil {
		_, err = spawnOptions(spec.Options, nil, alias)
	}
	if agent := spec.Sync.agent; err == nil && agent != nil {
		_, err = agentTools(agent.Name, grant.Tools, agent.Tools, len(agent.Spawns) == 0)
	}
	if err != nil {
		return err.Error(), want
	}
	want.Rules = slices.Concat(spec.InheritedModelRules, grant.ModelRules)
	return "", want
}

// probe fills in what c cannot know without the host, and returns the host's hello.
func (p *placer) probe(ctx context.Context, ask placementAsk, target *remoteMachine, c *hostCandidate) *hostHello {
	if err := validateRemoteCommand(target); err != nil || target.Home == "" {
		c.Unusable = "its entry in machines.json is not usable"
		return nil
	}
	refused, want := launchRefusal(ask.spec, c.Machine, target)
	if refused != "" {
		c.Refused = refused
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, probeLimit(target))
	defer cancel()
	hello, err := p.hello(ctx, c.Machine, target, ask.tools)
	if err != nil {
		var refusal *hostError
		if errors.As(err, &refusal) && refusal.Code == "old_launcher" {
			c.Unusable = refusal.Message
		} else {
			c.Unreachable = hostText(err.Error())
		}
		return nil
	}
	c.Platform, c.Tools = hello.Platform, hello.Tools
	if !slices.Contains(hello.Features, "host_load") || ask.spec.Sync.agent != nil && !slices.Contains(hello.Features, "agent") {
		c.Unusable = fmt.Sprintf("its launcher is too old. Update it on the hub host with `%s`", targetAddCommand(c.Machine, target))
		return hello
	}
	want.Destination = policyForMachine(c.Machine, target)
	if want.Destination != nil && want.Model != "" && !isModelRoleSelector(want.Raw) {
		want.Model = want.Destination.route(want.Model)
	}
	if _, err := checkLaunchPolicy(c.Machine, target, want.Raw, ask.spec.Thinking); err != nil {
		c.Refused = err.Error()
		return hello
	}

	var calls sync.WaitGroup
	var loadErr, modelErr error
	calls.Add(3)
	go func() {
		defer calls.Done()
		var load hostLoad
		if load, loadErr = hostLoadOf(ctx, target); loadErr == nil {
			p.loads.record(c.Machine, load)
		}
	}()
	go func() {
		defer calls.Done()
		// Only a preference: a host that cannot say is taken to hold nothing.
		commits, err := hostHave(ctx, target, ask.repoKey)
		c.HasRepo = err == nil && len(commits) > 0
	}()
	go func() {
		defer calls.Done()
		c.NoModel, modelErr = hostModelRefusal(ctx, target, want, ask.hubRoles, ask.hubServes)
	}()
	calls.Wait()
	if err := errors.Join(loadErr, modelErr); err != nil {
		c.Unreachable = hostText(err.Error())
	}
	return hello
}

func probeLimit(target *remoteMachine) time.Duration {
	if target.ProxyCommand != "" || target.FactoryComputer != "" {
		return placementProbeLimit + 80*time.Second
	}
	return placementProbeLimit
}

// hello keeps a host's answer, with the tools found on its PATH, for hostToolsTTL.
func (p *placer) hello(ctx context.Context, alias string, target *remoteMachine, tools []string) (*hostHello, error) {
	key := strings.Join([]string{alias, target.SSHHost, target.Command}, "\x00")
	p.mu.Lock()
	known := p.hellos[key]
	p.mu.Unlock()
	if known.hello != nil && time.Since(known.at) < hostToolsTTL && !slices.ContainsFunc(tools, func(tool string) bool { return !slices.Contains(known.asked, tool) }) {
		return known.hello, nil
	}
	hello, err := probeHost(ctx, alias, target, tools...)
	if err != nil {
		return nil, err
	}
	// An old launcher may be updated any moment, so its answer is not kept.
	if slices.Contains(hello.Features, "host_load") {
		p.mu.Lock()
		p.hellos[key] = knownHello{hello, tools, time.Now()}
		p.mu.Unlock()
	}
	return hello, nil
}

func hostLoadOf(ctx context.Context, target *remoteMachine) (hostLoad, error) {
	const op = "host_load"
	var load hostLoad
	err := hostCall(ctx, target, op, map[string]string{"op": op}, nil, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &load, func() bool { return load.MemTotalMB > 0 })
	})
	return load, err
}

// sample goes on measuring the hosts and this machine for placementSampleFor, so that a busy CPU
// shows as more than one reading.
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

// sampleOneLocked measures one machine, unless its last measurement is still running.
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

// hostState is one row of the host table of the machines list.
type hostState struct {
	Agents     int      `json:"agents"`
	AgentLimit int      `json:"agent_limit"`
	Group      string   `json:"group,omitempty"`
	GroupLimit int      `json:"group_limit,omitempty"`
	Tags       []string `json:"tags,omitempty"`
	// The last measurement, while the hub is measuring.
	MemAvailableMB *int     `json:"mem_available_mb,omitempty"`
	CPUPercent     *float64 `json:"cpu_percent,omitempty"`
	Full           string   `json:"full,omitempty"`
}

// describeHosts adds the host table, once placing is configured or has been used.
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
	counts := map[string]int{}
	for machine, holders := range s.runningAgents() {
		for _, n := range holders {
			counts[machine] += n
		}
	}
	now := time.Now()
	for i := range views {
		host, ok := config.machines[views[i].ID]
		if !ok {
			continue
		}
		c := hostCandidate{Machine: views[i].ID, Limits: host.Limits, History: p.loads.of(views[i].ID)}
		state := &hostState{Agents: counts[c.Machine], AgentLimit: host.Limits.Agents, Group: host.Group, GroupLimit: config.groups.limits[host.Group], Tags: host.Tags}
		if load, ok := c.History.latest(now); ok {
			state.MemAvailableMB, state.CPUPercent = &load.MemAvailableMB, &load.CPUPercent
		}
		state.Full = strings.TrimPrefix(c.leftOut(placementRequest{}, counts, config.groups, now), "full: ")
		views[i].Placement = state
	}
	return nil
}
