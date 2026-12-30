package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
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
	offered  map[string]offeredSlot
	facts    map[string]hostFact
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

// addHostAnswers adds how the job's host was chosen, or which hosts it waits for, without the hosts
// that caller may not see.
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

// addHostDown adds the hosts that did not answer this launch.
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
	cfg, err := readPlacementConfig(targets, visible)
	return cfg, unreadable(err)
}

func readPlacementConfig(targets map[string]remoteMachine, visible func(string) bool) (placementConfig, error) {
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
			if visible(alias) && backendKind(target.Kind) && (target.Limits != nil || target.Group != nil || target.Tags != nil) {
				return cfg, fmt.Errorf("%s: %q: limits, group and tags are read for SSH omp hosts only", machinesFile, alias)
			}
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
	// down lists the hosts that did not answer, and held is set when the job waits for one.
	down []hostDownInfo
	held *heldLaunch
}

// done frees what the launch still holds. A job it started is counted by now.
func (p *placedLaunch) done() {
	if p.slot != nil {
		p.slot.release()
	}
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
	// agent says that the job runs as an agent, which the launcher must support.
	agent bool
	// cached takes what a host said a while ago, for an asker that cannot wait; a launch asks.
	cached  bool
	skipped func(string) bool
}

func (s *JobStore) placementAsk(ctx context.Context, spec jobSpec, needs []string, repoKey string) placementAsk {
	ask := placementAsk{
		spec:     spec,
		repoKey:  repoKey,
		agent:    spec.Sync.agent != nil,
		skipped:  func(string) bool { return false },
		hubRoles: hubModels(ctx, false).Roles,
		hubServes: sync.OnceValue(func() map[string]bool {
			served := map[string]bool{}
			for _, model := range hubModels(ctx, true).Catalog {
				served[model.Selector] = true
			}
			return served
		}),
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

// probeAll asks the hosts at once.
func (p *placer) probeAll(ctx context.Context, ask placementAsk, config placementConfig, aliases []string, targets map[string]remoteMachine) ([]hostCandidate, []*hostHello) {
	candidates := make([]hostCandidate, len(aliases))
	hellos := make([]*hostHello, len(aliases))
	var probes sync.WaitGroup
	for i, alias := range aliases {
		host, target := config.machines[alias], targets[alias]
		candidates[i] = hostCandidate{Machine: alias, Platform: canonicalPlatform(target.Platform), Tags: host.Tags, Limits: host.Limits}
		probes.Add(1)
		go func() {
			defer probes.Done()
			hellos[i] = p.probe(ctx, ask, &target, &candidates[i])
			candidates[i].History = p.loads.of(alias)
		}()
	}
	probes.Wait()
	return candidates, hellos
}

// couldMeet reports that nothing known of a host that does not answer rules it out.
func (p *placer) couldMeet(c hostCandidate, target *remoteMachine, needs []string) bool {
	p.mu.Lock()
	known := p.hellos[helloKey(c.Machine, target)]
	p.mu.Unlock()
	if c.Platform == "" && known.hello != nil {
		c.Platform = known.hello.Platform
	}
	for _, need := range needs {
		switch {
		case slices.Contains(osNeeds, need):
			if c.Platform != "" && c.Platform != need {
				return false
			}
		case slices.Contains(c.Tags, need):
		case !toolName.MatchString(need):
			return false
		case known.hello != nil && slices.Contains(known.asked, need) && !slices.Contains(known.hello.Tools, need):
			return false
		}
	}
	return true
}

// placeSyncJob chooses the host of a synced job and reserves its place there.
func (s *JobStore) placeSyncJob(spec jobSpec) (_ *placedLaunch, err error) {
	release := spec.release
	switch {
	case spec.Sync == nil:
		return nil, fmt.Errorf(`machine "auto" chooses the host of a synced job; add sync, or name a machine`)
	case spec.Continue || normalizeSessionID(spec.SessionID) != "":
		return nil, fmt.Errorf(`machine "auto" starts a new job, and a session stays on its host; name that machine, or drop session_id and continue`)
	case release == nil && strings.TrimSpace(spec.CWD) == "":
		return nil, fmt.Errorf("sync needs cwd: the folder on the Supervisor host of the repository to copy")
	}
	if err := checkSyncAccess(spec.Caller); err != nil {
		return nil, err
	}
	base, jobID, cwd := context.Background(), "", ""
	if release != nil {
		base, jobID = release.ctx, release.job.ID
	} else {
		if cwd, err = resolveJobCwd(spec.CWD); err != nil {
			return nil, err
		}
		jobID = generateJobID()
	}
	// The choice and the launch that follows share the launch's one limit.
	ctx, cancel := context.WithTimeout(base, syncLaunchLimit)
	placed := &placedLaunch{ctx: ctx, cancel: cancel, jobID: jobID}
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
	var commonDir string
	if release != nil {
		placed.snap = release.snapshot()
		commonDir = placed.snap.CommonDir
	} else if commonDir, err = repoCommonDir(ctx, cwd); err != nil {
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
	if release == nil {
		if placed.snap, err = takeSnapshot(ctx, cwd, placed.jobID, spec.Sync.From == "commit"); err != nil {
			return nil, err
		}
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
	p := s.placing()
	aliases := slices.Sorted(maps.Keys(hosts))
	candidates, hellos := p.probeAll(ctx, s.placementAsk(ctx, spec, needs, syncRepoKey(hub, placed.snap.CommonDir)), config, aliases, targets)
	p.sample(all)
	for _, c := range candidates {
		if c.broken != nil {
			return nil, c.broken
		}
	}

	placed.chosen, placed.slot = p.slots.reserve(ctx, placementRequest{Needs: needs}, candidates, config.groups, s.runningAgents, time.Now())
	var could, away []string
	if spec.canAnswer() && release == nil {
		for i, c := range candidates {
			if c.Unreachable == "" {
				continue
			}
			info := hostDownInfo{Machine: c.Machine, Reason: c.Unreachable, Via: hostVia(ctx, hosts[c.Machine])}
			if spec.HostDown == hostDownSkip {
				info.Skipped = true
				if err := s.skips().set(sessionKey(spec.Caller, spec.RootSessionID), c.Machine, true); err != nil {
					log.Printf("the skip of %s could not be saved: %v", c.Machine, err)
				}
			}
			placed.down, away = append(placed.down, info), append(away, c.Machine)
			if p.couldMeet(candidates[i], hosts[c.Machine], needs) {
				could = append(could, c.Machine)
			}
		}
	}
	if placed.slot == nil && release != nil && slices.ContainsFunc(placed.chosen.LeftOut, func(host leftOutHost) bool {
		return strings.HasPrefix(host.Reason, "full:") || strings.HasPrefix(host.Reason, "unreachable:")
	}) {
		// A host that is full or away takes the job later.
		return nil, errStillWaiting
	}
	if placed.slot == nil {
		// Held only for a job that no host could take even with room, but one that is away.
		full := slices.ContainsFunc(placed.chosen.LeftOut, func(host leftOutHost) bool { return strings.HasPrefix(host.Reason, "full:") })
		if spec.HostDown == hostDownAsk && len(could) > 0 && !full {
			placed.held = &heldLaunch{Auto: true, Hosts: could, Down: placed.down}
			placed.machine = could[0]
			return placed, nil
		}
		err := noHostFits(placed.chosen)
		if spec.HostDown == hostDownSkip && len(away) > 0 {
			err = fmt.Errorf("%w. Skipped for this session from now on: %s", err, strings.Join(away, ", "))
		}
		return nil, err
	}
	placed.machine = placed.chosen.Machine
	placed.hello = hellos[slices.Index(aliases, placed.machine)]
	return placed, nil
}

// launchRefusal says why policy keeps this launch off the host, without asking the host. It also
// returns what the model check needs.
func launchRefusal(spec jobSpec, alias string, target *remoteMachine) (modelWanted, error) {
	spec.Machine = alias
	raw := strings.TrimSpace(spec.RawModel)
	model, _, _ := parseModelAndThinking(raw, spec.Thinking)
	if raw == "" || raw == defaultModelSelector {
		raw, model = defaultModelSelector, ""
	}
	want := modelWanted{Raw: raw, Model: model}
	grant, err := authorizeOmpLaunch(spec, target, raw)
	if agent := spec.Sync.agent; err == nil && agent != nil {
		_, err = agentTools(agent.Name, grant.Tools, agent.Tools, len(agent.Spawns) == 0)
	}
	want.Rules = slices.Concat(spec.InheritedModelRules, grant.ModelRules)
	return want, err
}

// probe fills in what c cannot know without the host, and returns the host's hello.
func (p *placer) probe(ctx context.Context, ask placementAsk, target *remoteMachine, c *hostCandidate) *hostHello {
	if err := validateRemoteCommand(target); err != nil || target.Home == "" {
		c.Unusable = "its entry in machines.json is not usable"
		return nil
	}
	want, err := launchRefusal(ask.spec, c.Machine, target)
	var config configError
	if errors.As(err, &config) {
		c.broken = err
		return nil
	}
	if err != nil {
		c.Refused = err.Error()
		return nil
	}
	if c.Skipped = ask.skipped(c.Machine); c.Skipped {
		return nil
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
		return nil
	}
	c.Platform, c.Tools = hello.Platform, hello.Tools
	if !slices.Contains(hello.Features, "host_load") || ask.agent && !slices.Contains(hello.Features, "agent") {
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
		access := func(ctx context.Context, target *remoteMachine, models []string) ([]string, error) {
			return cachedFact(p, ask.cached, "access\x00"+key+"\x00"+strings.Join(models, "\x00"), func() ([]string, error) { return hostModelAccess(ctx, target, models) })
		}
		c.NoModel, modelErr = hostModelRefusal(ctx, target, want, ask.hubRoles, ask.hubServes, access)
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
	return hello
}

type hostFact struct {
	value any
	at    time.Time
}

// cachedFact asks a host, or with use takes what it answered within hostToolsTTL.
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

// hostAway reports that no answer came from the host, unlike an answer that was an error.
func hostAway(err error) bool {
	var unreachable *hostUnreachable
	return errors.As(err, &unreachable)
}

func probeLimit(target *remoteMachine) time.Duration {
	if target.ProxyCommand != "" || target.FactoryComputer != "" {
		return placementProbeLimit + 80*time.Second
	}
	return placementProbeLimit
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
	// An old launcher may be updated any moment, so its answer is not kept.
	if slices.Contains(hello.Features, "host_load") {
		p.mu.Lock()
		p.hellos[key] = knownHello{hello, tools, time.Now()}
		p.mu.Unlock()
	}
	return hello, true, nil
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
