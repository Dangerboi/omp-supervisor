package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

// syncWaiting is the phase of a job held until a host answers.
const syncWaiting = "waiting for host"

// What a caller of run does about a host that does not answer: ask its user, or skip it. A caller
// that says neither gets the refusal.
const (
	hostDownAsk  = "ask"
	hostDownSkip = "skip"
)

var (
	holdRetryDelay    = 5 * time.Second
	holdRetryDelayMax = time.Minute
	// skippedKept is how long a session's skipped hosts are remembered.
	skippedKept = 30 * 24 * time.Hour
)

// hostDownInfo is one host that did not answer a launch.
type hostDownInfo struct {
	Machine string `json:"machine"`
	Reason  string `json:"reason"`
	// Via names the hosts it is reached through.
	Via     []string `json:"via,omitempty"`
	Skipped bool     `json:"skipped,omitempty"`
}

// heldLaunch is what starting a held job needs beyond what every job keeps.
type heldLaunch struct {
	// Hosts are the ones that could take the job; the first to answer gets it.
	Hosts []string `json:"hosts"`
	// Auto says that the hub chooses, with the limits and needs of a choice.
	Auto  bool           `json:"auto,omitempty"`
	Needs []string       `json:"needs,omitempty"`
	Down  []hostDownInfo `json:"down,omitempty"`

	RawModel     string             `json:"raw_model,omitempty"`
	Thinking     string             `json:"thinking,omitempty"`
	Fallback     string             `json:"fallback,omitempty"`
	CallerModels *callerModelPolicy `json:"caller_models,omitempty"`
	// The commands of each platform, since the host's is not known yet.
	Setups     map[string]string `json:"setups,omitempty"`
	Checks     map[string]string `json:"checks,omitempty"`
	HostCopies map[string]string `json:"host_copies,omitempty"`
}

var heldPlatforms = []string{"linux", "darwin", "win32"}

// sessionHosts keeps the hosts each session skips. A session is the caller the hub knows by its
// token together with the root session the caller names.
type sessionHosts struct {
	mu       sync.Mutex
	path     string
	sessions map[string]*skippedSession
	// woken is closed when held jobs should look again.
	woken chan struct{}
}

type skippedSession struct {
	At    time.Time `json:"at"`
	Hosts []string  `json:"hosts"`
}

func (s *JobStore) skips() *sessionHosts {
	s.skipsOnce.Do(func() {
		h := &sessionHosts{path: filepath.Join(filepath.Dir(s.dataDir), "skipped-hosts.json"), sessions: map[string]*skippedSession{}, woken: make(chan struct{})}
		data, err := os.ReadFile(h.path)
		if err == nil {
			err = json.Unmarshal(data, &h.sessions)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("Warning: the skipped hosts could not be read from %s: %v", h.path, err)
		}
		s.skipped = h
	})
	return s.skipped
}

func sessionKey(caller callerIdentity, rootSession string) string {
	if rootSession == "" {
		return ""
	}
	return idempotencyScope(caller) + "\x00" + rootSession
}

func (h *sessionHosts) has(session, machine string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry := h.sessions[session]
	return entry != nil && slices.Contains(entry.Hosts, machine)
}

// set records or drops a session's skip of a machine and wakes the held jobs.
func (h *sessionHosts) set(session, machine string, skip bool) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	for key, entry := range h.sessions {
		if entry == nil || now.Sub(entry.At) > skippedKept {
			delete(h.sessions, key)
		}
	}
	entry := h.sessions[session]
	if entry == nil {
		entry = &skippedSession{}
	}
	entry.At = now
	entry.Hosts = slices.DeleteFunc(entry.Hosts, func(name string) bool { return name == machine })
	if skip {
		entry.Hosts = append(entry.Hosts, machine)
	}
	h.sessions[session] = entry
	close(h.woken)
	h.woken = make(chan struct{})
	data, err := json.Marshal(h.sessions)
	if err == nil {
		err = writeFileSync(h.path, data, 0600)
	}
	return err
}

func (h *sessionHosts) wake() <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.woken
}

// canAnswer reports a launch whose caller says what to do about a host that does not answer.
func (spec jobSpec) canAnswer() bool {
	return (spec.HostDown == hostDownAsk || spec.HostDown == hostDownSkip) && spec.RootSessionID != ""
}

// hostVia names the hosts a machine is reached through: its "via", else what ssh would jump
// through. hidden reports names the caller must not learn.
func hostVia(ctx context.Context, target *remoteMachine, hidden func(string) bool) []string {
	var named []string
	if target.Via != "" {
		named = []string{target.Via}
	} else if args, err := remoteSSHArgs(target); err == nil {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		config, err := exec.CommandContext(ctx, "ssh", append([]string{"-G"}, args...)...).Output()
		if err != nil {
			return nil
		}
		for _, line := range strings.Split(string(config), "\n") {
			jumps, ok := strings.CutPrefix(strings.TrimSpace(line), "proxyjump ")
			if !ok || jumps == "none" {
				continue
			}
			for _, jump := range strings.Split(jumps, ",") {
				jump = jump[strings.LastIndexByte(jump, '@')+1:]
				if host, _, err := net.SplitHostPort(jump); err == nil {
					jump = host
				}
				named = append(named, jump)
			}
		}
	}
	return slices.DeleteFunc(named, hidden)
}

// hiddenNames reports a configured machine the caller may not see, by its name or its ssh host.
func hiddenNames(targets map[string]remoteMachine, visible func(string) bool) func(string) bool {
	return func(name string) bool {
		for alias, target := range targets {
			if !visible(alias) && (alias == name || target.SSHHost == name) {
				return true
			}
		}
		return false
	}
}

// unnamed takes the names of hidden machines out of what ssh said, which can name a host in between.
func unnamed(text string, targets map[string]remoteMachine, visible func(string) bool) string {
	for alias, target := range targets {
		if visible(alias) {
			continue
		}
		for _, name := range []string{alias, target.SSHHost} {
			if name != "" {
				text = regexp.MustCompile(`\b`+regexp.QuoteMeta(name)+`\b`).ReplaceAllLiteralString(text, "another host")
			}
		}
	}
	return text
}

func downInfo(ctx context.Context, caller callerIdentity, machine string, target *remoteMachine, reason string) (hostDownInfo, error) {
	targets, err := loadRemoteMachines()
	if err != nil {
		return hostDownInfo{}, err
	}
	visible, err := seenBy(caller, targets)
	if err != nil {
		return hostDownInfo{}, err
	}
	return hostDownInfo{Machine: machine, Reason: unnamed(reason, targets, visible), Via: hostVia(ctx, target, hiddenNames(targets, visible))}, nil
}

// holdSync starts the wait for a held job's host. The job's mu is not held.
func (s *JobStore) holdSync(j *Job) {
	ctx, cancel := context.WithCancel(context.Background())
	launched := make(chan struct{})
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil {
		j.mu.Unlock()
		cancel()
		// It ended meanwhile; what it left is dropped.
		s.settlePrepare(j, nil)
		return
	}
	j.Sync.cancel, j.Sync.launched = cancel, launched
	j.mu.Unlock()
	goSync(func() {
		defer close(launched)
		defer cancel()
		s.settlePrepare(j, s.waitForHost(ctx, j))
	})
}

// waitForHost starts the job on the first of its hosts that answers. It ends with the job, whose
// deadline or cancel ends ctx, and fails once the session has skipped every host.
func (s *JobStore) waitForHost(ctx context.Context, j *Job) error {
	j.mu.RLock()
	held := *j.Sync.Held
	session := sessionKey(callerIdentity{Name: j.Caller}, j.RootSessionID)
	j.mu.RUnlock()
	skips := s.skips()
	for delay := holdRetryDelay; ; delay = min(delay*2, holdRetryDelayMax) {
		woken := skips.wake()
		hosts := slices.DeleteFunc(slices.Clone(held.Hosts), func(machine string) bool { return skips.has(session, machine) })
		if len(hosts) == 0 {
			return fmt.Errorf("%s was skipped for this session, and no other host can take the job, so nothing ran", strings.Join(held.Hosts, ", "))
		}
		started, err := s.startHeld(ctx, j, held, hosts)
		if started || ctx.Err() != nil {
			return err
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-woken:
			delay = holdRetryDelay / 2
		case <-time.After(delay):
		}
	}
}

// startHeld starts the job if one of the hosts can take it now. It reports false without an error
// while the job should go on waiting.
func (s *JobStore) startHeld(ctx context.Context, j *Job, held heldLaunch, hosts []string) (bool, error) {
	j.mu.RLock()
	spec := j.continuationSpecLocked()
	spec.Prompt, spec.Source, spec.SessionID, spec.CWD = j.Prompt, j.Source, "", ""
	spec.RootSessionID, spec.Caller = j.RootSessionID, callerIdentity{Name: j.Caller}
	spec.Sync = &syncSpec{From: j.Sync.From, Needs: held.Needs}
	agent, repoKey := j.Sync.Agent, j.Sync.RepoKey
	j.mu.RUnlock()
	spec.RawModel, spec.Thinking, spec.Fallback, spec.CallerModels = held.RawModel, held.Thinking, held.Fallback, held.CallerModels

	targets, err := loadRemoteMachines()
	if err != nil {
		log.Printf("job %s: waiting for its host: %v", j.ID, err)
		return false, nil
	}
	hosts = slices.DeleteFunc(hosts, func(machine string) bool { _, ok := targets[machine]; return !ok })
	if len(hosts) == 0 {
		return false, fmt.Errorf("%s is no longer configured", strings.Join(held.Hosts, ", "))
	}

	var (
		machine string
		hello   *hostHello
		chosen  *placement
		slot    *reservation
	)
	if held.Auto {
		p := s.placing()
		config, err := loadPlacementConfig(targets, func(alias string) bool { return slices.Contains(hosts, alias) })
		if err != nil {
			return false, err
		}
		ask := s.placementAsk(ctx, spec, held.Needs, repoKey)
		ask.agent = agent != nil
		candidates, hellos := p.probeAll(ctx, ask, config, hosts, targets)
		picked, reserved := p.slots.reserve(ctx, placementRequest{Needs: held.Needs}, candidates, config.groups, s.runningAgents, time.Now())
		if reserved == nil {
			// A host that is full or away takes the job later.
			if slices.ContainsFunc(picked.LeftOut, func(host leftOutHost) bool {
				return strings.HasPrefix(host.Reason, "full:") || strings.HasPrefix(host.Reason, "unreachable:")
			}) {
				return false, nil
			}
			return false, noHostFits(picked)
		}
		defer reserved.release()
		machine, hello, chosen, slot = picked.Machine, hellos[slices.Index(hosts, picked.Machine)], &picked, reserved
	} else {
		machine = hosts[0]
		target := targets[machine]
		probeCtx, cancel := context.WithTimeout(ctx, probeLimit(&target))
		hello, err = probeHost(probeCtx, machine, &target)
		cancel()
		var down *hostUnreachable
		if errors.As(err, &down) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if agent != nil && !slices.Contains(hello.Features, "agent") {
			return false, oldLauncher(machine, &target)
		}
	}
	target := targets[machine]
	// What was read of the host's policy while it was away says nothing.
	forgetMachinePolicy(machine)
	refused, want := launchRefusal(spec, machine, &target)
	if refused != "" {
		return false, errors.New(refused)
	}
	want.Destination = policyForMachine(machine, &target)
	if want.Destination != nil && want.Model != "" && !isModelRoleSelector(want.Raw) {
		want.Model = want.Destination.route(want.Model)
		spec.Fallback = want.Destination.routeFallback(spec.Fallback)
	}
	_, want.Thinking, _ = parseModelAndThinking(want.Raw, spec.Thinking)
	if want.Raw == defaultModelSelector {
		want.Thinking = spec.Thinking
	}
	if want.Plan, err = planFallback(want.Raw, want.Model, want.Thinking, spec.Fallback); err != nil {
		return false, err
	}
	access, lease, warnings, err := chooseModelAccess(ctx, &target, machine, j.ID, want)
	if err != nil {
		var down *hostUnreachable
		if errors.As(err, &down) {
			return false, nil
		}
		return false, err
	}

	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil {
		j.mu.Unlock()
		if lease != nil {
			hubGateway().Revoke(j.ID)
		}
		return true, nil
	}
	st := j.Sync
	j.Machine, spec.Machine = machine, machine
	st.Phase, st.Held, st.Placement = syncPreparing, nil, chosen
	st.Setup, st.Check, st.HostCopy = held.Setups[hello.Platform], held.Checks[hello.Platform], held.HostCopies[machine]
	st.Access, st.PickID = access, ompTakesSessionID(hello.Omp)
	st.Warnings = append(st.Warnings, warnings...)
	j.FallbackPolicy, j.AllowedModels = want.Plan.Policy, want.Plan.Allowed
	j.reportAccessModel(access)
	j.mu.Unlock()
	if slot != nil {
		// The job is counted now.
		slot.release()
	}
	if err := s.save(j); err != nil {
		return false, err
	}
	spec.lease = lease
	return true, s.sendAndStart(ctx, j, spec, &target)
}

func noHostFits(chosen placement) error {
	reasons := make([]string, len(chosen.LeftOut))
	for i, host := range chosen.LeftOut {
		reasons[i] = host.Machine + ": " + host.Reason
	}
	return fmt.Errorf("no host fits this job, so nothing was started. %s", strings.Join(reasons, "; "))
}

// handleHosts records what a session's user answered about a host that does not answer.
func handleHosts(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := request.GetArguments()
	action, machine := getStringArg(args, "action", ""), getStringArg(args, "machine", "")
	session := sessionKey(callerFrom(ctx), getStringArg(args, "caller_root_session_id", ""))
	switch {
	case action != "skip" && action != "retry":
		return mcp.NewToolResultError(`action must be "skip" or "retry"`), nil
	case session == "":
		return mcp.NewToolResultError("caller_root_session_id is required: a skip is one session's"), nil
	}
	targets, err := loadRemoteMachines()
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	visible, err := seenBy(callerFrom(ctx), targets)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	if !visible(machine) {
		return mcp.NewToolResultError(fmt.Sprintf("remote machine %q is not configured", machine)), nil
	}
	if err := globalStore.skips().set(session, machine, action == "skip"); err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("the answer holds until the Supervisor restarts, since it could not be saved: %v", err)), nil
	}
	return jsonToolResult(map[string]any{"machine": machine, "action": action})
}
