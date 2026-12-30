package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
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
	"github.com/mark3labs/mcp-go/server"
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

// heldLaunch is what a job keeps to be launched once a host answers. Everything about the host is
// read then, by the launch every synced job takes.
type heldLaunch struct {
	// Hosts are the ones that did not answer, any of which could take the job.
	Hosts []string `json:"hosts"`
	// Auto says that the hub chooses among the hosts again.
	Auto bool           `json:"auto,omitempty"`
	Down []hostDownInfo `json:"down,omitempty"`
	// Spec and Agent are the launch as the caller asked for it, before any host's rules applied.
	Spec  jobSpec    `json:"spec"`
	Agent *agentSpec `json:"agent,omitempty"`
	// Sent says that the job's host may hold a checkout, so the job stays with it.
	Sent bool `json:"sent,omitempty"`
}

// heldRelease marks the launch of a held job whose host may have answered.
type heldRelease struct {
	// ctx ends with the job.
	ctx context.Context
	job *Job
}

// snapshot is the one taken at the launch, which its ref in the repository has kept.
func (r *heldRelease) snapshot() *repoSnapshot {
	r.job.mu.RLock()
	defer r.job.mu.RUnlock()
	st := r.job.Sync
	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		root = st.CommonDir
	}
	return &repoSnapshot{Root: root, CommonDir: st.CommonDir, Subdir: st.Subdir, Branch: st.Branch, Head: st.Head, Base: st.Base, Clean: st.Base == st.Head, jobID: r.job.ID}
}

// errStillWaiting says that no host of a held job can take it yet.
var errStillWaiting = errors.New("no host of this job can take it yet")

// waitsOn reports an error that leaves a held job waiting: its host is away or busy, or a file of
// the user's cannot be read right now.
func waitsOn(err error) bool {
	var config configError
	return errors.Is(err, errStillWaiting) || hostMayAnswerLater(err) || errors.As(err, &config)
}

// configError is a file of the user's that cannot be read or does not parse.
type configError struct{ error }

func (e configError) Unwrap() error { return e.error }

func unreadable(err error) error {
	if err == nil {
		return nil
	}
	return configError{err}
}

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

type sshResolved struct {
	hostname string
	jumps    []string
	at       time.Time
}

// sshResolutions caches what ssh makes of a destination, which answering would else ask for again
// and again.
var sshResolutions sync.Map

// hostPart is the host of a "user@host:port" destination.
func hostPart(destination string) string {
	destination = destination[strings.LastIndexByte(destination, '@')+1:]
	if host, _, err := net.SplitHostPort(destination); err == nil {
		return host
	}
	return destination
}

// sshResolve asks ssh which host name it connects to for a machine, and which it jumps through.
func sshResolve(ctx context.Context, target *remoteMachine) sshResolved {
	args, err := remoteSSHArgs(target)
	if err != nil {
		return sshResolved{}
	}
	key := strings.Join(args, "\x00")
	if cached, ok := sshResolutions.Load(key); ok && time.Since(cached.(sshResolved).at) < hostToolsTTL {
		return cached.(sshResolved)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	config, err := exec.CommandContext(ctx, "ssh", append([]string{"-G"}, args...)...).Output()
	if err != nil {
		return sshResolved{}
	}
	found := sshResolved{at: time.Now()}
	for _, line := range strings.Split(string(config), "\n") {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch {
		case name == "hostname":
			found.hostname = value
		case name == "proxyjump" && value != "none":
			for _, jump := range strings.Split(value, ",") {
				found.jumps = append(found.jumps, hostPart(jump))
			}
		}
	}
	sshResolutions.Store(key, found)
	return found
}

// hostVia names the hosts a machine is reached through: its "via", else what ssh would jump
// through.
func hostVia(ctx context.Context, target *remoteMachine) []string {
	if target.Via != "" {
		return []string{target.Via}
	}
	return sshResolve(ctx, target).jumps
}

// hostNames are the names of a machine itself: its alias, the host of its destination, and what ssh
// resolves that to.
func hostNames(ctx context.Context, alias string, target *remoteMachine) []string {
	names := []string{alias, target.SSHHost, hostPart(target.SSHHost)}
	if target.SSHHost != "" {
		names = append(names, sshResolve(ctx, target).hostname)
	}
	return slices.DeleteFunc(names, func(name string) bool { return len(name) < 2 })
}

// hiddenHosts returns what takes the names of the machines the caller may not use out of a text, or
// nil when there is no such name. A name that a machine the caller may use shares stays.
// said is the machine the call itself named, which is no news to the caller.
func hiddenHosts(ctx context.Context, caller callerIdentity, said string) (func(string) string, error) {
	targets, err := loadRemoteMachines()
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	visible, err := seenBy(caller, targets)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(slices.Collect(maps.Keys(targets)), func(alias string) bool { return !visible(alias) }) {
		return nil, nil
	}
	// A host in between is hidden with the machine that names it, unless one the caller may use goes
	// through it too.
	own, via, shownOwn, shownVia := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for alias, target := range targets {
		names, jumps := own, via
		if visible(alias) {
			names, jumps = shownOwn, shownVia
		}
		for _, name := range hostNames(ctx, alias, &target) {
			names[name] = true
		}
		if jump := hostPart(target.Via); len(jump) > 1 {
			jumps[jump] = true
		}
	}
	for name := range via {
		if !shownVia[name] {
			own[name] = true
		}
	}
	var patterns []string
	for name := range own {
		if !shownOwn[name] && name != said {
			patterns = append(patterns, regexp.QuoteMeta(name))
		}
	}
	if len(patterns) == 0 {
		return nil, nil
	}
	// The longest first, so that no name is cut by a shorter one inside it.
	slices.SortFunc(patterns, func(a, b string) int { return cmp.Or(len(b)-len(a), strings.Compare(a, b)) })
	names := regexp.MustCompile(`\b(?:` + strings.Join(patterns, "|") + `)\b`)
	return func(text string) string { return names.ReplaceAllLiteralString(text, "another host") }, nil
}

// namesShownTo is text the hub sends a caller of its own accord, without the names of hosts that
// caller may not use. Without a readable policy the hub cannot tell which, so it sends none of it.
func namesShownTo(caller, text string) string {
	clean, err := hiddenHosts(context.Background(), callerIdentity{Name: caller}, "")
	if err != nil {
		return "(withheld: " + err.Error() + ")"
	}
	if clean == nil {
		return text
	}
	return clean(text)
}

// cleanValue applies clean to every string of a decoded answer.
func cleanValue(value any, clean func(string) string) any {
	switch v := value.(type) {
	case string:
		return clean(v)
	case []any:
		for i := range v {
			v[i] = cleanValue(v[i], clean)
		}
	case map[string]any:
		for key := range v {
			v[key] = cleanValue(v[key], clean)
		}
	}
	return value
}

// jobTools answer with what was stored or said about a job's hosts.
var jobTools = map[string]bool{"run": true, "status": true, "result": true, "events": true, "jobs": true, "steer": true, "message": true, "cancel": true, "extend": true, "checkouts": true}

// hiddenHostsMiddleware is the one way out of those answers: what was stored or said on the way, a
// reason from ssh included, names no host the caller may not use.
func hiddenHostsMiddleware(next server.ToolHandlerFunc) server.ToolHandlerFunc {
	return func(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		result, err := next(ctx, request)
		if result == nil || !jobTools[request.Params.Name] {
			return result, err
		}
		clean, hideErr := hiddenHosts(ctx, callerFrom(ctx), getStringArg(request.GetArguments(), "machine", ""))
		if hideErr != nil {
			return mcp.NewToolResultError(hideErr.Error()), nil
		}
		if clean == nil {
			return result, err
		}
		for i, content := range result.Content {
			text, ok := content.(mcp.TextContent)
			if !ok {
				continue
			}
			var answer any
			decoder := json.NewDecoder(strings.NewReader(text.Text))
			decoder.UseNumber()
			if decoder.Decode(&answer) == nil && !decoder.More() {
				data, marshalErr := json.Marshal(cleanValue(answer, clean))
				if marshalErr == nil {
					text.Text = string(data)
				}
			} else {
				text.Text = clean(text.Text)
			}
			result.Content[i] = text
		}
		return result, err
	}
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

// waitForHost launches the job once a host of it answers. It ends with the job, whose deadline or
// cancel ends ctx, and fails once the session has skipped every host.
func (s *JobStore) waitForHost(ctx context.Context, j *Job) error {
	skips := s.skips()
	for delay := holdRetryDelay; ; delay = min(delay*2, holdRetryDelayMax) {
		woken := skips.wake()
		j.mu.RLock()
		held := *j.Sync.Held
		session := sessionKey(callerIdentity{Name: j.Caller}, j.RootSessionID)
		j.mu.RUnlock()
		hosts := slices.DeleteFunc(slices.Clone(held.Hosts), func(machine string) bool { return skips.has(session, machine) })
		if len(hosts) == 0 {
			return fmt.Errorf("%s was skipped for this session, and no other host can take the job, so nothing ran", strings.Join(held.Hosts, ", "))
		}
		err := s.releaseHeld(ctx, j, held, hosts)
		if ctx.Err() != nil {
			return nil
		}
		if err == nil || !waitsOn(err) {
			return err
		}
		if !errors.Is(err, errStillWaiting) {
			log.Printf("job %s: waiting for its host: %v", j.ID, err)
		}
		s.waitAgain(j)
		select {
		case <-ctx.Done():
			return nil
		case <-woken:
			delay = holdRetryDelay / 2
		case <-time.After(delay):
		}
	}
}

// releaseHeld runs the launch of a synced job for one that was held.
func (s *JobStore) releaseHeld(ctx context.Context, j *Job, held heldLaunch, hosts []string) error {
	spec := held.Spec
	sync := *spec.Sync
	sync.agent = held.Agent
	spec.Sync, spec.release = &sync, &heldRelease{ctx: ctx, job: j}
	if !held.Auto {
		j.mu.RLock()
		spec.Machine = firstNonEmpty(j.Machine, hosts[0])
		j.mu.RUnlock()
		if !slices.Contains(hosts, spec.Machine) {
			spec.Machine = hosts[0]
		}
	}
	// What was read of a host's policy while it was away says nothing.
	for _, machine := range hosts {
		forgetMachinePolicy(machine)
	}
	_, err := startJob(spec)
	return err
}

// startReleased moves what the launch decided for the host onto the held job, and starts it.
func (s *JobStore) startReleased(spec jobSpec, decided *Job, remote *remoteMachine) error {
	release := spec.release
	j := release.job
	// The user may have answered while the host was asked.
	if session := sessionKey(spec.Caller, spec.RootSessionID); spec.canAnswer() && s.skips().has(session, spec.Machine) {
		hubGateway().Revoke(j.ID)
		return errStillWaiting
	}
	if placed := spec.placed; placed != nil {
		// Before the job is counted, so that no other choice counts it twice.
		placed.slot.attach(j.ID)
		decided.Sync.Placement = &placed.chosen
	}
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil {
		j.mu.Unlock()
		hubGateway().Revoke(j.ID)
		return nil
	}
	st := j.Sync
	next := *decided.Sync
	next.Root, next.cancel, next.launched, next.Held = st.Root, st.cancel, st.launched, st.Held
	next.Warnings = append(st.Warnings, slices.DeleteFunc(next.Warnings, func(w string) bool { return slices.Contains(st.Warnings, w) })...)
	if next.Placement == nil {
		next.Placement = st.Placement
	}
	*st = next
	j.Machine, j.Tools, j.ModelRules, j.Steerable = decided.Machine, decided.Tools, decided.ModelRules, decided.Steerable
	j.FallbackPolicy, j.AllowedModels, j.PolicyViolations = decided.FallbackPolicy, decided.AllowedModels, decided.PolicyViolations
	j.Model, j.ModelResolved, j.ThinkingRequested = decided.Model, decided.ModelResolved, decided.ThinkingRequested
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		return err
	}
	// From here the job is started as every other is.
	spec.release, spec.placed = nil, nil
	return s.sendAndStart(release.ctx, j, spec, remote)
}

// waitAgain puts a job whose launch did not get to omp back to waiting.
func (s *JobStore) waitAgain(j *Job) {
	j.mu.Lock()
	st := j.Sync
	if j.Status != "running" || st.Pending != nil {
		j.mu.Unlock()
		return
	}
	gateway := st.Access.throughGateway()
	st.Phase, st.Access, st.HostLive = syncWaiting, nil, false
	st.Checkout, st.Kind, st.LaunchID, st.Unsent = "", "", "", ""
	j.CWD, j.SessionID = "", ""
	if st.Held.Sent {
		// Elsewhere it would leave that checkout behind.
		st.Held.Auto, st.Held.Hosts = false, []string{j.Machine}
	}
	j.mu.Unlock()
	if gateway {
		hubGateway().Revoke(j.ID)
	}
	s.save(j)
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
	// A question can be answered long after the host came back and took the job.
	if action == "skip" && globalStore.takenBy(getStringArg(args, "job_id", ""), machine, getStringArg(args, "caller_root_session_id", "")) {
		return jsonToolResult(map[string]any{"machine": machine, "action": "ignored", "reason": "the job already runs there"})
	}
	if err := globalStore.skips().set(session, machine, action == "skip"); err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("the answer holds until the Supervisor restarts, since it could not be saved: %v", err)), nil
	}
	return jsonToolResult(map[string]any{"machine": machine, "action": action})
}

// takenBy reports a job of the session that the machine has taken.
func (s *JobStore) takenBy(jobID, machine, rootSession string) bool {
	j := s.get(jobID)
	if j == nil {
		return false
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	st := j.Sync
	return st != nil && j.Machine == machine && j.RootSessionID == rootSession && st.Phase != syncWaiting && (st.Held == nil || st.Held.Sent)
}
