package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// modelAccess is what a synced job was given to run its models on, decided once at launch.
type modelAccess struct {
	// Model is the job's model as this machine resolved it, with its thinking level.
	Model string `json:"model,omitempty"`
	// Gateway lists the models the job reaches through this machine's gateway. It is empty for a job
	// that runs on the host's own login.
	Gateway []string            `json:"gateway,omitempty"`
	Roles   map[string]string   `json:"roles,omitempty"`
	Chains  map[string][]string `json:"chains,omitempty"`
}

func (a *modelAccess) throughGateway() bool { return a != nil && len(a.Gateway) > 0 }

func (a *modelAccess) providers() []string {
	var out []string
	for _, model := range a.Gateway {
		provider, _, _ := strings.Cut(model, "/")
		if !slices.Contains(out, provider) {
			out = append(out, provider)
		}
	}
	return out
}

// overlay adds the roles and chains of this machine to the job's config, so that the host's own do not
// pick a model the gateway does not serve. It leaves base unchanged.
func (a *modelAccess) overlay(base map[string]any) map[string]any {
	out := map[string]any{}
	maps.Copy(out, base)
	// The token covers no media model, and omp generates paid media on its own where it can.
	out["media"] = map[string]any{"enabled": false}
	if len(a.Roles) > 0 {
		out["modelRoles"] = a.Roles
	}
	return a.withChains(out)
}

// withChains adds this machine's fallback chains to the job's config, unless the call set its own.
// It leaves base unchanged.
func (a *modelAccess) withChains(base map[string]any) map[string]any {
	if a == nil || len(a.Chains) == 0 {
		return base
	}
	out := maps.Clone(base)
	if out == nil {
		out = map[string]any{}
	}
	retry := map[string]any{}
	if had, ok := out["retry"].(map[string]any); ok {
		maps.Copy(retry, had)
	}
	if _, set := retry["fallbackChains"]; !set {
		retry["fallbackChains"] = a.Chains
	}
	out["retry"] = retry
	return out
}

// modelWanted is what a synced launch asks of the models.
type modelWanted struct {
	Raw, Model, Thinking string
	Plan                 fallbackPlan
	Rules                []modelRule
	Destination          *modelPolicy
}

// Roles of omp that no model request of an agent or subagent runs on.
var nonChatRoles = map[string]bool{"web": true, "speech": true, "dictation": true, "image": true, "judge": true}

const hostModelsTimeout = 90 * time.Second

// gatewayAcquireTimeout covers starting both servers and the gateway reading the new token.
var gatewayAcquireTimeout = 3 * time.Minute

func hubModels(ctx context.Context, catalog bool) machineModels {
	models, err := modelsForMachine(ctx, localMachineName(), nil, catalog)
	if err != nil {
		log.Printf("Warning: this machine's omp models could not be read: %v", err)
	}
	return models
}

// hubSelector resolves a selector with this machine's roles and models to provider/id and its thinking
// level. It returns "" when this machine names no concrete model for it.
func hubSelector(ctx context.Context, selector string, roles map[string]string) (string, string) {
	level := ""
	// Roles may name roles; the bound ends a cycle.
	for range 4 {
		selector, _, _ = strings.Cut(strings.TrimSpace(selector), ",")
		selector = strings.TrimSpace(selector)
		base := modelBase(selector)
		if level == "" && base != selector {
			level = selector[len(base)+1:]
		}
		switch {
		case base == "" || base == defaultModelSelector:
			selector = roles["default"]
		case strings.HasPrefix(base, "@"):
			selector = roles[base[1:]]
		case strings.Contains(base, "*"):
			return "", ""
		case strings.Contains(base, "/"):
			return base, level
		default:
			for _, model := range hubModels(ctx, true).Catalog {
				if model.ID == base {
					return model.Selector, level
				}
			}
			return "", ""
		}
		if selector == "" {
			return "", ""
		}
	}
	return "", ""
}

func withLevel(model, level string) string {
	if level == "" {
		return model
	}
	return model + ":" + level
}

// hostModelRefusal says why a job's model can run neither on the host's login nor through this
// machine's gateway, or "". It takes no lease, so a choice of hosts can ask every one of them.
func hostModelRefusal(ctx context.Context, remote *remoteMachine, want modelWanted, roles map[string]string, served func() map[string]bool, access func(context.Context, *remoteMachine, []string) ([]string, error)) (string, error) {
	selector := firstNonEmpty(want.Model, want.Raw)
	model, _ := hubSelector(ctx, selector, roles)
	if model == "" {
		host, err := loadMachineModels(ctx, remote, true)
		if err != nil || len(host.Catalog) > 0 {
			return "", err
		}
		return fmt.Sprintf("this machine's omp names no model for %q, and omp there lists none it has a login for", firstNonEmpty(selector, defaultModelSelector)), nil
	}
	if want.Destination != nil {
		model = want.Destination.route(model)
	}
	for _, rule := range want.Rules {
		if !rule.admits(model) {
			return fmt.Sprintf("%s resolves to %s here, but %s allows only %s", firstNonEmpty(selector, "the default model"), model, rule.Source, strings.Join(rule.Patterns, ", ")), nil
		}
	}
	available, err := access(ctx, remote, []string{model})
	if err != nil || slices.Contains(available, model) || served()[model] {
		return "", err
	}
	return fmt.Sprintf("no login for %s there, and none on this machine to pass on", model), nil
}

// chooseModelAccess decides, before anything of the repository is copied, what the job's models run on:
// the host's login when it has the job's model, else a lease on this machine's gateway. A nil access
// means this machine names no model, and the host's settings decide as they do without sync.
func chooseModelAccess(ctx context.Context, remote *remoteMachine, machine, jobID string, want modelWanted) (*modelAccess, *gatewayLease, []string, error) {
	hub := hubModels(ctx, false)
	route := func(model string) string {
		if want.Destination != nil && model != "" {
			return want.Destination.route(model)
		}
		return model
	}
	resolve := func(selector string) (string, string) {
		model, level := hubSelector(ctx, selector, hub.Roles)
		return route(model), level
	}

	selector := firstNonEmpty(want.Model, want.Raw)
	model, level := resolve(selector)
	if want.Thinking != "" {
		level = want.Thinking
	}
	if model == "" {
		hostCtx, cancel := context.WithTimeout(ctx, hostModelsTimeout)
		defer cancel()
		host, err := loadMachineModels(hostCtx, remote, true)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("cannot tell which models %s has a login for: %w", machine, err)
		}
		if len(host.Catalog) == 0 {
			return nil, nil, nil, fmt.Errorf("this machine's omp names no model for %q, and omp on %s lists no model it has a login for, so nothing was copied or started. Pass model as provider/id, or log in on %s with `omp login <provider>`", firstNonEmpty(selector, defaultModelSelector), machine, machine)
		}
		return nil, nil, []string{fmt.Sprintf("This machine's omp names no model for %q, so the settings on %s decide which model runs, and it gets no model access from here.", firstNonEmpty(selector, defaultModelSelector), machine)}, nil
	}
	admitted := func(candidate string) *modelRule {
		for i := range want.Rules {
			if !want.Rules[i].admits(candidate) {
				return &want.Rules[i]
			}
		}
		return nil
	}
	if rule := admitted(model); rule != nil {
		return nil, nil, nil, fmt.Errorf("%s resolves to %s here, but %s allows only %s", firstNonEmpty(selector, "the default model"), model, rule.Source, strings.Join(rule.Patterns, ", "))
	}

	ids := []string{model}
	need := func(candidate string) bool {
		if candidate == "" || admitted(candidate) != nil {
			return false
		}
		if !slices.Contains(ids, candidate) {
			ids = append(ids, candidate)
		}
		return true
	}
	chains := map[string][]string{}
	switch want.Plan.Policy {
	case fallbackNone:
	case "", fallbackChain:
		role := "default"
		if name := strings.TrimPrefix(modelBase(want.Raw), "@"); want.Model == "" && name != "" {
			role = name
		}
		for _, key := range []string{model, role} {
			var kept []string
			for _, entry := range hub.FallbackChains[key] {
				if candidate, level := resolve(entry); need(candidate) {
					kept = append(kept, withLevel(candidate, level))
				}
			}
			if len(kept) > 0 {
				chains[key] = kept
				break
			}
		}
	default:
		for _, entry := range strings.Split(want.Plan.Policy, ",") {
			candidate, _ := resolve(entry)
			need(candidate)
		}
	}
	roles := map[string]string{}
	names := make([]string, 0, len(hub.Roles))
	for name := range hub.Roles {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if nonChatRoles[name] {
			continue
		}
		if candidate, level := resolve(hub.Roles[name]); need(candidate) {
			roles[name] = withLevel(candidate, level)
		}
	}
	if len(ids) > 200 {
		ids = ids[:200]
	}

	hostCtx, cancel := context.WithTimeout(ctx, hostModelsTimeout)
	available, err := hostModelAccess(hostCtx, remote, ids)
	cancel()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("cannot tell which models %s has a login for: %w", machine, err)
	}
	access := &modelAccess{Model: withLevel(model, level)}
	if slices.Contains(available, model) {
		var warnings []string
		if lacking := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return slices.Contains(available, id) }); len(lacking) > 0 {
			warnings = []string{fmt.Sprintf("%s has no login for %s, which subagents or fallbacks of this job may ask for.", machine, strings.Join(lacking, ", "))}
		}
		for key, chain := range chains {
			chain = slices.DeleteFunc(chain, func(entry string) bool { return !slices.Contains(available, modelBase(entry)) })
			if len(chain) > 0 {
				if access.Chains == nil {
					access.Chains = map[string][]string{}
				}
				access.Chains[key] = chain
			}
		}
		return access, nil, warnings, nil
	}

	served := map[string]bool{}
	for _, candidate := range hubModels(ctx, true).Catalog {
		served[candidate.Selector] = true
	}
	refusal := func(cause error) error {
		provider, _, _ := strings.Cut(model, "/")
		message := fmt.Sprintf("%s has no login for %s and this machine has none it can pass on, so nothing was copied or started. Log in on %s with `omp login %s`, or on this machine with `omp login %s` (an API key in the environment alone is not enough here)", machine, model, machine, provider, provider)
		if cause != nil {
			return fmt.Errorf("%s: %w", message, cause)
		}
		return errors.New(message)
	}
	if !served[model] {
		return nil, nil, nil, refusal(nil)
	}
	var passed, lacking []string
	for _, id := range ids {
		if served[id] {
			passed = append(passed, id)
		} else {
			lacking = append(lacking, id)
		}
	}
	var lease *gatewayLease
	for lease == nil {
		leaseCtx, cancel := context.WithTimeout(ctx, gatewayAcquireTimeout)
		lease, err = hubGateway().Acquire(leaseCtx, jobID, passed)
		cancel()
		var missing *gatewayMissingModelError
		switch {
		case err == nil:
		case errors.As(err, &missing) && missing.Model == model:
			return nil, nil, nil, refusal(err)
		case errors.As(err, &missing) && slices.Contains(passed, missing.Model):
			passed = slices.DeleteFunc(passed, func(id string) bool { return id == missing.Model })
			lacking = append(lacking, missing.Model)
		default:
			return nil, nil, nil, hubFault{fmt.Errorf("%s has no login for %s, and this machine's model gateway could not start: %w", machine, model, err)}
		}
	}
	access.Gateway = passed
	for name, value := range roles {
		if slices.Contains(passed, modelBase(value)) {
			if access.Roles == nil {
				access.Roles = map[string]string{}
			}
			access.Roles[name] = value
		}
	}
	for key, chain := range chains {
		chain = slices.DeleteFunc(chain, func(entry string) bool { return !slices.Contains(passed, modelBase(entry)) })
		if len(chain) > 0 {
			if access.Chains == nil {
				access.Chains = map[string][]string{}
			}
			access.Chains[key] = chain
		}
	}
	var warnings []string
	if len(lacking) > 0 {
		warnings = []string{fmt.Sprintf("Neither %s nor this machine can provide %s, which subagents or fallbacks of this job may ask for.", machine, strings.Join(lacking, ", "))}
	}
	return access, lease, warnings, nil
}

var (
	modelGatewayMu     sync.Mutex
	globalModelGateway *modelGateway
)

// hubGateway is the one gateway of this hub.
func hubGateway() *modelGateway {
	modelGatewayMu.Lock()
	defer modelGatewayMu.Unlock()
	if globalModelGateway == nil {
		globalModelGateway = newModelGateway(syncDataDir())
	}
	return globalModelGateway
}

var (
	hubStopping atomic.Bool
	// hubStopLimit bounds what stopping the gateway may take.
	hubStopLimit = 3 * time.Second
)

// claimsNothing says that the hub is stopping, and every claimer asks it: such a hub takes up
// nothing that waits on record and records no failure to start. What waits stays waiting; a job
// that was preparing is ended by the next start unless it is held.
func claimsNothing() bool { return hubStopping.Load() }

// closeGatewayOnStop ends the gateway's servers when the hub is told to stop, on a system where they
// would outlive it. It does not take longer than hubStopLimit or wait past a second signal, and
// nothing is claimed or launched meanwhile.
func closeGatewayOnStop(stopped <-chan os.Signal, exit func(int)) {
	<-stopped
	modelGatewayMu.Lock()
	gateway, orphans := globalModelGateway, gatewayLeavesOrphans
	modelGatewayMu.Unlock()
	if gateway != nil && orphans {
		hubStopping.Store(true)
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			gateway.Close()
		}()
		select {
		case <-closed:
		case <-stopped:
		case <-time.After(hubStopLimit):
		}
	}
	exit(0)
}

// pruneModelGateway drops what an earlier hub left for jobs that are over, and its servers.
func pruneModelGateway(store *JobStore) {
	gateway := hubGateway()
	goSync(func() {
		gateway.Prune(func(jobID string) bool {
			job := store.get(jobID)
			if job == nil {
				return false
			}
			job.mu.RLock()
			defer job.mu.RUnlock()
			return job.Status == "running"
		})
	})
}

var allocatedPortPattern = regexp.MustCompile(`^Allocated port (\d+) for remote forward to `)

// forwardStderr copies the stderr of an ssh with a remote forward into the job's log, and reads from it
// the port ssh allocated on the host.
type forwardStderr struct {
	read, write *os.File
	port        chan int
	done        chan struct{}
	said        tailBuffer
}

func forwardArgs(addr string) []string {
	return []string{
		// A shared connection would own the forward, and a quiet config would hide the port.
		"-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "LogLevel=INFO",
		"-o", "ExitOnForwardFailure=yes", "-R", "0:" + addr,
	}
}

func newForwardStderr(cmd *exec.Cmd) (*forwardStderr, error) {
	read, write, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = write
	return &forwardStderr{read: read, write: write, port: make(chan int, 1), done: make(chan struct{}), said: tailBuffer{max: hostMessageLimit}}, nil
}

// start copies until ssh and everything that inherited its stderr closed it. It runs once ssh started.
func (f *forwardStderr) start(log *os.File) {
	f.write.Close()
	go func() {
		defer close(f.done)
		defer f.read.Close()
		var line []byte
		found := false
		buf := make([]byte, 4096)
		for {
			n, err := f.read.Read(buf)
			if n > 0 {
				chunk := buf[:n]
				_, _ = log.Write(chunk)
				f.said.Write(chunk)
				for !found && len(chunk) > 0 {
					at := bytes.IndexByte(chunk, '\n')
					if at < 0 {
						// The line sought is short; a longer one is not it.
						if len(line) < 512 {
							line = append(line, chunk...)
						}
						break
					}
					line = append(line, chunk[:at]...)
					chunk = chunk[at+1:]
					if match := allocatedPortPattern.FindSubmatch(line); match != nil {
						if port, err := strconv.Atoi(string(match[1])); err == nil && port > 0 && port <= 65535 {
							f.port <- port
							found = true
						}
					}
					line = line[:0]
				}
			}
			if err != nil {
				return
			}
		}
	}()
}

// discard closes the pipe of an ssh that never started.
func (f *forwardStderr) discard() {
	f.write.Close()
	f.read.Close()
}

// awaitPort returns the port ssh listens on at the host.
func (f *forwardStderr) awaitPort(ctx context.Context, machine string, limit time.Duration) (int, error) {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	var cause string
	select {
	case port := <-f.port:
		return port, nil
	case <-f.done:
		select {
		case port := <-f.port:
			return port, nil
		default:
		}
		cause = "ssh ended"
	case <-timer.C:
		cause = fmt.Sprintf("ssh named no port within %s", limit)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	said := hostText(f.said.String())
	if strings.Contains(said, "remote port forwarding failed") {
		return 0, fmt.Errorf("the sshd on %s refused the port forward the model gateway needs: set `AllowTcpForwarding yes` (or `remote`) in its sshd_config, then launch again. ssh said: %s", machine, said)
	}
	if said != "" {
		cause += ": " + said
	}
	return 0, &hostUnreachable{Op: "launch", Err: errors.New(cause)}
}

// finish waits for the rest of ssh's stderr to reach the log, after ssh is gone.
func (f *forwardStderr) finish() {
	select {
	case <-f.done:
	case <-time.After(deadlineGrace):
		f.read.Close()
		<-f.done
	}
}

// accessKept is the model access of the job this omp continues or belongs to.
func (spec jobSpec) accessKept() *modelAccess {
	if spec.attach != nil {
		job := spec.attach.job
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.Sync.Access
	}
	return spec.Sync.prior.Access
}

// context is the one an omp start of this launch may wait under.
func (spec jobSpec) context() context.Context {
	if spec.ctx != nil {
		return spec.ctx
	}
	return context.Background()
}

// gatewayLease returns the lease of one omp start: the launch's own for the first, else a new one.
func (spec jobSpec) gatewayLease(jobID string, access *modelAccess) (*gatewayLease, error) {
	if spec.lease != nil && !spec.lease.movedAway() {
		return spec.lease, nil
	}
	ctx, cancel := context.WithTimeout(spec.context(), gatewayAcquireTimeout)
	defer cancel()
	lease, err := hubGateway().Acquire(ctx, jobID, access.Gateway)
	if err != nil {
		return nil, fmt.Errorf("the model gateway on this machine gave the job no access: %w", err)
	}
	return lease, nil
}

func (a *workerAttach) running() bool {
	a.job.mu.RLock()
	defer a.job.mu.RUnlock()
	return a.job.Status == "running" && !a.job.endingLocked()
}

// remoteConnectLimit is how long ssh gets to connect and set up a forward.
func remoteConnectLimit(target *remoteMachine) time.Duration {
	connect := 10 * time.Second
	if target.ProxyCommand != "" || target.FactoryComputer != "" {
		connect = 90 * time.Second
	}
	return connect + hostHelloTimeout
}
