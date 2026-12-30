package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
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

// jobConfig is the config of one omp start: base, the fallback plan's, then what --tools cannot say of the
// agent, then what this machine's model access adds. It leaves base unchanged and returns it when nothing
// is added.
func jobConfig(base map[string]any, agent *jobAgent, tools []string, access *modelAccess) map[string]any {
	out := map[string]any{}
	maps.Copy(out, base)
	if agent != nil {
		// No spawns keeps every tool from starting subagents. With a tool list, omp adds none of its own,
		// and the two searches that are off or automatic by default are on when listed: omp exits on a
		// listed tool it does not offer.
		if agent.NoSpawn {
			out["task"] = map[string]any{"maxRecursionDepth": 0}
		}
		if len(tools) > 0 {
			out["goal"] = map[string]any{"enabled": false}
			out["dev"] = map[string]any{"autoqa": false}
			if slices.Contains(tools, "ast_grep") {
				out["astGrep"] = map[string]any{"enabled": true}
			}
			if slices.Contains(tools, "find") {
				out["find"] = map[string]any{"enabled": "on"}
			}
		}
	}
	// Roles and chains of this machine, so that the host's own do not pick a model the gateway does not
	// serve.
	if access.throughGateway() {
		// The token covers no media model, and omp generates paid media on its own where it can.
		out["media"] = map[string]any{"enabled": false}
		if len(access.Roles) > 0 {
			out["modelRoles"] = access.Roles
		}
	}
	// The chains the call set itself stay.
	if access != nil && len(access.Chains) > 0 {
		retry := map[string]any{}
		if had, ok := out["retry"].(map[string]any); ok {
			maps.Copy(retry, had)
		}
		if _, set := retry["fallbackChains"]; !set {
			retry["fallbackChains"] = access.Chains
		}
		out["retry"] = retry
	}
	if len(out) == 0 {
		return base
	}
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

// hubServed is the models this machine's omp has a login for.
func hubServed(ctx context.Context) map[string]bool {
	served := map[string]bool{}
	for _, model := range hubModels(ctx, true).Catalog {
		served[model.Selector] = true
	}
	return served
}

// resolve is hubSelector with the destination's routing.
func (want modelWanted) resolve(ctx context.Context, selector string, roles map[string]string) (string, string) {
	model, level := hubSelector(ctx, selector, roles)
	if want.Destination != nil && model != "" {
		model = want.Destination.route(model)
	}
	return model, level
}

// forbidding is the first rule that keeps the model out, or nil.
func (want modelWanted) forbidding(model string) *modelRule {
	for i := range want.Rules {
		if !want.Rules[i].admits(model) {
			return &want.Rules[i]
		}
	}
	return nil
}

type modelRefusal int

const (
	modelFits     modelRefusal = iota
	modelRuledOut              // a rule keeps the model out
	modelNowhere               // neither the host nor this machine has a login for it
	modelUnnamed               // this machine names no model, and the host lists none
)

// modelFit says whether a job's model can run on a host, and how.
type modelFit struct {
	// Selector is what was asked, for messages. Model is "" when this machine names none for it, and
	// then the host's settings decide.
	Selector, Model, Level string
	// Available is which of the models asked about the host has a login for. A model that is not in it
	// runs only through this machine's gateway.
	Available []string
	Refusal   modelRefusal
	// Ruled says which rule refused the model.
	Ruled string
}

// fitModel is the one answer, for a launch and for the choice of a host, to whether the job's model can
// run there. roles are this machine's, serves is the models it has a login for, and has asks the host
// which of the given ones it has a login for. It takes no lease, so that every host can be asked.
func fitModel(ctx context.Context, remote *remoteMachine, want modelWanted, roles map[string]string, serves func() map[string]bool, has func(context.Context, []string) ([]string, error)) (modelFit, error) {
	fit := modelFit{Selector: firstNonEmpty(want.Model, want.Raw)}
	if want.Destination != nil && want.Model != "" && !isModelRoleSelector(want.Raw) {
		fit.Selector = want.Destination.route(want.Model)
	}
	fit.Model, fit.Level = want.resolve(ctx, fit.Selector, roles)
	if want.Thinking != "" {
		fit.Level = want.Thinking
	}
	if fit.Model == "" {
		ctx, cancel := context.WithTimeout(ctx, hostModelsTimeout)
		defer cancel()
		host, err := loadMachineModels(ctx, remote, true)
		if err == nil && len(host.Catalog) == 0 {
			fit.Refusal = modelUnnamed
		}
		return fit, err
	}
	if rule := want.forbidding(fit.Model); rule != nil {
		fit.Refusal = modelRuledOut
		fit.Ruled = fmt.Sprintf("%s resolves to %s here, but %s allows only %s", firstNonEmpty(fit.Selector, "the default model"), fit.Model, rule.Source, strings.Join(rule.Patterns, ", "))
		return fit, nil
	}
	var err error
	fit.Available, err = has(ctx, []string{fit.Model})
	if err == nil && !slices.Contains(fit.Available, fit.Model) && !serves()[fit.Model] {
		fit.Refusal = modelNowhere
	}
	return fit, err
}

// refusalThere says why placement leaves the host out, or "".
func (fit modelFit) refusalThere() string {
	switch fit.Refusal {
	case modelRuledOut:
		return fit.Ruled
	case modelNowhere:
		return fmt.Sprintf("no login for %s there, and none on this machine to pass on", fit.Model)
	case modelUnnamed:
		return fmt.Sprintf("this machine's omp names no model for %q, and omp there lists none it has a login for", firstNonEmpty(fit.Selector, defaultModelSelector))
	}
	return ""
}

// jobModels is what a job on model may ask for: the model, its fallbacks and this machine's roles, as
// far as the rules admit them.
func jobModels(ctx context.Context, want modelWanted, hub machineModels, model string) (ids []string, chains map[string][]string, roles map[string]string) {
	ids = []string{model}
	need := func(candidate string) bool {
		if candidate == "" || want.forbidding(candidate) != nil {
			return false
		}
		if !slices.Contains(ids, candidate) {
			ids = append(ids, candidate)
		}
		return true
	}
	chains = map[string][]string{}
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
				if candidate, level := want.resolve(ctx, entry, hub.Roles); need(candidate) {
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
			candidate, _ := want.resolve(ctx, entry, hub.Roles)
			need(candidate)
		}
	}
	roles = map[string]string{}
	names := make([]string, 0, len(hub.Roles))
	for name := range hub.Roles {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if nonChatRoles[name] {
			continue
		}
		if candidate, level := want.resolve(ctx, hub.Roles[name], hub.Roles); need(candidate) {
			roles[name] = withLevel(candidate, level)
		}
	}
	if len(ids) > 200 {
		ids = ids[:200]
	}
	return ids, chains, roles
}

// chainsWithin keeps of each chain the entries whose model is one of models, and returns nil when none
// is left.
func chainsWithin(chains map[string][]string, models []string) map[string][]string {
	var out map[string][]string
	for key, chain := range chains {
		chain = slices.DeleteFunc(chain, func(entry string) bool { return !slices.Contains(models, modelBase(entry)) })
		if len(chain) > 0 {
			if out == nil {
				out = map[string][]string{}
			}
			out[key] = chain
		}
	}
	return out
}

// chooseModelAccess decides, before anything of the repository is copied, what the job's models run on:
// the host's login when it has the job's model, else a lease on this machine's gateway. A nil access
// means this machine names no model, and the host's settings decide as they do without sync.
func chooseModelAccess(ctx context.Context, remote *remoteMachine, machine, jobID string, want modelWanted) (*modelAccess, *gatewayLease, []string, error) {
	hub := hubModels(ctx, false)
	serves := sync.OnceValue(func() map[string]bool { return hubServed(ctx) })
	var ids []string
	var chains map[string][]string
	var roles map[string]string
	fit, err := fitModel(ctx, remote, want, hub.Roles, serves, func(ctx context.Context, asked []string) ([]string, error) {
		ids, chains, roles = jobModels(ctx, want, hub, asked[0])
		ctx, cancel := context.WithTimeout(ctx, hostModelsTimeout)
		defer cancel()
		return hostModelAccess(ctx, remote, ids)
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("cannot tell which models %s has a login for: %w", machine, err)
	}
	model, available := fit.Model, fit.Available
	refusal := func(cause error) error {
		provider, _, _ := strings.Cut(model, "/")
		message := fmt.Sprintf("%s has no login for %s and this machine has none it can pass on, so nothing was copied or started. Log in on %s with `omp login %s`, or on this machine with `omp login %s` (an API key in the environment alone is not enough here)", machine, model, machine, provider, provider)
		if cause != nil {
			return fmt.Errorf("%s: %w", message, cause)
		}
		return errors.New(message)
	}
	switch {
	case fit.Refusal == modelUnnamed:
		return nil, nil, nil, fmt.Errorf("this machine's omp names no model for %q, and omp on %s lists no model it has a login for, so nothing was copied or started. Pass model as provider/id, or log in on %s with `omp login <provider>`", firstNonEmpty(fit.Selector, defaultModelSelector), machine, machine)
	case model == "":
		return nil, nil, []string{fmt.Sprintf("This machine's omp names no model for %q, so the settings on %s decide which model runs, and it gets no model access from here.", firstNonEmpty(fit.Selector, defaultModelSelector), machine)}, nil
	case fit.Refusal == modelRuledOut:
		return nil, nil, nil, errors.New(fit.Ruled)
	case fit.Refusal == modelNowhere:
		return nil, nil, nil, refusal(nil)
	}

	access := &modelAccess{Model: withLevel(model, fit.Level)}
	if slices.Contains(available, model) {
		var warnings []string
		if lacking := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return slices.Contains(available, id) }); len(lacking) > 0 {
			warnings = []string{fmt.Sprintf("%s has no login for %s, which subagents or fallbacks of this job may ask for.", machine, strings.Join(lacking, ", "))}
		}
		access.Chains = chainsWithin(chains, available)
		return access, nil, warnings, nil
	}

	var passed, lacking []string
	for _, id := range ids {
		if serves()[id] {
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
	access.Chains = chainsWithin(chains, passed)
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

// gatewayLease returns the lease of one omp start: the launch's own for the first, else a new one.
func (spec jobSpec) gatewayLease(jobID string, access *modelAccess) (*gatewayLease, error) {
	if spec.lease != nil && !spec.lease.movedAway() {
		return spec.lease, nil
	}
	ctx, cancel := context.WithTimeout(spec.ctx, gatewayAcquireTimeout)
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
