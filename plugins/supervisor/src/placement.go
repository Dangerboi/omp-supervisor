package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// hostLimits is what makes a host full.
type hostLimits struct {
	Agents, MinFreeMB int
	MaxCPUPercent     float64
}

var defaultHostLimits = hostLimits{Agents: 32, MinFreeMB: 4096, MaxCPUPercent: 80}

// agentGroups is the shared agent limits, and the group of every configured machine, also of one
// that is no candidate.
type agentGroups struct {
	limits map[string]int
	of     map[string]string
}

var osNeeds = []string{"linux", "darwin", "win32"}

type placementRequest struct {
	// Needs are tags, operating systems or tools.
	Needs []string
}

// hostCandidate is what is known about one host at the time of a choice. The reasons are "" or
// false when nothing speaks against it.
type hostCandidate struct {
	Machine, Platform string
	Tags, Tools       []string
	Unreachable       string
	// Unusable is why a host that answered cannot be placed on at all.
	Unusable string
	Refused  string
	// broken is a file of the user's that could not be read, which ends the whole choice.
	broken  error
	Skipped bool
	NoModel string
	HasRepo bool
	Limits  hostLimits
	History loadHistory
}

type leftOutHost struct {
	Machine string `json:"machine"`
	Reason  string `json:"reason"`
}

// placement is the outcome of one choice; Machine is "" when no host fits.
type placement struct {
	Machine string        `json:"machine"`
	Reason  string        `json:"reason"`
	LeftOut []leftOutHost `json:"left_out"`
}

func (c *hostCandidate) lacks(needs []string) []string {
	var missing []string
	for _, need := range needs {
		if slices.Contains(osNeeds, need) {
			if need != c.Platform {
				missing = append(missing, need)
			}
		} else if !slices.Contains(c.Tags, need) && !slices.Contains(c.Tools, need) {
			missing = append(missing, need)
		}
	}
	return missing
}

func (c *hostCandidate) leftOut(req placementRequest, used map[string]int, groups agentGroups, now time.Time) string {
	if c.Unreachable != "" {
		return "unreachable: " + c.Unreachable
	}
	if c.Unusable != "" {
		return c.Unusable
	}
	if reason := c.History.full(c.Limits, now); reason != "" {
		return "full: " + reason
	}
	if n := used[c.Machine]; n >= c.Limits.Agents {
		return fmt.Sprintf("full: agent limit reached (%d of %d in use)", n, c.Limits.Agents)
	}
	if group := groups.of[c.Machine]; group != "" {
		if limit, ok := groups.limits[group]; ok {
			n := 0
			for machine, member := range groups.of {
				if member == group {
					n += used[machine]
				}
			}
			if n >= limit {
				return fmt.Sprintf("full: agent limit of group %q reached (%d of %d in use)", group, n, limit)
			}
		}
	}
	if c.Refused != "" {
		return "refused by policy: " + c.Refused
	}
	if c.Skipped {
		return "skipped for this session"
	}
	if missing := c.lacks(req.Needs); len(missing) > 0 {
		return "lacks the needs: " + strings.Join(missing, ", ")
	}
	if c.NoModel != "" {
		return "no model access: " + c.NoModel
	}
	return ""
}

// choosePlacement takes the agents already on each machine. Among the hosts that can take the job
// it prefers one holding the repository, then the lowest share of the agent limit in use, then the
// most free memory, then the earlier candidate.
func choosePlacement(req placementRequest, candidates []hostCandidate, used map[string]int, groups agentGroups, now time.Time) placement {
	result := placement{LeftOut: []leftOutHost{}}
	var best *hostCandidate
	bestFree := 0
	for i := range candidates {
		c := &candidates[i]
		if reason := c.leftOut(req, used, groups, now); reason != "" {
			result.LeftOut = append(result.LeftOut, leftOutHost{c.Machine, reason})
			continue
		}
		load, _ := c.History.latest(now)
		free := load.MemAvailableMB
		if best != nil {
			if c.HasRepo != best.HasRepo {
				if !c.HasRepo {
					continue
				}
			} else if share, lead := used[c.Machine]*best.Limits.Agents, used[best.Machine]*c.Limits.Agents; share > lead || share == lead && free <= bestFree {
				continue
			}
		}
		best, bestFree = c, free
	}
	if best == nil {
		return result
	}
	result.Machine = best.Machine
	result.Reason = fmt.Sprintf("%d of %d agents in use", used[best.Machine], best.Limits.Agents)
	if _, ok := best.History.latest(now); ok {
		result.Reason += fmt.Sprintf(", %d MB of memory available", bestFree)
	}
	if best.HasRepo {
		result.Reason = "holds a copy of the repository, " + result.Reason
	}
	return result
}

// runningAgents is the agents on each machine by who holds them: a job with its running subagents,
// or a session with those it reports.
type runningAgents map[string]map[string]int

// reservations keeps the places that are chosen and not yet visible as running agents. It lives in
// memory only: after a restart the saved jobs are all that counts.
type reservations struct {
	mu   sync.Mutex
	held map[*reservation]struct{}
}

type reservation struct {
	set          *reservations
	ctx          context.Context
	machine, job string
}

// reserve counts and chooses under one lock, so launches at once cannot overbook. running is called
// under that lock and must not call back into the reservations. The reservation is nil when no host
// fits; it ends with release, with ctx while no job is attached, or when its job is counted.
func (s *reservations) reserve(ctx context.Context, req placementRequest, candidates []hostCandidate, groups agentGroups, running func() runningAgents, now time.Time) (placement, *reservation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	agents := running()
	used := map[string]int{}
	for machine, holders := range agents {
		for _, n := range holders {
			used[machine] += n
		}
	}
	for r := range s.held {
		_, counted := agents[r.machine][r.job]
		switch {
		case r.job == "" && r.ctx.Err() != nil, r.job != "" && counted:
			delete(s.held, r)
		default:
			used[r.machine]++
		}
	}
	chosen := choosePlacement(req, candidates, used, groups, now)
	if chosen.Machine == "" {
		return chosen, nil
	}
	r := &reservation{set: s, ctx: ctx, machine: chosen.Machine}
	if s.held == nil {
		s.held = map[*reservation]struct{}{}
	}
	s.held[r] = struct{}{}
	return chosen, r
}

// attach binds the place to a job, which the context no longer ends. The place counts until
// running reports the job, so it may be attached before the job is saved.
func (r *reservation) attach(jobID string) {
	r.set.mu.Lock()
	defer r.set.mu.Unlock()
	r.job = jobID
	r.set.held[r] = struct{}{}
}

// keep takes the place off the context it was reserved with, for a launch that now owns it.
func (r *reservation) keep() {
	r.set.mu.Lock()
	defer r.set.mu.Unlock()
	r.ctx = context.Background()
}

// release frees the place. A job that ends calls it too, in case it was never counted.
func (r *reservation) release() {
	r.set.mu.Lock()
	defer r.set.mu.Unlock()
	delete(r.set.held, r)
}

// The parsers below read one value of a config file. A nil value was not set. where names the file
// and the entry; every error adds the key.

// configObject reads an object and refuses a key that is not allowed.
func configObject(raw json.RawMessage, where string, allowed ...string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := decodeValue(raw, &fields, "a JSON object"); err != nil {
		return nil, fmt.Errorf("%s %w", where, err)
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if !slices.Contains(allowed, name) {
			return nil, fmt.Errorf("%s: unknown key %q", where, name)
		}
	}
	return fields, nil
}

func wholeNumber(raw json.RawMessage, into *int, least int) error {
	want := fmt.Sprintf("a whole number of at least %d", least)
	if err := decodeValue(raw, into, want); err != nil {
		return err
	}
	if *into < least {
		return errors.New("must be " + want)
	}
	return nil
}

func parseLimits(raw json.RawMessage, where string) (hostLimits, error) {
	limits := defaultHostLimits
	if raw == nil {
		return limits, nil
	}
	where += `: "limits"`
	fields, err := configObject(raw, where, "agents", "min_free_mb", "max_cpu_percent")
	if err != nil {
		return limits, err
	}
	if value, ok := fields["agents"]; ok {
		if err := wholeNumber(value, &limits.Agents, 1); err != nil {
			return limits, fmt.Errorf(`%s: "agents" %w`, where, err)
		}
	}
	if value, ok := fields["min_free_mb"]; ok {
		if err := wholeNumber(value, &limits.MinFreeMB, 0); err != nil {
			return limits, fmt.Errorf(`%s: "min_free_mb" %w`, where, err)
		}
	}
	if value, ok := fields["max_cpu_percent"]; ok {
		const want = "a number above 0 and at most 100"
		err := decodeValue(value, &limits.MaxCPUPercent, want)
		if err == nil && (limits.MaxCPUPercent <= 0 || limits.MaxCPUPercent > 100) {
			err = errors.New("must be " + want)
		}
		if err != nil {
			return limits, fmt.Errorf(`%s: "max_cpu_percent" %w`, where, err)
		}
	}
	return limits, nil
}

// parseGroups reads the groups of the private file into their shared agent limits.
func parseGroups(raw json.RawMessage, where string) (map[string]int, error) {
	if raw == nil {
		return nil, nil
	}
	where += `: "groups"`
	var entries map[string]json.RawMessage
	if err := decodeValue(raw, &entries, "a JSON object"); err != nil {
		return nil, fmt.Errorf("%s %w", where, err)
	}
	groups := map[string]int{}
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		at := where + ": " + strconv.Quote(name)
		if name == "" {
			return nil, fmt.Errorf("%s: a group needs a name", at)
		}
		fields, err := configObject(entries[name], at, "agents")
		if err != nil {
			return nil, err
		}
		var limit int
		if err := wholeNumber(fields["agents"], &limit, 1); err != nil {
			return nil, fmt.Errorf(`%s: "agents" %w`, at, err)
		}
		groups[name] = limit
	}
	return groups, nil
}

// parseGroup refuses a group that groups does not define: a typo would lift the shared limit.
func parseGroup(raw json.RawMessage, where string, groups map[string]int) (string, error) {
	if raw == nil {
		return "", nil
	}
	var name string
	if err := decodeValue(raw, &name, "the name of a group"); err != nil {
		return "", fmt.Errorf(`%s: "group" %w`, where, err)
	}
	if _, ok := groups[name]; !ok {
		return "", fmt.Errorf(`%s: "group" names %q, which "groups" in %s does not define`, where, name, reposFile())
	}
	return name, nil
}

func parseTags(raw json.RawMessage, where string) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	const want = "a list of non-empty strings"
	var tags []string
	err := decodeValue(raw, &tags, want)
	if err == nil && slices.Contains(tags, "") {
		err = errors.New("must be " + want)
	}
	if err != nil {
		return nil, fmt.Errorf(`%s: "tags" %w`, where, err)
	}
	return tags, nil
}

// machinePlacement is what the config says about placing on one machine.
type machinePlacement struct {
	Limits hostLimits
	Group  string
	Tags   []string
}

// parseLocal reads "local" of the private file: the keys a machine has in machines.json.
func parseLocal(raw json.RawMessage, where string, groups map[string]int) (machinePlacement, error) {
	local := machinePlacement{Limits: defaultHostLimits}
	if raw == nil {
		return local, nil
	}
	where += `: "local"`
	fields, err := configObject(raw, where, "limits", "group", "tags")
	if err != nil {
		return local, err
	}
	if local.Limits, err = parseLimits(fields["limits"], where); err != nil {
		return local, err
	}
	if local.Group, err = parseGroup(fields["group"], where, groups); err != nil {
		return local, err
	}
	local.Tags, err = parseTags(fields["tags"], where)
	return local, err
}

const (
	offloadWhenFull    = "when_full"
	offloadRemoteFirst = "remote_first"
	offloadOnRequest   = "on_request"
)

func parseOffload(raw json.RawMessage, where string) (string, error) {
	if raw == nil {
		return offloadWhenFull, nil
	}
	const want = `"when_full", "remote_first" or "on_request"`
	var mode string
	err := decodeValue(raw, &mode, want)
	if err == nil && mode != offloadWhenFull && mode != offloadRemoteFirst && mode != offloadOnRequest {
		err = errors.New("must be " + want)
	}
	if err != nil {
		return "", fmt.Errorf(`%s: "offload" %w`, where, err)
	}
	return mode, nil
}
