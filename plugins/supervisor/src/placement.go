package main

import (
	"context"
	"fmt"
	"slices"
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

// leftKind sorts why a host is left out, for the launches that wait or fail by it.
type leftKind int

const (
	leftOther leftKind = iota
	leftFull
	leftUnreachable
)

type leftOutHost struct {
	Machine string `json:"machine"`
	Reason  string `json:"reason"`
	// Not sent out or saved: it is only asked of a choice just made.
	kind leftKind
}

// placement is the outcome of one choice; Machine is "" when no host fits.
type placement struct {
	Machine string        `json:"machine"`
	Reason  string        `json:"reason"`
	LeftOut []leftOutHost `json:"left_out"`
}

// meets reports whether the host meets a need: its operating system, or else a tag or a tool.
func (c *hostCandidate) meets(need string) bool {
	if slices.Contains(osNeeds, need) {
		return need == c.Platform
	}
	return slices.Contains(c.Tags, need) || slices.Contains(c.Tools, need)
}

// full says why the host has no room now, or "".
func (c *hostCandidate) full(used map[string]int, groups agentGroups, now time.Time) string {
	if reason := c.History.full(c.Limits, now); reason != "" {
		return reason
	}
	if n := used[c.Machine]; n >= c.Limits.Agents {
		return fmt.Sprintf("agent limit reached (%d of %d in use)", n, c.Limits.Agents)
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
				return fmt.Sprintf("agent limit of group %q reached (%d of %d in use)", group, n, limit)
			}
		}
	}
	return ""
}

// leftOut says why the host cannot take the job, or "" when it can.
func (c *hostCandidate) leftOut(req placementRequest, used map[string]int, groups agentGroups, now time.Time) (string, leftKind) {
	if c.Unreachable != "" {
		return "unreachable: " + c.Unreachable, leftUnreachable
	}
	if c.Unusable != "" {
		return c.Unusable, leftOther
	}
	if reason := c.full(used, groups, now); reason != "" {
		return "full: " + reason, leftFull
	}
	if c.Refused != "" {
		return "refused by policy: " + c.Refused, leftOther
	}
	if c.Skipped {
		return "skipped for this session", leftOther
	}
	missing := slices.DeleteFunc(slices.Clone(req.Needs), c.meets)
	if len(missing) > 0 {
		return "lacks the needs: " + strings.Join(missing, ", "), leftOther
	}
	if c.NoModel != "" {
		return "no model access: " + c.NoModel, leftOther
	}
	return "", leftOther
}

// leftFor reports whether a host was left out for a reason of that kind.
func (p placement) leftFor(kind leftKind) bool {
	return slices.ContainsFunc(p.LeftOut, func(host leftOutHost) bool { return host.kind == kind })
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
		if reason, kind := c.leftOut(req, used, groups, now); reason != "" {
			result.LeftOut = append(result.LeftOut, leftOutHost{c.Machine, reason, kind})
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

// counts is the number of agents on each machine. A choice of hosts adds the reserved places to it,
// so as not to overbook; this machine's own room and the host table go by the running agents alone.
func (a runningAgents) counts() map[string]int {
	counts := map[string]int{}
	for machine, holders := range a {
		for _, n := range holders {
			counts[machine] += n
		}
	}
	return counts
}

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
	used := agents.counts()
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
