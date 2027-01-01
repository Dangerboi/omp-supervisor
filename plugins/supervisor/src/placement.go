package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

type hostLimits struct {
	Agents, MinFreeMB, MinFreeDiskMB int
	MaxCPUPercent                    float64
}

var defaultHostLimits = hostLimits{Agents: 32, MinFreeMB: 4096, MinFreeDiskMB: 10240, MaxCPUPercent: 80}

type agentGroups struct {
	limits map[string]int
	of     map[string]string
}

var osNeeds = []string{"linux", "darwin", "win32"}

type placementRequest struct {
	// Needs are tags, operating systems or tools.
	Needs []string
}

type hostCandidate struct {
	Machine, Platform string
	Tags, Tools       []string
	Unreachable       string
	// Unusable is why a host that answered cannot be placed on at all.
	Unusable string
	Refused  string
	Skipped  bool
	NoModel  string
	HasRepo  bool
	Limits   hostLimits
	History  loadHistory
}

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

// Machine is "" when no host fits.
type placement struct {
	Machine string        `json:"machine"`
	Reason  string        `json:"reason"`
	LeftOut []leftOutHost `json:"left_out"`
}

func (c *hostCandidate) meets(need string) bool {
	if slices.Contains(osNeeds, need) {
		return need == c.Platform
	}
	return slices.Contains(c.Tags, need) || slices.Contains(c.Tools, need)
}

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

func (c *hostCandidate) diskTooFull(now time.Time) string {
	load, _ := c.History.latest(now)
	return load.tooFull(c.Limits)
}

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
	// Not "full": a disk does not empty itself, so no job waits for it.
	if reason := c.diskTooFull(now); reason != "" {
		return "too little disk space: " + reason, leftOther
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

func (p placement) leftFor(kind leftKind) bool {
	return slices.ContainsFunc(p.LeftOut, func(host leftOutHost) bool { return host.kind == kind })
}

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

// running is called under the lock and must not call back into the reservations. The reservation is nil when no
// host fits; it ends with release, with ctx while no job is attached, or when its job is counted.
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

// The place counts until running reports the job, so it may be attached before the job is saved.
func (r *reservation) attach(jobID string) {
	r.set.mu.Lock()
	defer r.set.mu.Unlock()
	r.job = jobID
	r.set.held[r] = struct{}{}
}

func (r *reservation) release() {
	r.set.mu.Lock()
	defer r.set.mu.Unlock()
	delete(r.set.held, r)
}
