package main

import (
	"fmt"
	"slices"
	"strings"
)

// lacksNeeds refuses a launch on a host the caller named. Programs can be installed there; Other are operating systems and
// tags that cannot be a program's name.
type lacksNeeds struct {
	Machine  string   `json:"machine"`
	Programs []string `json:"programs,omitempty"`
	Other    []string `json:"other,omitempty"`
}

func (e *lacksNeeds) Error() string {
	text := fmt.Sprintf("%s lacks what this repository needs: %s. Nothing was started.", e.Machine, strings.Join(slices.Concat(e.Programs, e.Other), ", "))
	if len(e.Other) == 0 {
		return text + " Ask the user whether to install it there, or, only after they agreed, launch again with sync.allow_missing: true."
	}
	return text + " Name another machine, or ask the user and, only after they agreed, launch again with sync.allow_missing: true."
}

// checkNeeds is for a host the caller named: one the hub chose was chosen by its needs, and a continuation goes on where
// its checkout is. The host is asked again only for programs, so a repository without them costs no second connection.
func (l *preparedLaunch) checkNeeds(spec jobSpec, remote *remoteMachine, config *repoConfig) error {
	if l.held != nil || l.placement != nil || spec.Sync.AllowMissing || spec.Sync.Slot != "" || spec.Sync.prior != nil || spec.Sync.propose != nil {
		return nil
	}
	needs := slices.Compact(slices.Sorted(slices.Values(slices.Concat(config.Needs, spec.Sync.Needs))))
	if len(needs) == 0 {
		return nil
	}
	tags, err := parseTags(remote.Tags, spec.Machine)
	if err != nil {
		return err
	}
	host := hostCandidate{Machine: spec.Machine, Platform: canonicalPlatform(l.hello.Platform), Tags: tags}
	lacking := slices.DeleteFunc(needs, host.meets)
	isProgram := func(need string) bool { return !slices.Contains(osNeeds, need) && toolName.MatchString(need) }
	var programs []string
	for _, need := range lacking {
		if isProgram(need) {
			programs = append(programs, need)
		}
	}
	if len(programs) > 0 {
		hello, err := probeHost(l.ctx, spec.Machine, remote, programs...)
		if err != nil {
			return err
		}
		host.Tools = hello.Tools
		lacking = slices.DeleteFunc(lacking, host.meets)
	}
	if len(lacking) == 0 {
		return nil
	}
	refusal := &lacksNeeds{Machine: spec.Machine}
	for _, need := range lacking {
		if isProgram(need) {
			refusal.Programs = append(refusal.Programs, need)
		} else {
			refusal.Other = append(refusal.Other, need)
		}
	}
	return refusal
}
