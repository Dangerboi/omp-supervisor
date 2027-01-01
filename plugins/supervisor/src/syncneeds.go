package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"
)

// lacksNeeds refuses a launch on a host the caller named. Programs can be installed there; Other are operating systems,
// tags, and names no program has.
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
	machines, err := loadRemoteMachines()
	if err != nil {
		return err
	}
	// A need looks the same whether it is a tag or a program: what some host is tagged with is not for installing.
	known := map[string]bool{}
	for alias, machine := range machines {
		others, err := parseTags(machine.Tags, alias)
		if err != nil {
			continue
		}
		for _, tag := range others {
			known[tag] = true
		}
	}
	host := hostCandidate{Machine: spec.Machine, Platform: canonicalPlatform(l.hello.Platform), Tags: tags}
	lacking := slices.DeleteFunc(needs, host.meets)
	isProgram := func(need string) bool {
		return !slices.Contains(osNeeds, need) && !known[need] && toolName.MatchString(need)
	}
	var asked []string
	for _, need := range lacking {
		// A tag of another host may be a program here all the same.
		if !slices.Contains(osNeeds, need) && toolName.MatchString(need) {
			asked = append(asked, need)
		}
	}
	// The launcher looks up at most 64 at once.
	for some := range slices.Chunk(asked, 64) {
		hello, err := probeHost(l.ctx, spec.Machine, remote, some...)
		if err != nil {
			return err
		}
		host.Tools = append(host.Tools, hello.Tools...)
	}
	lacking = slices.DeleteFunc(lacking, host.meets)
	if len(lacking) == 0 {
		return nil
	}
	refusal := &lacksNeeds{Machine: spec.Machine}
	for _, need := range lacking {
		if isProgram(need) {
			refusal.Programs = append(refusal.Programs, need)
			continue
		}
		// Free text of a committed file, for a dialog and a model to read.
		if !toolName.MatchString(need) {
			if runes := []rune(need); len(runes) > 64 {
				need = string(runes[:64]) + "…"
			}
			need = strconv.Quote(need)
		}
		refusal.Other = append(refusal.Other, need)
	}
	return refusal
}

// runRefusal tells the plugin what a named host lacks, so that it can ask its user.
func runRefusal(ctx context.Context, err error) *mcp.CallToolResult {
	refusal := toolError(ctx, err)
	if lacks := (*lacksNeeds)(nil); errors.As(err, &lacks) {
		refusal.StructuredContent = map[string]any{"lacks": lacks}
	}
	return refusal
}
