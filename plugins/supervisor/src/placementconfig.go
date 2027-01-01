package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
)

type placementConfig struct {
	groups agentGroups
	// machines has every SSH omp host and this machine.
	machines map[string]machinePlacement
	set      bool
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

// For the parsers below a nil value was not set, where names the file and the entry, and every error adds the key.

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
	fields, err := configObject(raw, where, "agents", "min_free_mb", "min_free_disk_mb", "max_cpu_percent")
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
	if value, ok := fields["min_free_disk_mb"]; ok {
		if err := wholeNumber(value, &limits.MinFreeDiskMB, 0); err != nil {
			return limits, fmt.Errorf(`%s: "min_free_disk_mb" %w`, where, err)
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

// A group that groups does not define is refused: a typo would lift the shared limit.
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

type machinePlacement struct {
	Limits hostLimits
	Group  string
	Tags   []string
}

// "local" of the private file has the keys a machine has in machines.json.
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
	// This machine's own disk is not measured.
	var limits map[string]json.RawMessage
	if json.Unmarshal(fields["limits"], &limits) == nil && limits["min_free_disk_mb"] != nil {
		return local, fmt.Errorf(`%s: "limits": "min_free_disk_mb" is read for SSH omp hosts only`, where)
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
