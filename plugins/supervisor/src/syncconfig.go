package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	committedConfigName = ".omp-supervisor.json"
	maxCommittedConfig  = 64 << 10
	defaultMaxNewMB     = 100
)

// repoConfig is what one launch of a turned-on repository does, its commands chosen for the host.
type repoConfig struct {
	Setup, Check, EnvFile string
	// Land is "branch" for a repository whose work always waits on its branch.
	Land       string
	Needs      []string
	SecretScan bool
	HostCopies map[string]string
	MaxNewMB   int
	Source     string
}

var commandPlatforms = []string{"linux", "darwin", "win32", "default"}

// configKeys is one entry as written; a nil field was not set.
type configKeys struct {
	enabled, secretScan *bool
	setup, check        map[string]string
	needs               []string
	envFile             *string
	land                *string
	hostCopies          map[string]string
	maxNewMB            *int
	repairTries         *int
	// offload is when this repository's subagents run on another host, private only.
	offload   string
	proposals map[string]proposedRecord
	// name is the key the entry has in the private file.
	name string
}

func reposFile() string {
	if path := os.Getenv("SUPERVISOR_REPOS_FILE"); path != "" {
		return path
	}
	return filepath.Join(homeDir(), ".omp", "supervisor", "repos.json")
}

func decodeValue[T any](raw json.RawMessage, into *T, want string) error {
	if string(bytes.TrimSpace(raw)) == "null" || json.Unmarshal(raw, into) != nil {
		return fmt.Errorf("must be %s", want)
	}
	return nil
}

func decodeCommand(raw json.RawMessage) (map[string]string, error) {
	const want = `a command string, or an object of command strings with the keys linux, darwin, win32 and default`
	var one string
	if decodeValue(raw, &one, want) == nil {
		return map[string]string{"default": one}, checkConfigText(one)
	}
	var byPlatform map[string]json.RawMessage
	if err := decodeValue(raw, &byPlatform, want); err != nil {
		return nil, err
	}
	commands := map[string]string{}
	for _, platform := range slices.Sorted(maps.Keys(byPlatform)) {
		if !slices.Contains(commandPlatforms, platform) {
			return nil, fmt.Errorf("has the unknown platform %q; use linux, darwin, win32 or default", platform)
		}
		var command string
		if err := decodeValue(byPlatform[platform], &command, "a string"); err != nil {
			return nil, fmt.Errorf("%s %w", platform, err)
		}
		if err := checkConfigText(command); err != nil {
			return nil, fmt.Errorf("%s %w", platform, err)
		}
		commands[platform] = command
	}
	return commands, nil
}

func checkConfigText(value string) error {
	if strings.ContainsRune(value, 0) {
		return errors.New("must not contain a NUL byte")
	}
	return nil
}

// parseConfigKeys reads one entry. Every error names where it is and the key.
func parseConfigKeys(raw json.RawMessage, where string, committed bool) (*configKeys, error) {
	var fields map[string]json.RawMessage
	if err := decodeValue(raw, &fields, "a JSON object"); err != nil {
		return nil, fmt.Errorf("%s %w", where, err)
	}
	keys := &configKeys{}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		value := fields[name]
		var err error
		switch name {
		case "enabled", "secret_scan":
			if committed {
				return nil, fmt.Errorf("%s: %q cannot be set by a committed file; only the private %s turns sync on or the secret scan off", where, name, reposFile())
			}
			var flag bool
			if err = decodeValue(value, &flag, "true or false"); name == "enabled" {
				keys.enabled = &flag
			} else {
				keys.secretScan = &flag
			}
		case "host_copies":
			if committed {
				return nil, fmt.Errorf("%s: %q cannot be set by a committed file; folders of the user's hosts belong in the private %s", where, name, reposFile())
			}
			const want = `an object of a folder on that host for each machine name`
			if err = decodeValue(value, &keys.hostCopies, want); err == nil {
				for _, folder := range keys.hostCopies {
					if folder == "" || strings.ContainsAny(folder, "\x00\r\n") {
						err = fmt.Errorf("must be %s", want)
					}
				}
			}
		case "land":
			want := `"auto" or "branch"`
			if committed {
				want = `"branch": a committed file can only keep work from landing`
			}
			var land string
			if err = decodeValue(value, &land, want); err == nil && land != "branch" && (committed || land != "auto") {
				err = fmt.Errorf("must be %s", want)
			}
			keys.land = &land
		case "setup":
			keys.setup, err = decodeCommand(value)
		case "check":
			keys.check, err = decodeCommand(value)
		case "repair_tries":
			if committed {
				return nil, fmt.Errorf("%s: %q cannot be set by a committed file; how often an agent is run again is the user's to say in the private %s", where, name, reposFile())
			}
			want := fmt.Sprintf("a whole number from 0 to %d", maxRepairTries)
			var tries int
			if err = decodeValue(value, &tries, want); err == nil && (tries < 0 || tries > maxRepairTries) {
				err = fmt.Errorf("must be %s", want)
			}
			keys.repairTries = &tries
		case "proposed", "proposals":
			if committed {
				return nil, fmt.Errorf("%s: %q cannot be set by a committed file; it is the Supervisor's note in the private %s", where, name, reposFile())
			}
			if name == "proposed" {
				var flag bool
				err = decodeValue(value, &flag, "true or false")
			} else {
				err = decodeValue(value, &keys.proposals, "an object of the proposed commands for each platform")
			}
		case "offload":
			if committed {
				return nil, fmt.Errorf("%s: %q cannot be set by a committed file; where your subagents run is yours to say in the private %s", where, name, reposFile())
			}
			keys.offload, err = parseOffload(value, where)
			if err != nil {
				return nil, err
			}
		case "needs":
			err = decodeValue(value, &keys.needs, "a list of strings")
		case "env_file":
			var path string
			if err = decodeValue(value, &path, "a path as a string"); err == nil && strings.ContainsAny(path, "\x00\r\n") {
				err = errors.New("must be a path on one line")
			}
			keys.envFile = &path
		case "max_new_mb":
			var size int
			if err = decodeValue(value, &size, "a whole number above 0"); err == nil && size <= 0 {
				err = errors.New("must be a whole number above 0")
			}
			keys.maxNewMB = &size
		default:
			return nil, fmt.Errorf("%s: unknown key %q", where, name)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %q %w", where, name, err)
		}
	}
	return keys, nil
}

// repoFolder names a repository in the private file, so its linked worktrees share one entry.
func repoFolder(commonDir string) string {
	commonDir = filepath.Clean(commonDir)
	if filepath.Base(commonDir) == ".git" {
		return filepath.Dir(commonDir)
	}
	return commonDir
}

func resolvedPath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return path
}

// privateEntries reads the private file, which may not exist.
func privateEntries(file string) (map[string]json.RawMessage, error) {
	data, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cannot read the repo config %s: %w", file, err)
	}
	return decodeEntries(data, file)
}

func decodeEntries(data []byte, file string) (map[string]json.RawMessage, error) {
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("the repo config %s is not a JSON object of repository folders: %w", file, err)
	}
	return entries, nil
}

// privateEntry returns the entry of folder, or nil when the private file has none. Every entry is
// checked, so a mistake does not wait for the launch of its own repository.
func privateEntry(file, folder string) (*configKeys, error) {
	entry, err := findEntry(file, folder)
	return entry, unreadable(err)
}

func findEntry(file, folder string) (*configKeys, error) {
	entries, err := privateEntries(file)
	if err != nil {
		return nil, err
	}
	return findEntry(entries, file, folder)
}

// findEntry is what reading the private file accepts, so a writer asks it before it replaces the file.
func findEntry(entries map[string]json.RawMessage, file, folder string) (*configKeys, error) {
	wanted := resolvedPath(folder)
	var found *configKeys
	var foundKey string
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		// The hub's own settings, which placing reads.
		if key == "groups" || key == "local" {
			continue
		}
		where := file + ": " + strconv.Quote(key)
		path := key
		if rest, ok := strings.CutPrefix(key, "~/"); ok {
			path = filepath.Join(homeDir(), rest)
		}
		if !filepath.IsAbs(path) {
			return nil, fmt.Errorf("%s: the repository folder must be an absolute path or start with ~/", where)
		}
		keys, err := parseConfigKeys(entries[key], where, false)
		if err != nil {
			return nil, err
		}
		if path = filepath.Clean(path); path != folder && resolvedPath(path) != wanted {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("%s: %q and %q both name %s; keep one", file, foundKey, key, folder)
		}
		found, foundKey = keys, key
		found.name = key
	}
	return found, nil
}

// committedEntry reads the file from the snapshot commit, never from the disk.
func committedEntry(ctx context.Context, snap *repoSnapshot) (*configKeys, error) {
	where := committedConfigName + " (as committed to the snapshot)"
	listing, err := gitOutput(ctx, snap.Root, snap.env, "ls-tree", "-l", snap.Base, "--", committedConfigName)
	if err != nil || listing == "" {
		return nil, err
	}
	// <mode> <type> <id> <size>\t<name>
	fields := strings.Fields(listing)
	if len(fields) < 4 || fields[0] != "100644" && fields[0] != "100755" {
		return nil, fmt.Errorf("%s must be a regular file", where)
	}
	if size, err := strconv.Atoi(fields[3]); err != nil || size > maxCommittedConfig {
		return nil, fmt.Errorf("%s is larger than %d KiB", where, maxCommittedConfig>>10)
	}
	var data bytes.Buffer
	if err := runGit(ctx, snap.Root, snap.env, nil, &data, "cat-file", "blob", fields[2]); err != nil {
		return nil, err
	}
	if !json.Valid(data.Bytes()) {
		return nil, fmt.Errorf("%s is not valid JSON", where)
	}
	return parseConfigKeys(data.Bytes(), where, true)
}

// enabledEntry returns the private entry of a repository the user has turned on.
func enabledEntry(commonDir string) (*configKeys, error) {
	file, folder := reposFile(), repoFolder(commonDir)
	private, err := privateEntry(file, folder)
	if err != nil {
		return nil, err
	}
	if private == nil || private.enabled == nil || !*private.enabled {
		return nil, fmt.Errorf(`sync is not turned on for %s. Only the user turns it on, so ask them first. The entry is %q: {"enabled": true} in %s on the Supervisor host; a %s committed to the repository never turns it on`,
			folder, folder, file, committedConfigName)
	}
	return private, nil
}

// repoEnabled refuses a repository the user has not turned on, before anything of it is read.
func repoEnabled(commonDir string) error {
	_, err := enabledEntry(commonDir)
	return err
}

// loadRepoConfig refuses a repository the user has not turned on. A key of the private entry
// replaces the committed one.
func loadRepoConfig(ctx context.Context, snap *repoSnapshot, platform string) (*repoConfig, error) {
	file := reposFile()
	private, err := enabledEntry(snap.CommonDir)
	if err != nil {
		return nil, err
	}
	committed, err := committedEntry(ctx, snap)
	if err != nil {
		return nil, err
	}
	cfg := &repoConfig{SecretScan: true, MaxNewMB: defaultMaxNewMB, Source: file, HostCopies: private.hostCopies}
	layers := []*configKeys{private}
	if committed != nil {
		layers = []*configKeys{committed, private}
		cfg.Source += " and the committed " + committedConfigName
	}
	var setup, check map[string]string
	for _, keys := range layers {
		if keys.setup != nil {
			setup = keys.setup
		}
		if keys.check != nil {
			check = keys.check
		}
		if keys.needs != nil {
			cfg.Needs = keys.needs
		}
		if keys.land != nil {
			cfg.Land = *keys.land
		}
		if keys.envFile != nil {
			cfg.EnvFile = *keys.envFile
		}
		if keys.secretScan != nil {
			cfg.SecretScan = *keys.secretScan
		}
		if keys.maxNewMB != nil {
			cfg.MaxNewMB = *keys.maxNewMB
		}
	}
	cfg.Setup, cfg.Check = platformCommand(setup, platform), platformCommand(check, platform)
	// A proposal that failed on the unchanged branch is run no more, its setup neither.
	if private.untrusted(platform, "check", cfg.Check) {
		cfg.Check = ""
		if private.wrote(platform, "setup", cfg.Setup) {
			cfg.Setup = ""
		}
	}
	if private.untrusted(platform, "setup", cfg.Setup) {
		cfg.Setup = ""
		if private.wrote(platform, "check", cfg.Check) {
			cfg.Check = ""
		}
	}
	return cfg, nil
}

func platformCommand(commands map[string]string, platform string) string {
	if command, ok := commands[platform]; ok {
		return strings.TrimSpace(command)
	}
	return strings.TrimSpace(commands["default"])
}
