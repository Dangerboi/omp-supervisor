package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	committedConfigName = ".omp-supervisor.json"
	maxCommittedConfig  = 64 << 10
	defaultMaxNewMB     = 100
	ovnfsLimit          = 10 * time.Second
)

type repoConfig struct {
	Setup, Check, EnvFile string
	// Land is "branch" for a repository whose work always waits on its branch.
	Land string
	// Protected are branches whose jobs are kept as if Land were "branch".
	Protected  []string
	Needs      []string
	SecretScan bool
	HostCopies map[string]string
	MaxNewMB   int
}

const (
	landAuto   = "auto"
	landBranch = "branch"
	landApply  = "apply"
)

const (
	reposLockStale = 30 * time.Second
	reposLockWait  = 10 * time.Second
)

// The rules of git check-ref-format --branch, and neither a full ref nor @, which git reads as HEAD.
var (
	branchName   = regexp.MustCompile(`^[^\x00-\x20\x7f~^:?*\[\\]+$`)
	noBranchName = regexp.MustCompile(`^(-|/|refs/|HEAD$|@$)|(^|/)\.|\.\.|//|@\{|\.lock(/|$)|[/.]$`)
)

var commandPlatforms = append(slices.Clone(osNeeds), "default")

// configKeys is one entry as written; a nil field was not set.
type configKeys struct {
	enabled, secretScan *bool
	setup, check        map[string]string
	needs               []string
	protected           []string
	envFile             *string
	land                *string
	hostCopies          map[string]string
	maxNewMB            *int
	repairTries         *int
	// offload is when this repository's subagents run on another host, private only.
	offload   string
	proposals map[string]proposedRecord
	// name is the key the entry has in the private file, and folder the repository it was found for.
	name, folder string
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
			if err = decodeValue(value, &land, want); err == nil && land != landBranch && (committed || land != landAuto) {
				err = fmt.Errorf("must be %s", want)
			}
			keys.land = &land
		case "protected":
			if committed {
				return nil, fmt.Errorf("%s: %q cannot be set by a committed file; it belongs in the private %s", where, name, reposFile())
			}
			const want = "a list of branch names such as \"main\", without refs/heads/ and without patterns"
			// A name no branch can have would protect nothing.
			if err = decodeValue(value, &keys.protected, want); err == nil && slices.ContainsFunc(keys.protected, func(name string) bool { return !branchName.MatchString(name) || noBranchName.MatchString(name) }) {
				err = fmt.Errorf("must be %s", want)
			}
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

// Linked worktrees of a repository share one entry of the private file.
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

// entryFolder is the folder whose entry counts for a repository. An ovnfs checkout has a git directory of its own and
// goes by the folder it was opened on.
func entryFolder(commonDir string) (string, error) {
	folder := repoFolder(commonDir)
	// ovnfs names a checkout's git directory after the checkout.
	if filepath.Base(commonDir) == ".git" {
		return folder, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), ovnfsLimit)
	defer cancel()
	name, err := gitOutput(ctx, "", nil, "config", "--file", filepath.Join(commonDir, "config"), "--get", "ovnfs.checkout")
	if gitExitCode(err) == 1 {
		return folder, nil
	}
	if err != nil {
		return "", err
	}
	source, err := checkoutSource(ctx, name, commonDir)
	if err != nil {
		return "", fmt.Errorf("the repository of the ovnfs checkout %s could not be told: %w", name, err)
	}
	return source, nil
}

// A git directory only claims to be a checkout's: a copied one makes the same claim. So ovnfs says where the checkout
// is, and what is there has to lead back to the git directory.
func checkoutSource(ctx context.Context, name, commonDir string) (string, error) {
	cmd := exec.CommandContext(ctx, "ovnfs", "--json", "ls")
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("ovnfs ls: %w", err)
	}
	var list struct {
		Checkouts []struct{ Name, Path, Source string }
	}
	if err := json.Unmarshal(out, &list); err != nil {
		return "", fmt.Errorf("ovnfs ls: %w", err)
	}
	for _, c := range list.Checkouts {
		if c.Name != name || c.Source == "" {
			continue
		}
		if own, err := repoCommonDir(ctx, c.Path); err != nil {
			return "", err
		} else if resolvedPath(own) != resolvedPath(commonDir) {
			break
		}
		source, err := repoCommonDir(ctx, c.Source)
		return repoFolder(source), err
	}
	return "", fmt.Errorf("ovnfs has no checkout of that name with the git directory %s and a folder on this machine", commonDir)
}

// Every entry is checked, so a mistake does not wait for the launch of its own repository.
func privateEntry(file, folder string) (*configKeys, error) {
	entries, err := privateEntries(file)
	if err != nil {
		return nil, unreadable(err)
	}
	entry, err := findEntry(entries, file, folder)
	return entry, unreadable(err)
}

// A writer asks this before it replaces the file, so it writes nothing a reader refuses.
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

// Read from the snapshot commit, never from the disk.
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

// keptFromLanding is why work started on branch never leaves its own, or "".
func keptFromLanding(land string, protected []string, branch string) string {
	switch {
	case land == landBranch:
		return `"land" is "branch"`
	// Where file names have no case, git takes Main for main.
	case slices.ContainsFunc(protected, func(name string) bool { return strings.EqualFold(name, branch) }):
		return fmt.Sprintf(`%q is in "protected"`, branch)
	}
	return ""
}

func (cfg *repoConfig) keepsFromLanding(branch string) string {
	return keptFromLanding(cfg.Land, cfg.Protected, branch)
}

// The private entry may have changed since the job was launched.
func (k *configKeys) keepsFromLanding(branch string) string {
	land := ""
	if k.land != nil {
		land = *k.land
	}
	return keptFromLanding(land, k.protected, branch)
}

func enabledEntry(commonDir string) (*configKeys, error) {
	folder, err := entryFolder(commonDir)
	if err != nil {
		return nil, err
	}
	return enabledFolder(folder)
}

func enabledFolder(folder string) (*configKeys, error) {
	file := reposFile()
	private, err := privateEntry(file, folder)
	if err != nil {
		return nil, err
	}
	if private == nil || private.enabled == nil || !*private.enabled {
		return nil, fmt.Errorf(`sync is not turned on for %s. Only the user turns it on, so ask them first. The entry is %q: {"enabled": true} in %s on the Supervisor host; a %s committed to the repository never turns it on`,
			folder, folder, file, committedConfigName)
	}
	private.folder = folder
	return private, nil
}

// Asked before anything of the repository is read.
func repoEnabled(commonDir string) error {
	_, err := enabledEntry(commonDir)
	return err
}

// Setup and Check stay empty.
func loadRepoSettings(ctx context.Context, snap *repoSnapshot) (*repoConfig, error) {
	cfg, err := loadRepoConfig(ctx, snap, "")
	if err != nil {
		return nil, err
	}
	cfg.Setup, cfg.Check = "", ""
	return cfg, nil
}

// A key of the private entry replaces the committed one.
func loadRepoConfig(ctx context.Context, snap *repoSnapshot, platform string) (*repoConfig, error) {
	private, err := enabledEntry(snap.CommonDir)
	if err != nil {
		return nil, err
	}
	committed, err := committedEntry(ctx, snap)
	if err != nil {
		return nil, err
	}
	cfg := &repoConfig{SecretScan: true, MaxNewMB: defaultMaxNewMB, HostCopies: private.hostCopies, Protected: private.protected}
	layers := []*configKeys{private}
	if committed != nil {
		layers = []*configKeys{committed, private}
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
	cfg.Setup, cfg.Check = private.trusted(platform, platformCommand(setup, platform), platformCommand(check, platform))
	return cfg, nil
}

func platformCommand(commands map[string]string, platform string) string {
	if command, ok := commands[platform]; ok {
		return strings.TrimSpace(command)
	}
	return strings.TrimSpace(commands["default"])
}

func reposEntry(file, name string) (entries, entry map[string]json.RawMessage, err error) {
	data, err := os.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(data, &entries)
	}
	if err == nil {
		err = json.Unmarshal(entries[name], &entry)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read the entry %q of %s: %w", name, file, err)
	}
	return entries, entry, nil
}

// lockRepos takes the lock the plugin's repo command takes before it rewrites the private file.
func lockRepos(file string) (func(), error) {
	lock := file + ".lock"
	for deadline := time.Now().Add(reposLockWait); ; time.Sleep(20 * time.Millisecond) {
		held, err := os.OpenFile(lock, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			_ = held.Close()
			return func() { _ = os.Remove(lock) }, nil
		}
		// Windows denies the creation while the last holder's file is going.
		if !errors.Is(err, os.ErrExist) && !(runtime.GOOS == "windows" && errors.Is(err, os.ErrPermission)) {
			return nil, err
		}
		info, statErr := os.Stat(lock)
		if statErr == nil && time.Since(info.ModTime()) > reposLockStale {
			breakStaleLock(lock)
		}
		if time.Now().After(deadline) {
			if statErr != nil {
				return nil, err
			}
			return nil, fmt.Errorf("%s is held; remove it, and %s.break if there is one, if nothing is writing the file: %w", lock, lock, err)
		}
	}
}

// breakStaleLock removes a lock its writer left. Only who holds lock+".break" removes it, after
// looking again, so two that saw the same old lock cannot remove the one made since.
func breakStaleLock(lock string) {
	guard := lock + ".break"
	held, err := os.OpenFile(guard, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return
	}
	_ = held.Close()
	defer os.Remove(guard)
	if info, err := os.Stat(lock); err == nil && time.Since(info.ModTime()) > reposLockStale {
		_ = os.Remove(lock)
	}
}

func encodeConfig(value any) (json.RawMessage, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	// The user edits these commands, so && stays as written.
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	err := encoder.Encode(value)
	return out.Bytes(), err
}

// Every key edit does not touch is kept, as is the file's mode. Nothing is written when edit returns false.
func editRepoEntry(commonDir string, edit func(keys *configKeys, entry map[string]json.RawMessage) (bool, error)) (name string, err error) {
	// Before the lock: it may ask ovnfs.
	folder, err := entryFolder(commonDir)
	if err != nil {
		return "", err
	}
	file := reposFile()
	unlock, err := lockRepos(file)
	if err != nil {
		return "", err
	}
	defer unlock()
	keys, err := enabledFolder(folder)
	if err != nil {
		return "", err
	}
	entries, entry, err := reposEntry(file, keys.name)
	if err != nil {
		return "", err
	}
	write, err := edit(keys, entry)
	if err != nil || !write {
		return keys.name, err
	}
	if entries[keys.name], err = encodeConfig(entry); err != nil {
		return "", err
	}
	data, err := encodeConfig(entries)
	if err != nil {
		return "", err
	}
	// One entry the hub refuses would block sync for every repository.
	written, err := decodeEntries(data, file)
	if err == nil {
		_, err = findEntry(written, file, keys.folder)
	}
	if err != nil {
		return "", fmt.Errorf("the new file would be refused: %w", err)
	}
	// A linked file, as from a dotfiles folder, stays a link.
	target := resolvedPath(file)
	info, err := os.Stat(target)
	if err != nil {
		return "", err
	}
	temp, err := os.CreateTemp(filepath.Dir(target), filepath.Base(target)+".*.tmp")
	if err != nil {
		return "", err
	}
	defer os.Remove(temp.Name())
	_, err = temp.Write(data)
	if err = errors.Join(err, temp.Chmod(info.Mode().Perm()), temp.Close()); err != nil {
		return "", err
	}
	return keys.name, os.Rename(temp.Name(), target)
}

func setEntryKey(entry map[string]json.RawMessage, key string, value any) (err error) {
	entry[key], err = encodeConfig(value)
	return err
}
