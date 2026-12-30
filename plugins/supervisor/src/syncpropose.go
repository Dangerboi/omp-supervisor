package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	proposalFile = "omp-supervisor-proposal.json"
	proposalCost = "1"
	proposalTime = "30m"

	proposalSaved  = "saved"
	proposalFailed = "failed"
	// proposalDropped is a proposal the user's own edits overtook, which says nothing against trying again.
	proposalDropped = "dropped"

	maxProposalBytes   = 16 << 10
	maxProposedCommand = 4 << 10
)

var (
	// proposalRetryAfter is how long a proposal that did not work out is not tried again.
	proposalRetryAfter = 7 * 24 * time.Hour
	reposLockStale     = 30 * time.Second
	reposLockWait      = 10 * time.Second
)

// proposalState marks a job that works out a repository's commands. It is guarded by the job's mu.
type proposalState struct {
	// For is the job whose landing asked, which is told what was saved.
	For      string `json:"for"`
	Folder   string `json:"folder"`
	Platform string `json:"platform"`
	// Config fingerprints what the repository was configured with when the proposal started.
	Config string `json:"config"`
	// Read says Setup and Check were taken from the job's result.
	Read   bool      `json:"read,omitempty"`
	Setup  string    `json:"setup,omitempty"`
	Check  string    `json:"check,omitempty"`
	State  string    `json:"state,omitempty"`
	Reason hostNote  `json:"reason"`
	At     time.Time `json:"at,omitempty"`
}

// proposedRecord is what the hub wrote for one platform, so that a command the user edited since is
// told apart from its own.
type proposedRecord struct {
	Setup   string `json:"setup,omitempty"`
	Check   string `json:"check,omitempty"`
	Trusted *bool  `json:"trusted,omitempty"`
}

// wrote reports that the entry still holds command for step as the hub proposed it.
func (k *configKeys) wrote(platform, step, command string) bool {
	record, ok := k.proposals[platform]
	proposed, own := record.Check, k.check
	if step == "setup" {
		proposed, own = record.Setup, k.setup
	}
	return ok && command != "" && proposed == command && own != nil && platformCommand(own, platform) == command
}

// untrusted reports a command the hub proposed that later failed on the unchanged branch.
func (k *configKeys) untrusted(platform, step, command string) bool {
	trusted := k.proposals[platform].Trusted
	return trusted != nil && !*trusted && k.wrote(platform, step, command)
}

var proposing sync.Mutex

// proposalLaunching holds the repositories whose proposal has no job record yet.
var proposalLaunching = map[string]bool{}

// proposeCommands starts the one job that works out how to check a repository that says nothing
// about it, at the commit the landing merges onto. The landing does not wait for it.
func (s *JobStore) proposeCommands(j *Job, st jobSync, tip string) {
	ctx, cancel := context.WithTimeout(context.Background(), landCleanupLimit)
	defer cancel()
	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		return
	}
	private, committed, fingerprint, err := proposalConfig(ctx, root, st.CommonDir, tip)
	if err != nil {
		log.Printf("job %s: no commands were proposed: %v", j.ID, err)
		return
	}
	if private.check != nil || committed != nil && committed.check != nil {
		return
	}
	folder := repoFolder(st.CommonDir)

	proposing.Lock()
	if proposalLaunching[folder] || s.proposalBlocked(folder, st.Platform, fingerprint) {
		proposing.Unlock()
		return
	}
	proposalLaunching[folder] = true
	proposing.Unlock()
	defer func() {
		proposing.Lock()
		delete(proposalLaunching, folder)
		proposing.Unlock()
	}()

	j.mu.RLock()
	tools := slices.Clone(j.Tools)
	j.mu.RUnlock()
	// The proposal runs under the same limit, and it has to write its answer.
	if len(tools) > 0 && !slices.ContainsFunc(tools, func(tool string) bool { return tool == "write" || tool == "edit" || tool == "bash" }) {
		log.Printf("job %s: no commands were proposed: its tools %s cannot write them down", j.ID, strings.Join(tools, ", "))
		return
	}
	j.mu.RLock()
	spec := jobSpec{
		Tools:   tools,
		Machine: j.Machine, CWD: root, Prompt: proposalPrompt(st.Platform),
		RawModel: firstNonEmpty(j.Model, j.ModelRequested), Thinking: j.ThinkingRequested,
		MaxCost: proposalCost, MaxTime: proposalTime, Title: "Propose setup and check commands for " + filepath.Base(folder),
		ParentSessionID: j.ParentSessionID, RootSessionID: j.RootSessionID,
		Caller: callerIdentity{Name: j.Caller}, InheritedModelRules: append([]modelRule(nil), j.ModelRules...),
		Sync: &syncSpec{From: "commit", Land: "branch", commit: tip, propose: &proposalState{
			For: j.ID, Folder: folder, Platform: st.Platform, Config: fingerprint,
		}},
	}
	j.mu.RUnlock()
	// Nothing ran, so the next landing may try again.
	if _, err := startJob(spec); err != nil {
		log.Printf("job %s: the job to propose commands for %s could not start: %v", j.ID, folder, sanitizeSecretString(err.Error()))
	}
}

func proposalPrompt(platform string) string {
	shell := "sh -c"
	if platform == "win32" {
		shell = "cmd /d /s /c"
	}
	return fmt.Sprintf(`This repository has no check command, so finished work in it cannot be verified. Work out how to check it and write the answer to %s at the top of this checkout, as JSON:
{"setup": "<command that prepares a fresh checkout, or an empty string>", "check": "<command that exits non-zero when the code is broken>"}
Both run at the top of a fresh checkout of the current commit, through %s on %s, setup first, without your files or build folders. Use the repository's own build, test and lint commands, and try them. Change nothing else: everything else you change is thrown away. If git ignores the file, add it with git add -f and commit it. If nothing can check this repository, do not write the file.`,
		proposalFile, shell, platform)
}

// proposalBlocked reports a proposal that runs for folder, or one that failed for this platform and
// configuration not long ago.
func (s *JobStore) proposalBlocked(folder, platform, fingerprint string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, j := range s.jobs {
		j.mu.RLock()
		var p proposalState
		if j.Sync != nil && j.Sync.Proposal != nil {
			p = *j.Sync.Proposal
		}
		j.mu.RUnlock()
		switch {
		case p.Folder != folder:
		case p.State == "":
			return true
		case p.State == proposalFailed && p.Platform == platform && p.Config == fingerprint && time.Since(p.At) < proposalRetryAfter:
			return true
		}
	}
	return false
}

// proposalConfig reads what configures a repository at commit, and fingerprints it.
func proposalConfig(ctx context.Context, root, commonDir, commit string) (private, committed *configKeys, fingerprint string, err error) {
	if private, err = enabledEntry(commonDir); err != nil {
		return nil, nil, "", err
	}
	if committed, err = committedEntry(ctx, &repoSnapshot{Root: root, CommonDir: commonDir, Base: commit}); err != nil {
		return nil, nil, "", err
	}
	_, entry, err := reposEntry(reposFile(), private.name)
	if err != nil {
		return nil, nil, "", err
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return nil, nil, "", err
	}
	blob, err := gitOutput(ctx, root, nil, "ls-tree", commit, "--", committedConfigName)
	if err != nil {
		return nil, nil, "", err
	}
	return private, committed, fmt.Sprintf("%x", sha256.Sum256(append(raw, blob...))), nil
}

// reposEntry reads the private file and the entry that is written as name.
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

// editRepoEntry rewrites the private entry of a repository under the lock. Every key edit does not
// touch is kept, as is the file's mode; edit writes nothing when it returns false.
func editRepoEntry(commonDir string, edit func(keys *configKeys, entry map[string]json.RawMessage) (bool, error)) (name string, err error) {
	file := reposFile()
	unlock, err := lockRepos(file)
	if err != nil {
		return "", err
	}
	defer unlock()
	keys, err := enabledEntry(commonDir)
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
		_, err = findEntry(written, file, repoFolder(commonDir))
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

var (
	lastOperator = regexp.MustCompile(`\|\||&&|;|&|\r?\n`)
	// A comment runs nothing, and after a trailing && or || or \ a command goes on in the next line.
	commentLine = regexp.MustCompile(`(?m)^[ \t]*#.*$\r?\n?`)
	lineGoesOn  = regexp.MustCompile(`(\|\||&&)[ \t]*\r?\n|\\\r?\n`)
	setsErrexit = regexp.MustCompile(`(?:^|[;&\n])[ \t]*set[ \t]+(?:-[a-zA-Z]*e|-o[ \t]+errexit)`)
)

// cannotFail reports the one thing the hub can tell of a check without running it on broken code:
// that its exit status is always 0, since what decides it only prints or succeeds.
func cannotFail(command string) bool {
	command = lineGoesOn.ReplaceAllString(commentLine.ReplaceAllString(command, ""), "$1 ")
	parts := lastOperator.Split(command, -1)
	operators := lastOperator.FindAllString(command, -1)
	for len(parts) > 1 && strings.TrimSpace(parts[len(parts)-1]) == "" {
		parts, operators = parts[:len(parts)-1], operators[:len(operators)-1]
	}
	errexit := setsErrexit.MatchString(command)
	// From the end, back to an operator that drops the status of everything before it.
	for i := len(parts) - 1; i >= 0; i-- {
		if strings.TrimSpace(parts[i]) != "" && !onlySucceeds(parts[i]) {
			return false
		}
		if i > 0 && operators[i-1] != "&&" && (operators[i-1] == "||" || !errexit) {
			return true
		}
	}
	return true
}

// onlySucceeds reports a simple command that runs nothing of the repository and exits 0.
func onlySucceeds(part string) bool {
	// Anything that can run another command or redirect makes it more than it looks.
	if strings.ContainsAny(part, "|&<>$`()") {
		return false
	}
	words := strings.Fields(part)
	if len(words) == 0 {
		return false
	}
	switch strings.ToLower(strings.TrimPrefix(words[0], "@")) {
	case "true", ":", "echo", "printf", "rem", "ver":
		return true
	case "exit":
		return len(words) > 1 && words[len(words)-1] == "0"
	}
	return strings.HasPrefix(words[0], "#")
}

func parseProposal(data []byte) (setup, check string, err error) {
	var proposed struct {
		Setup string `json:"setup"`
		Check string `json:"check"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&proposed); err != nil {
		return "", "", fmt.Errorf("%s is not the JSON object with setup and check that was asked for: %w", proposalFile, err)
	}
	setup, check = strings.TrimSpace(proposed.Setup), strings.TrimSpace(proposed.Check)
	for _, command := range []string{setup, check} {
		if len(command) > maxProposedCommand || checkConfigText(command) != nil {
			return "", "", fmt.Errorf("a proposed command is longer than %d bytes or holds a NUL byte", maxProposedCommand)
		}
	}
	if check == "" || cannotFail(check) {
		return "", "", fmt.Errorf("the proposed check %q can only succeed, so it would check nothing", check)
	}
	return setup, check, nil
}

func (j *Job) proposalPendingLocked() bool {
	return j.Sync != nil && j.Sync.Proposal != nil && j.Sync.Proposal.State == "" && j.Status != "running"
}

// decideProposal runs once a proposal job has ended: the hub, not the agent, says whether its
// commands work. A restart runs it again from what is saved.
func (s *JobStore) decideProposal(j *Job) {
	state, reason, saved := s.tryProposal(context.Background(), j)
	s.dropProposalWork(j)

	j.mu.Lock()
	p := j.Sync.Proposal
	p.State, p.Reason, p.At = state, hostNote{j.Machine, sanitizeSecretString(reason)}, time.Now()
	id, machine, checkout, asked := j.ID, j.Machine, j.Sync.CheckoutID, p.For
	j.mu.Unlock()
	s.save(j)
	if reason != "" {
		log.Printf("job %s: its proposed commands were not saved: %s", id, sanitizeSecretString(reason))
	}
	if asker := s.get(asked); asker != nil && saved != "" {
		s.tellParent(asker, saved, "commands-saved")
	}
	s.removeLandCheckout(context.Background(), j)
	// Nothing in it is wanted back. When the host is away the cleaner tries again.
	target, err := syncTarget(machine)
	if err == nil {
		err = s.removeCheckout(target, map[string]hostListed{}, checkoutKey{machine, checkout}, true)
	}
	if err != nil {
		log.Printf("job %s: its checkout stays on %s for now: %v", id, machine, sanitizeSecretString(err.Error()))
	}
}

// proposalVerdict is what is wrong with the commands themselves. Only that is remembered: anything
// else kept them from being tried, and the next landing tries again.
type proposalVerdict struct{ error }

// readProposal takes the commands from the job's result into its record.
func (s *JobStore) readProposal(ctx context.Context, j *Job) error {
	j.mu.RLock()
	root, result, base, read, failed := j.Sync.Root, j.Sync.Result, j.Sync.Base, j.Sync.Proposal.Read, j.Sync.Error.Text
	status, report := j.Status, j.shownReportLocked()
	unchanged := j.Sync.Changed != nil && !*j.Sync.Changed
	j.mu.RUnlock()
	if read {
		return nil
	}
	if status != "done" {
		said, _ := headCut(strings.TrimSpace(report), maxRepairEndedMessage)
		return fmt.Errorf("the job ended as %s: %s", status, said)
	}
	if failed != "" {
		return errors.New(failed)
	}
	missing := proposalVerdict{fmt.Errorf("the job wrote no %s", proposalFile)}
	if result == "" {
		if unchanged {
			return missing
		}
		// A decision a restart cut off has dropped the work already.
		return errors.New("the job's work is not there to be read")
	}
	// <mode> <type> <id> <size> <name>
	entry := func(commit string) ([]string, error) {
		listing, err := gitOutput(ctx, root, nil, "ls-tree", "-l", commit, "--", proposalFile)
		return strings.Fields(listing), err
	}
	found, err := entry(result)
	if err != nil {
		return err
	}
	before, err := entry(base)
	if err != nil {
		return err
	}
	if len(found) < 4 || len(before) >= 4 && before[2] == found[2] {
		return missing
	}
	if size, err := strconv.Atoi(found[3]); err != nil || size > maxProposalBytes {
		return proposalVerdict{fmt.Errorf("%s is larger than %d bytes, or not a file", proposalFile, maxProposalBytes)}
	}
	var data bytes.Buffer
	if err := runGit(ctx, root, nil, nil, &data, "cat-file", "blob", found[2]); err != nil {
		return err
	}
	setup, check, err := parseProposal(data.Bytes())
	if err != nil {
		return proposalVerdict{err}
	}
	j.mu.Lock()
	p := j.Sync.Proposal
	p.Read, p.Setup, p.Check = true, setup, check
	j.mu.Unlock()
	return s.save(j)
}

// tryProposal verifies the commands on the unchanged commit and saves them. notice is what the user
// is told when they were.
func (s *JobStore) tryProposal(ctx context.Context, j *Job) (state, reason, notice string) {
	failed := func(err error) (string, string, string) { return proposalFailed, err.Error(), "" }
	dropped := func(err error) (string, string, string) { return proposalDropped, err.Error(), "" }
	if err := s.readProposal(ctx, j); err != nil {
		var verdict proposalVerdict
		if errors.As(err, &verdict) {
			return failed(err)
		}
		return dropped(err)
	}
	// Nothing of the job's work is kept, also while the commands are still being tried.
	s.dropProposalWork(j)

	j.mu.RLock()
	st, p := j.Sync.copyLocked(), *j.Sync.Proposal
	machine := j.Machine
	j.mu.RUnlock()
	overtaken := func() (string, string, string) {
		return proposalDropped, "the repository's configuration changed while the commands were worked out; yours stays", ""
	}
	private, committed, fingerprint, err := proposalConfig(ctx, st.Root, st.CommonDir, st.Base)
	if err != nil {
		return dropped(err)
	}
	if fingerprint != p.Config {
		return overtaken()
	}
	// A setup the user or the repository has is the one the check will run after.
	ownSetup := private.setup != nil || committed != nil && committed.setup != nil
	if !ownSetup {
		st.Setup = p.Setup
	}
	st.Check = p.Check

	if _, err := gitOutput(ctx, st.Root, nil, "update-ref", syncRefPrefix+landCheckStem+j.ID+"/base", st.Base); err != nil {
		return dropped(err)
	}
	defer func() {
		if err := dropSnapshot(context.WithoutCancel(ctx), st.Root, landCheckStem+j.ID); err != nil {
			log.Printf("job %s: the ref of the checked commit could not be removed: %v", j.ID, err)
		}
	}()
	target, err := s.sendCheckCommit(ctx, j, &st, st.Root, st.Base)
	if err != nil {
		return dropped(fmt.Errorf("the commit could not be sent to %s: %w", machine, err))
	}
	release, err := acquireCommandSlot(ctx, machine, target.MaxCommands)
	if err != nil {
		return dropped(err)
	}
	why, said, err := s.runCheckSteps(ctx, j, &st, target, "proposal")
	release()
	if err != nil {
		return dropped(err)
	}
	if why != "" {
		said, _ = tailCut(said, maxLandOutputInNote)
		err = fmt.Errorf("%s on the unchanged code; last output: %s", why, said)
		// The user's own setup is no command of the proposal.
		if ownSetup && strings.HasPrefix(why, setupStepName) {
			return dropped(err)
		}
		return failed(err)
	}

	file, stale := reposFile(), false
	// An entry with a platform the reader does not know would refuse every repository's launches.
	if !slices.Contains(osNeeds, p.Platform) {
		return failed(fmt.Errorf("the commands were not saved, since the platform %q of the host is not known", p.Platform))
	}
	name, err := editRepoEntry(st.CommonDir, func(keys *configKeys, entry map[string]json.RawMessage) (bool, error) {
		_, _, now, err := proposalConfig(ctx, st.Root, st.CommonDir, st.Base)
		if stale = err != nil || now != p.Config; stale {
			return false, err
		}
		record := proposedRecord{Check: p.Check}
		if !ownSetup {
			record.Setup = p.Setup
		}
		proposals := keys.proposals
		if proposals == nil {
			proposals = map[string]proposedRecord{}
		}
		proposals[p.Platform] = record
		err = errors.Join(
			setEntryKey(entry, "check", map[string]string{p.Platform: record.Check}),
			setEntryKey(entry, "proposed", true),
			setEntryKey(entry, "proposals", proposals),
		)
		if record.Setup != "" {
			err = errors.Join(err, setEntryKey(entry, "setup", map[string]string{p.Platform: record.Setup}))
		}
		return true, err
	})
	switch {
	case stale && err == nil:
		return overtaken()
	case err != nil:
		return dropped(fmt.Errorf("the commands could not be saved in %s: %w", file, err))
	}
	setup := "no setup command"
	if !ownSetup && p.Setup != "" {
		setup = fmt.Sprintf("setup `%s`", p.Setup)
	} else if ownSetup {
		setup = "your setup command"
	}
	return proposalSaved, "", sanitizeSecretString(fmt.Sprintf(
		"%s had no check command, so job %s worked one out, and it passed on the unchanged commit %.8s. Saved for %s in the entry %q of %s on the Supervisor host: check `%s`, with %s. Later jobs land only when it passes; edit or remove it there, or set \"check\": \"\" for none.",
		p.Folder, j.ID, st.Base, p.Platform, name, file, p.Check, setup))
}

// dropProposalWork removes the branch and refs a proposal job's work came back on: only its file
// was wanted, and that is in the job's record.
func (s *JobStore) dropProposalWork(j *Job) {
	j.mu.RLock()
	root, branch, result := j.Sync.Root, j.Sync.ResultBranch, j.Sync.Result
	j.mu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), landCleanupLimit)
	defer cancel()
	// Only while it holds the job's result: a commit the user added keeps the branch.
	var err error
	if branch != "" {
		_, err = gitOutput(ctx, root, nil, "update-ref", "-d", "refs/heads/"+branch, result)
	}
	if err = errors.Join(err, dropSnapshot(ctx, root, j.ID)); err != nil {
		log.Printf("job %s: what its work came back on could not all be removed: %v", j.ID, err)
		return
	}
	j.mu.Lock()
	j.Sync.Result, j.Sync.ResultBranch, j.Sync.Extras = "", "", 0
	j.mu.Unlock()
	s.save(j)
}

// distrust marks the proposed command that failed on the branch without the job's change. It
// reports whether the job's check is not to be believed.
func (s *JobStore) distrust(j *Job, st *jobSync, tipWhy string) bool {
	step, command := "check", st.Check
	if strings.HasPrefix(tipWhy, setupStepName) {
		step, command = "setup", st.Setup
	}
	untrusted, marked := false, false
	name, err := editRepoEntry(st.CommonDir, func(keys *configKeys, entry map[string]json.RawMessage) (bool, error) {
		if !keys.wrote(st.Platform, step, command) {
			return false, nil
		}
		untrusted = true
		if keys.untrusted(st.Platform, step, command) {
			return false, nil
		}
		record := keys.proposals[st.Platform]
		record.Trusted = new(bool)
		keys.proposals[st.Platform] = record
		marked = true
		return true, setEntryKey(entry, "proposals", keys.proposals)
	})
	if err != nil {
		log.Printf("job %s: the proposed %s failed on %s and could not be marked: %v", j.ID, step, st.Branch, err)
		return untrusted
	}
	if marked {
		s.tellParent(j, sanitizeSecretString(fmt.Sprintf(
			"The %s command the Supervisor proposed for %s, `%s`, fails on %s without any change of this job, so it is no longer trusted: jobs land unverified. Fix or remove it in the entry %q of %s on the Supervisor host.",
			step, repoFolder(st.CommonDir), command, st.Branch, name, reposFile())), "commands-distrusted")
	}
	return untrusted
}

// tellParent keeps a note with the job and tells whoever launched it.
func (s *JobStore) tellParent(j *Job, note, event string) {
	j.mu.Lock()
	j.Sync.Notice = hostNote{j.Machine, strings.TrimSpace(j.Sync.Notice.Text + "\n" + note)}
	j.Sync.addWarningsLocked(j.Machine, note)
	about := hostNote{j.Machine, note}
	j.mu.Unlock()
	s.deliverNote(j, about, event)
}
