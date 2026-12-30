package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	landMerging  = "merging"
	landChecking = "checking"
	landLanded   = "landed"
	landWaiting  = "waiting"

	maxLandMoves        = 3
	maxLandOutputInNote = 1200
	maxLandReason       = 1500
	// landLine marks the command queues that hold one landing per repository.
	landLine       = "land\x00"
	landCheckStem  = "land-"
	landCanceledBy = "the job was canceled during the landing"
)

var (
	// landMoveLimit bounds the move of the branch, which a cancel no longer interrupts.
	landMoveLimit = 2 * time.Minute
	// landMoved is where a test stands between the move of the branch and the end of the job.
	landMoved = func() {}
)

// landState is guarded by the job's mu.
type landState struct {
	State       string `json:"state"`
	FrameBase   string `json:"frame_base,omitempty"`
	FrameResult string `json:"frame_result,omitempty"`
	Commit      string `json:"commit,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Verified    bool   `json:"verified,omitempty"`
	Tries       int    `json:"tries,omitempty"`
	// Held says the branch already holds the job's change, so a continuation starts from it.
	Held bool `json:"held,omitempty"`

	// moving marks the step a cancel cannot stop any more; cancelAsked is one that came then.
	moving, cancelAsked bool
}

type landOutcome struct {
	commit, reason   string
	verified, landed bool
	held             bool
}

func landWait(format string, args ...any) landOutcome {
	reason, _ := headCut(sanitizeSecretString(fmt.Sprintf(format, args...)), maxLandReason)
	return landOutcome{reason: reason}
}

// repairLanding is where a conflict or a failed check will go back to the author. Until then the
// work waits on its branch.
func (s *JobStore) repairLanding(_ *Job, reason string) landOutcome {
	return landWait("%s", reason)
}

func landDir() string { return filepath.Join(syncDataDir(), "landing") }

func landLineOf(commonDir string) func(context.Context) (func(), error) {
	return reserveCommandSlot(landLine+commonDir, 1)
}

// startLandingLocked takes a collected job into landing. The returned func lands it and ends the job.
func (s *JobStore) startLandingLocked(j *Job) func() {
	ctx, cancel := context.WithCancel(context.Background())
	st := j.Sync
	st.cancel, st.Phase = cancel, syncLanding
	frame := firstNonEmpty(st.FrameBase, st.SetupBase, st.Base)
	st.Landing = &landState{State: landMerging, FrameBase: frame, FrameResult: st.Result}
	wait := landLineOf(st.CommonDir)
	return func() {
		defer cancel()
		s.runLanding(ctx, j, wait)
	}
}

func (s *JobStore) runLanding(ctx context.Context, j *Job, wait func(context.Context) (func(), error)) {
	var outcome landOutcome
	release, err := wait(ctx)
	if err != nil {
		outcome = landWait("%s, while waiting for another landing in this repository", landCanceledBy)
	} else {
		outcome = s.land(ctx, j)
		release()
	}
	if ctx.Err() != nil && !outcome.landed {
		outcome.reason = landCanceledBy
	}
	if s.finishLanding(j, outcome) {
		s.publishSync(j)
	} else {
		s.save(j)
	}
	s.removeLandCheckout(context.Background(), j)
}

// finishLanding settles the landing and reports whether that ended the job, which the caller then
// publishes. A second cancel may have ended it already.
func (s *JobStore) finishLanding(j *Job, outcome landOutcome) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	st := j.Sync
	l := st.Landing
	l.moving = false
	l.Held, l.Verified = outcome.held || outcome.landed, outcome.verified
	if outcome.landed {
		l.State, l.Commit, l.Reason = landLanded, outcome.commit, ""
		st.Landed = true
	} else {
		l.State, l.Commit, l.Reason, l.Verified = landWaiting, "", outcome.reason, false
		log.Printf("job %s: its work waits on %s: %s", j.ID, st.ResultBranch, outcome.reason)
	}
	if j.Status != "running" || st.Pending == nil {
		return false
	}
	j.settleSyncLocked()
	return true
}

// land merges the job's change onto the branch it started from, checks the result on the job's host
// and commits it. The caller holds the repository's place in line.
func (s *JobStore) land(ctx context.Context, j *Job) landOutcome {
	j.mu.RLock()
	st := *j.Sync
	l := *st.Landing
	title := firstNonEmpty(j.Title, j.SessionTitle)
	j.mu.RUnlock()

	if len(st.Unfinished) > 0 {
		return landWait("the agent left an unfinished %s", strings.Join(st.Unfinished, " and "))
	}
	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		root = st.CommonDir
	}
	marked, err := markedFiles(ctx, root, l.FrameBase, l.FrameResult)
	if err != nil {
		return landWait("the result could not be read: %v", err)
	}
	if len(marked) > 0 {
		return landWait("the result holds conflict markers in %s", namedPaths(marked))
	}

	verified := false
	for moves := 0; ; moves++ {
		if moves > maxLandMoves {
			return landWait("%s kept moving: it changed %d times while it was being landed", st.Branch, moves)
		}
		s.setLanding(j, landMerging, moves)
		t, err := landTarget(ctx, root, st.Branch)
		if err != nil {
			return landWait("%v", err)
		}
		tree, conflicts, err := mergeFrame(ctx, root, l.FrameBase, t.Tip, l.FrameResult)
		if err != nil {
			return landWait("the merge could not be made: %v", err)
		}
		if len(conflicts) > 0 {
			return s.landConflicted(ctx, j, root, &st, conflicts)
		}
		tipTree, err := gitOutput(ctx, root, nil, "rev-parse", t.Tip+"^{tree}")
		if err != nil {
			return landWait("%v", err)
		}
		if tree == tipTree {
			out := landWait("%s already holds the job's change", st.Branch)
			out.held = true
			return out
		}
		changed, err := landChangedPaths(ctx, root, tipTree, tree)
		if err != nil {
			return landWait("%v", err)
		}
		overlap, err := dirtyOverlap(ctx, t, changed)
		if err != nil {
			return landWait("the worktree of %s could not be read: %v", st.Branch, err)
		}
		if len(overlap) > 0 {
			return landWait("%s has uncommitted or ignored content the landing would overwrite: %s", t.Worktree, namedPaths(overlap))
		}
		if st.Check != "" {
			combined, err := combinedCommit(ctx, root, j.ID, t.Tip, tree)
			if err != nil {
				return landWait("the combined commit could not be made: %v", err)
			}
			outcome := s.checkLanding(ctx, j, &st, root, combined)
			if err := dropSnapshot(context.WithoutCancel(ctx), root, landCheckStem+j.ID); err != nil {
				log.Printf("job %s: the ref of the checked commit could not be removed: %v", j.ID, err)
			}
			if outcome != nil {
				return *outcome
			}
			verified = true
			now, err := landTarget(ctx, root, st.Branch)
			if err != nil {
				return landWait("%v", err)
			}
			if now.Tip != t.Tip {
				continue
			}
		}
		commit, err := commitLanding(ctx, landOptions{Root: root, Parent: t.Tip, Tree: tree, Title: title, JobID: j.ID, Dir: landDir(), Verified: verified})
		if errors.Is(err, errNothingToLand) {
			return landWait("the commit would be empty: %v", err)
		}
		if err != nil {
			return landWait("%v", err)
		}
		outcome, again := s.moveLanding(ctx, j, t, commit, verified)
		if !again {
			return outcome
		}
	}
}

// landConflicted tells a conflict the user's own uncommitted edits cause from one the author can solve.
func (s *JobStore) landConflicted(ctx context.Context, j *Job, root string, st *jobSync, conflicts []landConflict) landOutcome {
	paths := make([]string, len(conflicts))
	for i, c := range conflicts {
		paths[i] = c.Path
	}
	if st.Head != "" && st.Head != st.Base {
		uncommitted, err := landChangedPaths(ctx, root, st.Head, st.Base)
		if err != nil {
			return landWait("the conflict could not be read: %v", err)
		}
		both := slices.DeleteFunc(slices.Clone(paths), func(p string) bool { return !slices.Contains(uncommitted, p) })
		if len(both) > 0 {
			return landWait("the work depends on uncommitted edits you had when it started, in %s", namedPaths(both))
		}
	}
	return s.repairLanding(j, fmt.Sprintf("it has a conflict with %s in %s", st.Branch, namedPaths(paths)))
}

func (s *JobStore) setLanding(j *Job, state string, tries int) {
	j.mu.Lock()
	j.Sync.Landing.State, j.Sync.Landing.Tries = state, tries
	j.mu.Unlock()
	s.save(j)
}

// moveLanding puts commit on the branch. again says the branch moved first, so it has to be merged anew.
func (s *JobStore) moveLanding(ctx context.Context, j *Job, t *target, commit string, verified bool) (outcome landOutcome, again bool) {
	j.mu.Lock()
	st := j.Sync
	l := st.Landing
	if ctx.Err() != nil || j.Status != "running" || st.Pending == nil || st.Pending.Status != "done" {
		j.mu.Unlock()
		return landWait("%s", landCanceledBy), false
	}
	l.moving, l.Commit, l.Verified = true, commit, verified
	j.mu.Unlock()
	// A restart looks for this commit on the branch, so it is saved before the branch moves.
	if err := s.save(j); err != nil {
		return landWait("the landing could not be saved: %v", err), false
	}
	moveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), landMoveLimit)
	defer cancel()
	err := moveBranch(moveCtx, t, commit)
	if err != nil {
		// The move can fail after the branch has the commit.
		if on, readErr := containsLanding(moveCtx, t.Root, t.Branch, commit); readErr != nil || !on {
			j.mu.Lock()
			asked := l.cancelAsked
			l.moving, l.Commit = false, ""
			j.mu.Unlock()
			var moved *landTipMovedError
			switch {
			case asked:
				return landWait("%s", landCanceledBy), false
			case errors.As(err, &moved):
				return landOutcome{}, true
			}
			return landWait("%v", err), false
		}
	}
	landMoved()
	return landOutcome{landed: true, commit: commit, verified: verified}, false
}

// combinedCommit holds the merged tree so that it can be sent to the host, under the ref that
// writeBundle sends.
func combinedCommit(ctx context.Context, root, jobID, parent, tree string) (string, error) {
	commit, err := gitOutput(ctx, root, []string{
		"GIT_AUTHOR_NAME=omp-supervisor", "GIT_AUTHOR_EMAIL=omp-supervisor@localhost",
		"GIT_COMMITTER_NAME=omp-supervisor", "GIT_COMMITTER_EMAIL=omp-supervisor@localhost",
	}, "commit-tree", "--no-gpg-sign", "-m", "omp-supervisor check of "+jobID, "-p", parent, tree)
	if err != nil {
		return "", err
	}
	_, err = gitOutput(ctx, root, nil, "update-ref", syncRefPrefix+landCheckStem+jobID+"/base", commit)
	return commit, err
}

// checkLanding runs setup and check in a checkout of the combined commit on the job's host. nil
// means both passed.
func (s *JobStore) checkLanding(ctx context.Context, j *Job, st *jobSync, root, combined string) *landOutcome {
	fail := func(format string, args ...any) *landOutcome {
		out := landWait(format, args...)
		return &out
	}
	j.mu.RLock()
	machine, logPath := j.Machine, j.LogPath+".stderr"
	j.mu.RUnlock()
	id := landCheckStem + j.ID
	var target *remoteMachine
	var hub string
	// The same rule as for collecting: what can change is tried again within the limit.
	sendCtx, sent := context.WithTimeout(ctx, syncCollectLimit)
	defer sent()
	err := retryHost(sendCtx, j.ID, "sending the combined commit", func() (err error) {
		if target, err = syncTarget(machine); err != nil {
			return err
		}
		if hub, err = hubID(); err != nil {
			return err
		}
		// A checkout an earlier try or a killed hub left would be refused for its other commit.
		if err := s.removeLandCheckout(sendCtx, j); err != nil {
			return fmt.Errorf("the earlier check checkout on %s stays: %w", machine, err)
		}
		s.setLanding(j, landChecking, j.landTries())
		j.mu.Lock()
		j.Sync.LandCheckout = true
		j.mu.Unlock()
		if err := s.save(j); err != nil {
			return fmt.Errorf("the landing could not be saved: %w", err)
		}
		have, err := hostSyncHave(sendCtx, target, st.RepoKey)
		if err != nil {
			return err
		}
		needed, err := bundleNeeded(sendCtx, root, combined, have)
		if err != nil {
			return err
		}
		var bundle func(io.Writer) error
		if needed {
			bundle = func(w io.Writer) error { return writeBundle(sendCtx, root, id, combined, have, w) }
		}
		_, err = hostSyncReceive(sendCtx, target, syncReceive{RepoKey: st.RepoKey, JobID: id, HubID: hub, Base: combined, Branch: st.Branch, HostCopy: st.HostCopy}, bundle)
		return err
	})
	if err != nil {
		return fail("the combined commit could not be sent to %s: %v", machine, err)
	}

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return fail("the check could not run: %v", err)
	}
	defer logFile.Close()
	tail := &tailBuffer{max: setupTailBytes}
	output := func(data string) {
		_, _ = io.WriteString(logFile, data)
		_, _ = io.WriteString(tail, data)
	}
	steps := []struct{ what, command string }{{"the setup of the check", st.Setup}, {"the check", st.Check}}
	for _, step := range steps {
		if step.command == "" {
			continue
		}
		release, err := acquireCommandSlot(ctx, machine, target.MaxCommands)
		if err != nil {
			return fail("%s", landCanceledBy)
		}
		output("\n[landing: " + step.what + "]\n")
		var result hostCommandResult
		var timedOut bool
		runCtx, ran := context.WithTimeout(ctx, syncSetupLimit+syncCollectLimit)
		err = retryHost(runCtx, j.ID, step.what, func() (err error) {
			result, timedOut, err = runHostCommand(runCtx, j.ID, target, hostCommand{JobID: id, HubID: hub, Command: step.command, EnvFile: st.EnvFile}, step.what, output)
			return err
		})
		ran()
		release()
		var why string
		switch {
		case ctx.Err() != nil:
			return fail("%s", landCanceledBy)
		case err != nil:
			return fail("%s could not run on %s: %v", step.what, machine, err)
		case timedOut:
			why = fmt.Sprintf("did not finish within %s", syncSetupLimit)
		case result.ExitCode != 0:
			why = fmt.Sprintf("failed with exit code %d", result.ExitCode)
		default:
			continue
		}
		reason := fmt.Sprintf("%s %s on %s", step.what, why, machine)
		if said, _ := tailCut(sanitizeSecretString(strings.TrimSpace(tail.String())), maxLandOutputInNote); said != "" {
			reason += "; last output: " + said
		}
		out := s.repairLanding(j, reason)
		return &out
	}
	return nil
}

func (j *Job) landTries() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.Sync.Landing.Tries
}

// removeLandCheckout removes the checkout the check ran in, if one may be on the host. The mark
// stays when that fails, so the cleaner tries again.
func (s *JobStore) removeLandCheckout(ctx context.Context, j *Job) error {
	j.mu.RLock()
	id, machine, held := j.ID, j.Machine, j.Sync.LandCheckout
	j.mu.RUnlock()
	if !held {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, checkoutHostLimit)
	defer cancel()
	target, err := resolveRemoteMachine(machine)
	if err == nil && target == nil {
		err = fmt.Errorf("machine %s is no longer configured as a remote host", machine)
	}
	if err == nil {
		// A command a killed hub left running would keep the checkout busy; a host without one refuses this.
		_, _ = hostJobStop(ctx, target, landCheckStem+id, "")
		err = hostSyncRemove(ctx, target, landCheckStem+id)
	}
	if err != nil {
		log.Printf("job %s: its check checkout stays on %s for now: %v", id, machine, sanitizeSecretString(err.Error()))
		return err
	}
	j.mu.Lock()
	j.Sync.LandCheckout = false
	j.mu.Unlock()
	s.save(j)
	return nil
}

// recoverLanding takes up a landing a restart cut off, before anything else touches the repository:
// the branch is looked at first, and what has to start again takes its place in line at once.
func (s *JobStore) recoverLanding(j *Job) {
	j.mu.RLock()
	st := *j.Sync
	var l landState
	if st.Landing != nil {
		l = *st.Landing
	}
	j.mu.RUnlock()

	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		root = st.CommonDir
	}
	ctx, cancel := context.WithTimeout(context.Background(), landMoveLimit)
	defer cancel()
	on, err := containsLanding(ctx, root, st.Branch, l.Commit)
	if err != nil {
		log.Printf("job %s: whether its landing is on %s could not be read: %v", j.ID, st.Branch, err)
	}
	var outcome *landOutcome
	switch {
	case on:
		outcome = &landOutcome{landed: true, commit: l.Commit, verified: l.Verified}
	case st.Pending.Status != "done":
		out := landWait("%s", landCanceledBy)
		outcome = &out
	}
	if outcome != nil {
		if st.Landing == nil {
			j.mu.Lock()
			j.Sync.Landing = &landState{}
			j.mu.Unlock()
		}
		ended := s.finishLanding(j, *outcome)
		goSync(func() {
			if ended {
				s.publishSync(j)
			} else {
				s.save(j)
			}
			s.removeLandCheckout(context.Background(), j)
			if err := dropSnapshot(context.Background(), root, landCheckStem+j.ID); err != nil {
				log.Printf("job %s: the ref of the checked commit could not be removed: %v", j.ID, err)
			}
		})
		return
	}
	j.mu.Lock()
	run := s.startLandingLocked(j)
	j.mu.Unlock()
	goSync(run)
}

// markedFiles names the files to which the change adds a whole conflict: a single marker line, such
// as the underline of a heading, is not one.
func markedFiles(ctx context.Context, root, from, to string) ([]string, error) {
	var out strings.Builder
	err := runGit(ctx, root, nil, nil, &out, "diff", "--check", "--no-ext-diff", from, to)
	if err != nil && gitExitCode(err) != 2 {
		return nil, err
	}
	seen := map[string]int{}
	var files []string
	for _, line := range strings.Split(out.String(), "\n") {
		at, ok := strings.CutSuffix(line, ": leftover conflict marker")
		if !ok {
			continue
		}
		file := at[:max(strings.LastIndexByte(at, ':'), 0)]
		if seen[file]++; seen[file] == 2 {
			files = append(files, file)
		}
	}
	return files, nil
}

func namedPaths(paths []string) string {
	named := paths[:min(len(paths), maxNamedWarnings)]
	text := strings.Join(named, ", ")
	if more := len(paths) - len(named); more > 0 {
		text += fmt.Sprintf(" and %d more", more)
	}
	return text
}
