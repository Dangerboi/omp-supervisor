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
	// maxKnownCommits bounds a command line; a commit left out is only scanned once more.
	maxKnownCommits = 500
	// landLine marks the command queues that hold one landing per repository.
	landLine       = "land\x00"
	landCheckStem  = "land-"
	setupStepName  = "the setup of the check"
	landCanceledBy = "the job was canceled during the landing"
)

var (
	// landMoveLimit only ends a move that hangs; a cancel does not interrupt it.
	landMoveLimit = 30 * time.Minute
	// landLockWait is how long a move that fails, as under a git lock, is tried again.
	landLockWait = 20 * time.Second
	// landRetryDelay is the pause between two tries of a move.
	landRetryDelay = 200 * time.Millisecond
	// landRecoverWait is how long a restart waits for the git of a move to let go of the index.
	landRecoverWait = 2 * time.Minute
	// landMoved is where a test stands between the move of the branch and the end of the job.
	landMoved = func() {}
)

// landState is guarded by the job's mu.
type landState struct {
	State       string   `json:"state"`
	FrameBase   string   `json:"frame_base,omitempty"`
	FrameResult string   `json:"frame_result,omitempty"`
	Commit      string   `json:"commit,omitempty"`
	Reason      hostNote `json:"reason"`
	Verified    bool     `json:"verified,omitempty"`
	// HooksChanged says the hooks changed files after the check.
	HooksChanged bool `json:"hooks_changed,omitempty"`
	// Worktree is where the move of Commit writes files, "" where the branch is checked out
	// nowhere. A restart looks there.
	Worktree string `json:"worktree,omitempty"`
	// Handed says the parent session has to take the work from here.
	Handed bool `json:"handed,omitempty"`
	// Held says the branch already holds the job's change, so a continuation starts from it.
	Held bool `json:"held,omitempty"`
	// Applied says the change is in the folder as uncommitted edits. While it is written there,
	// Before is the folder's snapshot and Commit what it becomes.
	Applied bool   `json:"applied,omitempty"`
	Before  string `json:"before,omitempty"`
	// Index is the index git writes the folder through, which a restart looks at.
	Index string `json:"index,omitempty"`

	// Partial is a write that stopped halfway, whole: its commands may not be cut.
	Partial string `json:"partial,omitempty"`

	// moving marks the step a cancel cannot stop any more; cancelAsked is one that came then.
	moving, cancelAsked bool
}

type landOutcome struct {
	commit, reason   string
	verified, landed bool
	held, handed     bool
	// partial says what a write that stopped halfway left, with the commands to finish and undo it.
	partial string
	// repair is what the job's author is asked to fix before the outcome is settled.
	repair *repairFailure
	// hooksChanged says the commit's files are not the ones the check ran on.
	hooksChanged bool
	// unknown keeps the commit: whether the branch holds it could not be read.
	unknown bool
	// distrusted says the check failed by itself and was proposed by the hub, so it is not asked.
	distrusted bool
	applied    bool
	// keep leaves the refs of an apply, which the commands of a half written folder name.
	keep bool
}

// cutReason bounds a reason, keeping its start and, above all, its end: the last words of a
// command or a hook say the most.
func cutReason(reason string) string { return cutMiddle(reason, maxLandReason) }

func cutMiddle(reason string, limit int) string {
	if len(reason) <= limit {
		return reason
	}
	head, _ := headCut(reason, limit/5)
	tail, _ := tailCut(reason, limit-len(head)-len(" … "))
	return head + " … " + tail
}

func landWait(format string, args ...any) landOutcome {
	return landOutcome{reason: cutReason(sanitizeSecretString(fmt.Sprintf(format, args...)))}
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
	next := &landState{State: landMerging, FrameBase: frame, FrameResult: st.Result}
	if st.Landing != nil {
		// A move a restart cut off, which runLanding takes up first; too late to cancel.
		next.Commit, next.Worktree, next.moving = st.Landing.Commit, st.Landing.Worktree, st.Landing.Commit != ""
		next.Before, next.Index = st.Landing.Before, st.Landing.Index
		next.Verified, next.HooksChanged = st.Landing.Verified, st.Landing.HooksChanged
	}
	st.Landing = next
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
		var taken bool
		if outcome, taken = s.takeUpMove(j); !taken {
			outcome = s.land(ctx, j)
		}
		release()
	}
	if outcome.repair != nil {
		// Before the author starts: its next landing uses the same check checkout.
		s.removeLandCheckout(context.Background(), j)
		var started bool
		if started, outcome = s.startRepair(ctx, j, outcome.repair); started {
			return
		}
	}
	if ctx.Err() != nil && !outcome.landed && outcome.partial == "" {
		outcome.reason = landCanceledBy
	}
	j.mu.RLock()
	applies := j.Sync.Land == landApply
	j.mu.RUnlock()
	if applies {
		j.mu.RLock()
		index := j.Sync.Landing.Index
		j.mu.RUnlock()
		if index != "" {
			_ = os.RemoveAll(filepath.Dir(index))
		}
		if !outcome.keep {
			dropApplyRefs(j)
		}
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
	l.Partial = sanitizeSecretString(outcome.partial)
	l.Held, l.Verified, l.Handed = outcome.held || outcome.landed, outcome.verified, outcome.handed
	if outcome.landed {
		l.State, l.Commit, l.Reason, l.HooksChanged = landLanded, outcome.commit, hostNote{}, outcome.hooksChanged
		l.Applied, l.Before, l.Worktree = outcome.applied, "", ""
		st.Landed = true
	} else {
		l.State, l.Commit, l.Reason, l.Verified = landWaiting, "", hostNote{j.Machine, outcome.reason}, false
		if outcome.unknown {
			l.Commit = outcome.commit
		}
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
	var repair repairRecord
	if st.Repair != nil {
		repair = *st.Repair
	}
	tries := repair.triesOf(j.ID)
	title := firstNonEmpty(j.Title, j.SessionTitle)
	j.mu.RUnlock()

	// Both may have changed since the launch.
	private, err := enabledEntry(st.CommonDir)
	if err != nil {
		return landWait("%v", err)
	}
	if private.land != nil && *private.land == "branch" {
		return landWait(`"land" is "branch" in the private entry of the repository`)
	}
	if len(st.Unfinished) > 0 {
		out := landWait("the agent left an unfinished %s", strings.Join(st.Unfinished, " and "))
		// After a repair that is the parent's to sort out.
		out.handed = tries > 0
		return out
	}
	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		if st.Land == landApply {
			return landWait("the folder %s does not exist any more", root)
		}
		root = st.CommonDir
	}
	if st.Land == landApply && st.Attached && !sessionThere(ctx, j) {
		return landWait("the session that started the job ended before its result, so nothing was changed in %s", st.Root)
	}
	marked, err := markedFiles(ctx, root, l.FrameBase, l.FrameResult)
	if err != nil {
		return landWait("the result could not be read: %v", err)
	}
	// Markers an author left after a repair are a failed try; those of its first turn never land.
	if len(marked) > 0 && tries == 0 {
		return landWait("the result holds conflict markers in %s", namedPaths(marked))
	}

	if private.untrusted(st.Platform, "check", st.Check) || private.untrusted(st.Platform, "setup", st.Setup) {
		st.Check = ""
	}
	// What no one decided about, of an earlier repair's markerless conflicts.
	untouched, err := s.pruneUndecided(ctx, j, root, l.FrameResult)
	if err != nil {
		return landWait("the repaired result could not be read: %v", err)
	}

	verified := false
	var stuck landOutcome
	for moves := 0; ; moves++ {
		if moves > maxLandMoves {
			if stuck.reason != "" {
				return stuck
			}
			return landWait("%s kept moving: it changed %d times while it was being landed", firstNonEmpty(st.Branch, root), moves)
		}
		s.setLanding(j, landMerging)
		var t *target
		var index []string
		if st.Land == landApply {
			var now string
			if now, index, err = folderNow(ctx, root, j.ID); err == nil {
				t = &target{Root: root, Tip: now, Worktree: root, Branch: applyFolder}
			}
		} else {
			t, err = landTarget(ctx, root, st.Branch)
		}
		if err != nil {
			return landWait("%v", err)
		}
		if moves == 0 && st.Check == "" && st.Land != landApply {
			asked, tip := st, t.Tip
			goSync(func() { s.proposeCommands(j, asked, tip) })
		}
		tree, conflicts, err := mergeFrame(ctx, root, l.FrameBase, t.Tip, l.FrameResult)
		if err != nil {
			return landWait("the merge could not be made: %v", err)
		}
		if len(conflicts) > 0 {
			return s.landConflicted(ctx, root, &st, t.Tip, tree, conflicts, untouched)
		}
		// A file that the tip no longer has either is nothing to decide.
		open, err := pathsIn(ctx, root, tree, untouched)
		if err != nil {
			return landWait("the merged files could not be read: %v", err)
		}
		var what string
		switch {
		case tries > 0 && repair.Conflicts && !repair.Confirmed && l.FrameResult == repair.Commit:
			what = "the repair changed nothing"
		case tries > 0 && len(marked) > 0:
			what = "the result still holds conflict markers in " + namedPaths(marked)
		case len(open) > 0:
			what = "a conflict git left no markers for is unsolved: " + namedPaths(open) + " is as the repair was given it"
		}
		if what != "" {
			return repairable(repairFailure{
				reason: what + ", after this: " + repair.Failed, detail: what + ". Before it, " + repair.Detail,
				failed: repair.Failed, failedDetail: repair.Detail,
				tip: t.Tip, tree: tree, conflicts: true, markerless: open,
			})
		}
		tipTree, err := gitOutput(ctx, root, nil, "rev-parse", t.Tip+"^{tree}")
		if err != nil {
			return landWait("%v", err)
		}
		if tree == tipTree {
			out := landWait("%s already holds the job's change", t.Branch)
			out.held = true
			return out
		}
		if st.Land == landApply {
			outcome, again := s.applyTree(ctx, j, t, index, tree)
			if again {
				stuck = outcome
				if why := j.applyStop(ctx); why != "" {
					return landWait("%s, so nothing was changed in %s", why, root)
				}
				continue
			}
			return outcome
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
			outcome := s.checkLanding(ctx, j, &st, root, t.Tip, tree, combined)
			if err := dropSnapshot(context.WithoutCancel(ctx), root, landCheckStem+j.ID); err != nil {
				log.Printf("job %s: the ref of the checked commit could not be removed: %v", j.ID, err)
			}
			if outcome != nil && outcome.distrusted {
				st.Check = ""
				continue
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
		landed, err := gitOutput(ctx, root, nil, "rev-parse", commit+"^{tree}")
		if err != nil {
			return landWait("%v", err)
		}
		outcome, again := s.moveLanding(ctx, j, t, commit, verified, verified && landed != tree)
		if !again {
			return outcome
		}
	}
}

// landConflicted tells a conflict the user's own uncommitted edits cause from one the author can solve.
func (s *JobStore) landConflicted(ctx context.Context, root string, st *jobSync, tip, tree string, conflicts []landConflict, undecided []string) landOutcome {
	if st.Land == landApply {
		// The folder's snapshot, which a repair starts from, has the user's uncommitted edits.
		f, err := conflictFailure(ctx, root, applyFolder, tip, tree, conflicts, undecided)
		if err != nil {
			return landWait("the conflict could not be read: %v", err)
		}
		f.folder = true
		return repairable(f)
	}
	paths := make([]string, len(conflicts))
	for i, c := range conflicts {
		paths[i] = c.Path
	}
	// A repair starts from the branch tip, which has none of those edits, and so does what builds on it.
	if (st.Repair == nil || !st.Repair.Based) && st.Head != "" && st.Head != st.Base {
		uncommitted, err := landChangedPaths(ctx, root, st.Head, st.Base)
		if err != nil {
			return landWait("the conflict could not be read: %v", err)
		}
		both := slices.DeleteFunc(slices.Clone(paths), func(p string) bool { return !slices.Contains(uncommitted, p) })
		if len(both) > 0 {
			return landWait("the work depends on uncommitted edits you had when it started, in %s", namedPaths(both))
		}
	}
	f, err := conflictFailure(ctx, root, st.Branch, tip, tree, conflicts, undecided)
	if err != nil {
		return landWait("the conflict could not be read: %v", err)
	}
	return repairable(f)
}

func (s *JobStore) setLanding(j *Job, state string) {
	j.mu.Lock()
	// A proposal job sends a commit to check too, and never lands.
	if j.Sync.Landing != nil {
		j.Sync.Landing.State = state
	}
	j.mu.Unlock()
	s.save(j)
}

// moveLanding puts commit on the branch. again says the branch moved first, so it has to be merged anew.
func (s *JobStore) moveLanding(ctx context.Context, j *Job, t *target, commit string, verified, hooksChanged bool) (outcome landOutcome, again bool) {
	j.mu.Lock()
	st := j.Sync
	l := st.Landing
	if ctx.Err() != nil || j.Status != "running" || st.Pending == nil || st.Pending.Status != "done" {
		j.mu.Unlock()
		return landWait("%s", landCanceledBy), false
	}
	l.moving, l.Commit, l.Verified, l.HooksChanged, l.Worktree = true, commit, verified, hooksChanged, t.Worktree
	j.mu.Unlock()
	// A restart looks for this commit on the branch, so it is saved before the branch moves.
	if err := s.save(j); err != nil {
		return landWait("the landing could not be saved: %v", err), false
	}
	moveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), landMoveLimit)
	defer cancel()
	var on, asked bool
	err := retryMove(moveCtx, func() (again bool, err error) {
		err = moveBranch(moveCtx, t, commit)
		// The move is judged by its result, whatever it reported, and not by a context it used up.
		var taken *landTakenError
		var readErr error
		if errors.As(err, &taken) {
			on = true
		} else if on, readErr = landedOn(t.Root, t.Branch, commit); readErr != nil {
			return false, &landUnknownError{readErr}
		}
		j.mu.RLock()
		asked = l.cancelAsked
		j.mu.RUnlock()
		var moved *landTipMovedError
		var blocked *landOverwriteError
		var partial *landPartialError
		final := on || asked || errors.Is(err, errLandHeadMoved) || errors.As(err, &moved) || errors.As(err, &blocked) || errors.As(err, &partial)
		return !final, err
	})
	var unknown *landUnknownError
	if errors.As(err, &unknown) {
		out := landWait("whether %s got the commit %s could not be read: %v", t.Branch, commit, unknown.err)
		out.commit, out.unknown = commit, true
		return out, false
	}
	if !on {
		j.mu.Lock()
		l.moving, l.Commit = false, ""
		j.mu.Unlock()
		var moved *landTipMovedError
		var partial *landPartialError
		switch {
		case errors.As(err, &partial):
			return partialOutcome(t.Worktree, "", err), false
		case asked:
			return landWait("%s", landCanceledBy), false
		case err == nil, errors.As(err, &moved), errors.Is(err, errLandHeadMoved):
			return landOutcome{}, true
		}
		return landWait("%v", err), false
	}
	var taken *landTakenError
	if errors.As(err, &taken) {
		commit = taken.commit
	}
	if err != nil {
		log.Printf("job %s: its work is on %s although the move failed: %v", j.ID, t.Branch, err)
	}
	s.warnUnclean(moveCtx, j, t, commit)
	landMoved()
	return landOutcome{landed: true, commit: commit, verified: verified, hooksChanged: hooksChanged}, false
}

func partialOutcome(worktree, when string, partial error) landOutcome {
	out := landWait("%s%s may hold part of the landing", when, worktree)
	out.partial = partial.Error()
	return out
}

type landUnknownError struct{ err error }

func (e *landUnknownError) Error() string { return e.err.Error() }

// retryMove runs call while it says it may succeed later, for at most landLockWait.
func retryMove(ctx context.Context, call func() (again bool, err error)) error {
	for deadline := time.Now().Add(landLockWait); ; {
		again, err := call()
		if err == nil || !again || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(landRetryDelay):
		}
	}
}

// landedOn reports whether the branch holds commit, with time of its own.
func landedOn(root, branch, commit string) (on bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), landCleanupLimit)
	defer cancel()
	return containsLanding(ctx, root, branch, commit)
}

// warnUnclean says which files of a landed commit the branch's worktree does not hold as
// committed.
func (s *JobStore) warnUnclean(ctx context.Context, j *Job, t *target, commit string) {
	now, err := landTarget(ctx, t.Root, t.Branch)
	if err != nil || now.Worktree == "" {
		return
	}
	changed, err := landChangedPaths(ctx, t.Root, t.Tip, commit)
	if err == nil {
		var differ []string
		if differ, err = dirtyOverlap(ctx, now, changed); len(differ) > 0 {
			s.addWarning(j, fmt.Sprintf("The work landed, and in %s these files differ from the commit and were left as they are: %s", now.Worktree, namedPaths(differ)))
		}
	}
	if err != nil {
		log.Printf("job %s: its landing in %s could not be looked at: %v", j.ID, now.Worktree, err)
	}
}

func (s *JobStore) addWarning(j *Job, warning string) {
	j.mu.Lock()
	j.Sync.addWarningsLocked(j.Machine, warning)
	j.mu.Unlock()
}

// commandRefused reports an answer to a command that asking again cannot change.
func commandRefused(err error) bool {
	var refused *hostError
	return errors.As(err, &refused) && slices.Contains([]string{"env_file", "exec_failed", "invalid_request"}, refused.Code)
}

// checkSendSafe runs the checks of a launch over what a commit brings to the job's host that it
// does not have yet: the repository's scan and size limit, without the launch's way past the
// limit. Whatever is sent to a host goes through here.
func checkSendSafe(ctx context.Context, root string, st *jobSync, commit string, have []string) error {
	cfg, err := loadRepoConfig(ctx, &repoSnapshot{Root: root, CommonDir: st.CommonDir, Base: st.Base}, "linux")
	if err != nil {
		return err
	}
	// The host has the snapshot and the job's own result.
	held, err := localCommits(ctx, root, append([]string{st.Base, st.Result}, have...))
	if err != nil {
		return err
	}
	snap := &repoSnapshot{Root: root, CommonDir: st.CommonDir, Head: st.Head, Base: commit, known: held[:min(len(held), maxKnownCommits)]}
	return checkSnapshotSafe(ctx, snap, cfg, false)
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
// means both passed. A failure is the author's to fix only when the branch tip passes by itself.
func (s *JobStore) checkLanding(ctx context.Context, j *Job, st *jobSync, root, tip, tree, combined string) *landOutcome {
	fail := func(format string, args ...any) *landOutcome {
		out := landWait(format, args...)
		return &out
	}
	j.mu.RLock()
	machine := j.Machine
	j.mu.RUnlock()
	target, err := s.sendCheckCommit(ctx, j, st, root, combined)
	if err != nil {
		return fail("the combined commit could not be sent to %s: %v", machine, err)
	}
	// One slot for the check and for the look at the tip that may follow it.
	release, err := acquireCommandSlot(ctx, machine, target.MaxCommands)
	if err != nil {
		return fail("%s", landCanceledBy)
	}
	defer release()
	why, said, err := s.runCheckSteps(ctx, j, st, target, "landing")
	switch {
	case ctx.Err() != nil:
		return fail("%s", landCanceledBy)
	case err != nil:
		return fail("%v", err)
	case why == "":
		return nil
	}
	reason := why
	if short, _ := tailCut(said, maxLandOutputInNote); short != "" {
		reason += "; last output: " + short
	}

	key := strings.Join([]string{machine, st.CommonDir, tip, st.Setup, st.Check, st.EnvFile}, "\x00")
	broken, known := tipChecks.Load(key)
	tipWhy, _ := broken.(string)
	if !known {
		unknown := func(err error) *landOutcome {
			return fail("%s; whether %s fails without the job's change too could not be told: %v", why, st.Branch, err)
		}
		if _, err := gitOutput(ctx, root, nil, "update-ref", syncRefPrefix+landCheckStem+j.ID+"/base", tip); err != nil {
			return unknown(err)
		}
		if _, err = s.sendCheckCommit(ctx, j, st, root, tip); err == nil {
			tipWhy, _, err = s.runCheckSteps(ctx, j, st, target, "landing: "+st.Branch+" without the job's change")
		}
		switch {
		case ctx.Err() != nil:
			return fail("%s", landCanceledBy)
		case err != nil:
			return unknown(err)
		}
		keepTipCheck(key, tipWhy)
	}
	if tipWhy != "" {
		if s.distrust(j, st, tipWhy) {
			return &landOutcome{distrusted: true}
		}
		return fail("%s, and %s fails without the job's change too, so no repair was tried%s", why, st.Branch, strings.TrimPrefix(reason, why))
	}
	full, _ := tailCut(said, maxRepairOutput)
	out := repairable(repairFailure{reason: reason, detail: why + "; its last output:\n" + full, tip: tip, tree: tree})
	return &out
}

// sendCheckCommit puts commit, which the ref of the job's check checkout holds, into a new checkout
// on the job's host.
func (s *JobStore) sendCheckCommit(ctx context.Context, j *Job, st *jobSync, root, commit string) (target *remoteMachine, err error) {
	j.mu.RLock()
	machine := j.Machine
	j.mu.RUnlock()
	id := landCheckStem + j.ID
	// The same rule as for collecting: what can change is tried again within the limit.
	sendCtx, sent := context.WithTimeout(ctx, syncCollectLimit)
	defer sent()
	var refused error
	err = retryHost(sendCtx, j.ID, "sending the commit to check", func() (err error) {
		if target, err = syncTarget(machine); err != nil {
			return err
		}
		hub, err := hubID()
		if err != nil {
			return err
		}
		// A checkout an earlier try or a killed hub left would be refused for its other commit.
		if err := s.removeLandCheckout(sendCtx, j); err != nil {
			return fmt.Errorf("the earlier check checkout on %s stays: %w", machine, err)
		}
		s.setLanding(j, landChecking)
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
		if refused = checkSendSafe(sendCtx, root, st, commit, have); refused != nil {
			return nil
		}
		needed, err := bundleNeeded(sendCtx, root, commit, have)
		if err != nil {
			return err
		}
		var bundle func(io.Writer) error
		if needed {
			bundle = func(w io.Writer) error { return writeBundle(sendCtx, root, id, commit, have, w) }
		}
		_, err = hostSyncReceive(sendCtx, target, syncReceive{RepoKey: st.RepoKey, JobID: id, HubID: hub, Base: commit, Branch: st.Branch, HostCopy: st.HostCopy}, bundle)
		return err
	})
	if err == nil {
		err = refused
	}
	return target, err
}

// runCheckSteps runs setup and then the check in the check checkout. why is what failed, else empty.
func (s *JobStore) runCheckSteps(ctx context.Context, j *Job, st *jobSync, target *remoteMachine, label string) (why, said string, err error) {
	j.mu.RLock()
	machine, logPath := j.Machine, j.LogPath+".stderr"
	j.mu.RUnlock()
	hub, err := hubID()
	if err != nil {
		return "", "", fmt.Errorf("the check could not run: %w", err)
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return "", "", fmt.Errorf("the check could not run: %w", err)
	}
	defer logFile.Close()
	tail := &tailBuffer{max: setupTailBytes}
	output := func(data string) {
		_, _ = io.WriteString(logFile, data)
		_, _ = io.WriteString(tail, data)
	}
	steps := []struct{ what, command string }{{setupStepName, st.Setup}, {"the check", st.Check}}
	for _, step := range steps {
		if step.command == "" {
			continue
		}
		output("\n[" + label + ": " + step.what + "]\n")
		var result hostCommandResult
		var timedOut bool
		runCtx, ran := context.WithTimeout(ctx, syncSetupLimit+syncCollectLimit)
		again := func(err error) bool { return !permanentHostError(err) && !commandRefused(err) }
		err = retryWhile(runCtx, j.ID+": "+step.what, again, func() (err error) {
			result, timedOut, err = runHostCommand(runCtx, j.ID, target, hostCommand{JobID: landCheckStem + j.ID, HubID: hub, Command: step.command, EnvFile: st.EnvFile}, step.what, output)
			return err
		})
		ran()
		switch {
		case err != nil:
			return "", "", fmt.Errorf("%s could not run on %s: %w", step.what, machine, err)
		case timedOut:
			why = fmt.Sprintf("did not finish within %s", syncSetupLimit)
		case result.ExitCode != 0:
			why = fmt.Sprintf("failed with exit code %d", result.ExitCode)
		default:
			continue
		}
		return fmt.Sprintf("%s %s on %s", step.what, why, machine), sanitizeSecretString(strings.TrimSpace(tail.String())), nil
	}
	return "", "", nil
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

// recoverLanding takes up a landing a restart cut off. It takes its place in line at once, and
// what became of a move is looked at there, so the hub's start waits for nothing.
func (s *JobStore) recoverLanding(j *Job) {
	j.mu.Lock()
	if j.Sync.Pending.Status != "done" && (j.Sync.Landing == nil || j.Sync.Landing.Commit == "") {
		if j.Sync.Landing == nil {
			j.Sync.Landing = &landState{}
		}
		j.mu.Unlock()
		ended := s.finishLanding(j, landWait("%s", landCanceledBy))
		goSync(func() {
			if ended {
				s.publishSync(j)
			} else {
				s.save(j)
			}
			s.dropLandLeftovers(j)
		})
		return
	}
	run := s.startLandingLocked(j)
	j.mu.Unlock()
	goSync(func() {
		s.dropLandLeftovers(j)
		run()
	})
}

func (s *JobStore) dropLandLeftovers(j *Job) {
	j.mu.RLock()
	root := j.Sync.CommonDir
	j.mu.RUnlock()
	s.removeLandCheckout(context.Background(), j)
	if err := dropSnapshot(context.Background(), root, landCheckStem+j.ID); err != nil {
		log.Printf("job %s: the ref of the checked commit could not be removed: %v", j.ID, err)
	}
}

// takeUpMove settles a move a restart cut off. false says there is none, or that it wrote nothing:
// the landing starts from the beginning.
func (s *JobStore) takeUpMove(j *Job) (landOutcome, bool) {
	j.mu.RLock()
	st := *j.Sync
	l := *st.Landing
	j.mu.RUnlock()
	if l.Commit == "" {
		return landOutcome{}, false
	}
	if st.Land == landApply {
		return s.takeUpApply(j, st, l)
	}
	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		root = st.CommonDir
	}
	ctx, cancel := context.WithTimeout(context.Background(), landMoveLimit)
	defer cancel()
	moved, err := finishMove(ctx, root, st.Branch, l.Commit, l.Worktree)
	var partial *landPartialError
	var taken *landTakenError
	if errors.As(err, &taken) {
		moved, l.Commit, err = true, taken.commit, nil
	}
	switch {
	case moved:
		if tip, err := gitCommit(ctx, root, l.Commit+"^"); err == nil {
			s.warnUnclean(ctx, j, &target{Root: root, Branch: st.Branch, Tip: tip}, l.Commit)
		}
		return landOutcome{landed: true, commit: l.Commit, verified: l.Verified, hooksChanged: l.HooksChanged}, true
	case errors.As(err, &partial):
		return partialOutcome(l.Worktree, "the Supervisor restarted while it moved "+st.Branch+": ", err), true
	case err != nil:
		out := landWait("whether %s got the commit %s could not be read: %v", st.Branch, l.Commit, err)
		out.commit, out.unknown = l.Commit, true
		return out, true
	case st.Pending.Status != "done":
		return landWait("%s", landCanceledBy), true
	}
	j.mu.Lock()
	j.Sync.Landing.Commit, j.Sync.Landing.Worktree, j.Sync.Landing.moving = "", "", false
	j.mu.Unlock()
	return landOutcome{}, false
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
