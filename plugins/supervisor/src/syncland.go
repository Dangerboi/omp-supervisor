package main

import (
	"context"
	"errors"
	"fmt"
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
	landCanceledBy = "the job was canceled during the landing"

	// landLockWait is how long a move that fails, as under a git lock, is tried again.
	landLockWait = 20 * time.Second
)

var (
	// landMoved is where a test stands between the move of the branch and the end of the job.
	landMoved = func() {}
)

// landState is guarded by the job's mu.
type landState struct {
	State       string `json:"state"`
	FrameBase   string `json:"frame_base,omitempty"`
	FrameResult string `json:"frame_result,omitempty"`
	// Commit is what landed on the branch.
	Commit string `json:"commit,omitempty"`
	// Unknown is the commit of a move after which the branch could not be read: it may hold it.
	Unknown  string   `json:"unknown_commit,omitempty"`
	Reason   hostNote `json:"reason"`
	Verified bool     `json:"verified,omitempty"`
	// HooksChanged says the hooks changed files after the check.
	HooksChanged bool `json:"hooks_changed,omitempty"`
	// Handed says the parent session has to take the work from here.
	Handed bool `json:"handed,omitempty"`
	// Held says the branch already holds the job's change, so a continuation starts from it.
	Held bool `json:"held,omitempty"`
	// Applied says the change is in the folder as uncommitted edits.
	Applied bool `json:"applied,omitempty"`

	// Partial is a write that stopped halfway, whole: its commands may not be cut.
	Partial string `json:"partial,omitempty"`

	// Move is the write in progress, nil for none. A cancel cannot stop it any more; cancelAsked is
	// one that came then.
	Move        *landMove `json:"move,omitempty"`
	cancelAsked bool
}

// landMove is a write into a folder, saved before it starts so that a restart can see what became
// of it. It is never changed once set.
type landMove struct {
	// Commit is what the branch moves to, or what an apply makes of the folder's snapshot Before.
	Commit string `json:"commit"`
	Before string `json:"before,omitempty"`
	// Worktree is where files are written, "" where the branch is checked out nowhere.
	Worktree     string `json:"worktree,omitempty"`
	Verified     bool   `json:"verified,omitempty"`
	HooksChanged bool   `json:"hooks_changed,omitempty"`
}

type landOutcome struct {
	reason string
	// landed says the change is where it was to go; commit is the branch's, with what the check says of it.
	landed, verified bool
	commit           string
	// hooksChanged says the commit's files are not the ones the check ran on.
	hooksChanged bool
	// unknown says whether it was written could not be read; commit is then what may have been.
	unknown      bool
	held, handed bool
	// partial says what a write that stopped halfway left, with the commands to finish and undo it.
	partial string
	// repair is what the job's author is asked to fix before the outcome is settled.
	repair *repairFailure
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

// landKey names a repository's landing line: whoever holds its one slot has the folder to itself.
func landKey(commonDir string) string { return landLine + commonDir }

func landLineOf(commonDir string) func(context.Context) (func(), error) {
	return reserveCommandSlot(landLine+commonDir, 1)
}

// startLandingLocked takes a collected job into landing. The returned func lands it and ends the job.
func (s *JobStore) startLandingLocked(j *Job) func() {
	ctx, cancel := context.WithCancel(context.Background())
	st := j.Sync
	st.cancel, st.Phase = cancel, syncLanding
	frame := st.frame()
	next := &landState{State: landMerging, FrameBase: frame, FrameResult: st.Result}
	if st.Landing != nil {
		// A move a restart cut off, which runLanding takes up first; too late to cancel.
		next.Move = st.Landing.Move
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
	j.mu.RLock()
	applies := j.Sync.Land == landApply
	j.mu.RUnlock()
	if applies {
		// Nothing reads the index after a landing.
		_ = os.RemoveAll(applyDir(j.ID))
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
	// The commands of a half written folder name the refs, and one that could not be read may be one.
	if applies && outcome.partial == "" && !outcome.unknown {
		dropApplyRefs(j)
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
	l.Move = nil
	l.Partial = sanitizeSecretString(outcome.partial)
	l.Held, l.Handed = outcome.held || outcome.landed, outcome.handed
	l.Verified = outcome.landed && outcome.verified
	if outcome.landed {
		l.State, l.Commit, l.Reason, l.HooksChanged = landLanded, outcome.commit, hostNote{}, outcome.hooksChanged
		l.Applied, l.Unknown = st.Land == landApply, ""
		st.Landed = true
	} else {
		l.State, l.Commit, l.Reason, l.Unknown = landWaiting, "", hostNote{j.Machine, outcome.reason}, ""
		if outcome.unknown {
			l.Unknown = outcome.commit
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
	if private.keepsFromLanding() {
		return landWait(`"land" is "branch" in the private entry of the repository`)
	}
	if len(st.Unfinished) > 0 {
		out := landWait("the agent left an unfinished %s", strings.Join(st.Unfinished, " and "))
		// After a repair that is the parent's to sort out.
		out.handed = tries > 0
		return out
	}
	root := st.gitRoot()
	if st.Land == landApply {
		// Writing into the folder needs the folder itself.
		if root != st.Root {
			return landWait("the folder %s does not exist any more", st.Root)
		}
		if st.Attached && !sessionThere(ctx, j) {
			return landWait("%s, so nothing was changed in %s", j.noSession(), st.Root)
		}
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

	var stuck landOutcome
	for moves := 0; ; moves++ {
		if moves > maxLandMoves {
			if stuck.reason != "" {
				return stuck
			}
			return landWait("%s kept moving: it changed %d times while it was being landed", firstNonEmpty(st.Branch, root), moves)
		}
		s.setLanding(j, landMerging)
		// What the change is merged onto: the branch t, or with env a snapshot of the folder.
		var t *target
		var env []string
		tip, name := "", applyFolder
		if st.Land == landApply {
			tip, env, err = folderNow(ctx, root, j.ID)
		} else if t, err = landTarget(ctx, root, st.Branch); err == nil {
			tip, name = t.Tip, t.Branch
			if moves == 0 && st.Check == "" {
				asked := st
				goSync(func() { s.proposeCommands(j, asked, t.Tip) })
			}
		}
		if err != nil {
			return landWait("%v", err)
		}
		tree, conflicts, err := mergeFrame(ctx, root, l.FrameBase, tip, l.FrameResult)
		if err != nil {
			return landWait("the merge could not be made: %v", err)
		}
		if len(conflicts) > 0 {
			return s.landConflicted(ctx, root, &st, tip, tree, conflicts, untouched)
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
				tip: tip, tree: tree, conflicts: true, markerless: open,
			})
		}
		tipTree, err := gitOutput(ctx, root, nil, "rev-parse", tip+"^{tree}")
		if err != nil {
			return landWait("%v", err)
		}
		if tree == tipTree {
			out := landWait("%s already holds the job's change", name)
			out.held = true
			return out
		}
		var outcome landOutcome
		var again bool
		switch st.Land {
		case landApply:
			if outcome, again = s.applyToFolder(ctx, j, root, tip, env, tree); again {
				if why := j.applyStop(ctx); why != "" {
					return landWait("%s, so nothing was changed in %s", why, root)
				}
			}
		default:
			outcome, again = s.landOnBranch(ctx, j, &st, t, tree, tipTree, title)
		}
		if !again {
			return outcome
		}
		// What to say should it go on moving.
		stuck = outcome
	}
}

// landOnBranch checks and commits the merged tree and moves the branch t to it. again says the
// branch moved, or the check is not to be believed, so it has to be merged anew.
func (s *JobStore) landOnBranch(ctx context.Context, j *Job, st *jobSync, t *target, tree, tipTree, title string) (outcome landOutcome, again bool) {
	root := t.Root
	changed, err := landChangedPaths(ctx, root, tipTree, tree)
	if err != nil {
		return landWait("%v", err), false
	}
	overlap, err := dirtyOverlap(ctx, t, changed)
	if err != nil {
		return landWait("the worktree of %s could not be read: %v", st.Branch, err), false
	}
	if len(overlap) > 0 {
		return landWait("%s has uncommitted or ignored content the landing would overwrite: %s", t.Worktree, namedPaths(overlap)), false
	}
	verified := false
	if st.Check != "" {
		combined, err := hubCommit(ctx, root, "", "omp-supervisor check of "+j.ID, tree, nil, t.Tip)
		if err != nil {
			return landWait("the combined commit could not be made: %v", err), false
		}
		failed, distrusted := s.checkLanding(ctx, j, st, root, t.Tip, tree, combined)
		dropCheckRef(ctx, root, j.ID)
		if distrusted {
			st.Check = ""
			return landOutcome{}, true
		}
		if failed != nil {
			return *failed, false
		}
		verified = true
		now, err := landTarget(ctx, root, st.Branch)
		if err != nil {
			return landWait("%v", err), false
		}
		if now.Tip != t.Tip {
			return landOutcome{}, true
		}
	}
	commit, err := commitLanding(ctx, landOptions{Root: root, Parent: t.Tip, Tree: tree, Title: title, JobID: j.ID, Dir: landDir(), Verified: verified})
	if errors.Is(err, errNothingToLand) {
		return landWait("the commit would be empty: %v", err), false
	}
	if err != nil {
		return landWait("%v", err), false
	}
	landed, err := gitOutput(ctx, root, nil, "rev-parse", commit+"^{tree}")
	if err != nil {
		return landWait("%v", err), false
	}
	return s.moveLanding(ctx, j, t, commit, verified, verified && landed != tree)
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
	l.Move = &landMove{Commit: commit, Worktree: t.Worktree, Verified: verified, HooksChanged: hooksChanged}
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
		l.Move = nil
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

// checkSendSafe runs the checks of a launch over what a commit brings to the job's host that it
// does not have yet: the repository's scan and size limit, without the launch's way past the
// limit. Whatever is sent to a host goes through here.
func checkSendSafe(ctx context.Context, root string, st *jobSync, commit string, have []string) error {
	cfg, err := loadRepoSettings(ctx, &repoSnapshot{Root: root, CommonDir: st.CommonDir, Base: st.Base})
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

// recoverLanding takes up a landing a restart cut off. It takes its place in line at once, and
// what became of a move is looked at there, so the hub's start waits for nothing.
func (s *JobStore) recoverLanding(j *Job) {
	j.mu.Lock()
	if j.Sync.Pending.Status != "done" && (j.Sync.Landing == nil || j.Sync.Landing.Move == nil) {
		if j.Sync.Landing == nil {
			j.Sync.Landing = &landState{}
		}
		j.mu.Unlock()
		// A killed hub may have left the index of an apply that wrote nothing.
		_ = os.RemoveAll(applyDir(j.ID))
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
	dropCheckRef(context.Background(), root, j.ID)
}

// takeUpMove settles a write a restart cut off. false says there is none, or that it wrote nothing:
// the landing starts from the beginning.
func (s *JobStore) takeUpMove(j *Job) (landOutcome, bool) {
	j.mu.RLock()
	st := *j.Sync
	move := st.Landing.Move
	j.mu.RUnlock()
	if move == nil {
		return landOutcome{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), landMoveLimit)
	defer cancel()
	var out *landOutcome
	if st.Land == landApply {
		out = takeUpApply(ctx, j.ID, *move)
	} else {
		out = s.takeUpBranch(ctx, j, st.gitRoot(), st.Branch, *move)
	}
	switch {
	case out != nil:
		return *out, true
	case st.Pending.Status != "done":
		return landWait("%s", landCanceledBy), true
	}
	j.mu.Lock()
	j.Sync.Landing.Move = nil
	j.mu.Unlock()
	return landOutcome{}, false
}

// takeUpBranch looks at the move of branch that a restart cut off. nil says that it wrote nothing.
func (s *JobStore) takeUpBranch(ctx context.Context, j *Job, root, branch string, move landMove) *landOutcome {
	commit := move.Commit
	moved, err := finishMove(ctx, root, branch, commit, move.Worktree)
	var partial *landPartialError
	var taken *landTakenError
	if errors.As(err, &taken) {
		moved, commit, err = true, taken.commit, nil
	}
	var out landOutcome
	switch {
	case moved:
		if tip, err := gitCommit(ctx, root, commit+"^"); err == nil {
			s.warnUnclean(ctx, j, &target{Root: root, Branch: branch, Tip: tip}, commit)
		}
		out = landOutcome{landed: true, commit: commit, verified: move.Verified, hooksChanged: move.HooksChanged}
	case errors.As(err, &partial):
		out = partialOutcome(move.Worktree, "the Supervisor restarted while it moved "+branch+": ", err)
	case err != nil:
		out = landWait("whether %s got the commit %s could not be read: %v", branch, commit, err)
		out.commit, out.unknown = commit, true
	default:
		return nil
	}
	return &out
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
