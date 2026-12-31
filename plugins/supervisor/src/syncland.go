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
	landLine        = "land\x00"
	landCheckStem   = "land-"
	landCanceledBy  = "the job was canceled during the landing"

	// landLockWait is how long a move that fails, as under a git lock, is tried again.
	landLockWait = 20 * time.Second
)

// landState is guarded by the job's mu.
type landState struct {
	State       string `json:"state"`
	FrameBase   string `json:"frame_base,omitempty"`
	FrameResult string `json:"frame_result,omitempty"`
	Commit      string `json:"commit,omitempty"`
	// Unknown is the commit of a move after which the branch could not be read: it may hold it.
	Unknown      string   `json:"unknown_commit,omitempty"`
	Reason       hostNote `json:"reason"`
	Verified     bool     `json:"verified,omitempty"`
	HooksChanged bool     `json:"hooks_changed,omitempty"`
	// Handed says the parent session has to take the work from here.
	Handed bool `json:"handed,omitempty"`
	// Held says the branch already holds the job's change, so a continuation starts from it.
	Held bool `json:"held,omitempty"`
	// Applied says the change is in the folder as uncommitted edits.
	Applied bool `json:"applied,omitempty"`
	// LeftBranch says a job that applies goes onto its start branch as a commit: its folder is on it no more.
	LeftBranch bool `json:"left_branch,omitempty"`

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
	// Writing says an apply may have written into the folder: before that, a restart has nothing to look for.
	Writing bool `json:"writing,omitempty"`
	// Worktree is where files are written, "" where the branch is checked out nowhere.
	Worktree     string `json:"worktree,omitempty"`
	Verified     bool   `json:"verified,omitempty"`
	HooksChanged bool   `json:"hooks_changed,omitempty"`
}

type landOutcome struct {
	reason           string
	landed, verified bool
	commit           string
	hooksChanged     bool
	// unknown says whether it was written could not be read; commit is then what may have been.
	unknown      bool
	held, handed bool
	partial      string
	repair       *repairFailure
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

// Whoever holds the one slot of a repository's landing line has the folder to itself.
func landKey(commonDir string) string { return landLine + commonDir }

func landLineOf(commonDir string) func(context.Context) (func(), error) {
	return reserveCommandSlot(landKey(commonDir), 1)
}

func (s *JobStore) startLandingLocked(j *Job) func() {
	ctx, cancel := context.WithCancel(context.Background())
	st := j.Sync
	st.cancel, st.Phase = cancel, syncLanding
	frame := st.frame()
	next := &landState{State: landMerging, FrameBase: frame, FrameResult: st.Result}
	if st.Landing != nil {
		// A move a restart cut off, which runLanding takes up first; too late to cancel.
		next.Move, next.LeftBranch = st.Landing.Move, st.Landing.LeftBranch
	}
	st.Landing = next
	wait := landLineOf(st.CommonDir)
	return func() {
		defer cancel()
		s.runLanding(ctx, j, wait)
	}
}

// keptBySettings is the outcome of work the private entry keeps on its own branch, nil for any other.
func keptBySettings(st *jobSync) (*configKeys, *landOutcome) {
	private, err := enabledEntry(st.CommonDir)
	if err != nil {
		out := landWait("%v", err)
		return nil, &out
	}
	if why := private.keepsFromLanding(st.Branch); why != "" {
		out := landWait("%s in the private entry of the repository", why)
		return nil, &out
	}
	return private, nil
}

func (s *JobStore) runLanding(ctx context.Context, j *Job, wait func(context.Context) (func(), error)) {
	var outcome landOutcome
	j.mu.RLock()
	st := *j.Sync
	moving := st.Landing.Move != nil
	j.mu.RUnlock()
	// What will not land holds nobody up and waits for nobody. A write a restart cut off is settled first.
	var kept *landOutcome
	line := ctx
	if !moving {
		if _, kept = keptBySettings(&st); kept != nil {
			left, leave := context.WithCancel(ctx)
			leave()
			line = left
		}
	}
	release, err := wait(line)
	if kept != nil {
		outcome = *kept
		if err == nil {
			release()
		}
	} else if err != nil {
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

// True means this ended the job and the caller publishes it. A second cancel may have ended it already.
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
		l.Applied, l.Unknown = st.applies(), ""
		st.Landed = true
	} else {
		l.State, l.Commit, l.Reason, l.Unknown = landWaiting, "", hostNote{j.Machine, outcome.reason}, ""
		if outcome.unknown {
			l.Unknown = outcome.commit
		}
		log.Printf("job %s: its work waits on %s: %s", j.ID, st.ResultBranch, outcome.reason)
	}
	// What is handed over the parent brings into the folder itself.
	if st.applies() && (outcome.landed || outcome.held || outcome.handed) {
		st.InFolder = true
	}
	if j.Status != "running" || st.Pending == nil {
		return false
	}
	j.settleSyncLocked()
	return true
}

// The caller holds the repository's place in line.
func (s *JobStore) land(ctx context.Context, j *Job) landOutcome {
	j.mu.RLock()
	st := *j.Sync
	l := *st.Landing
	st.Landing = &l
	tries := st.Repair.triesOf(j.ID)
	title := firstNonEmpty(j.Title, j.SessionTitle)
	j.mu.RUnlock()

	// Both may have changed since the launch.
	private, kept := keptBySettings(&st)
	if kept != nil {
		return *kept
	}
	if len(st.Unfinished) > 0 {
		out := landWait("the agent left an unfinished %s", strings.Join(st.Unfinished, " and "))
		// After a repair that is the parent's to sort out.
		out.handed = tries > 0
		return out
	}
	if st.Attached && !sessionThere(ctx, j) {
		return landWait("%s, so nothing was changed in %s", j.noSession(), st.Root)
	}
	root := st.gitRoot()
	marked, err := markedFiles(ctx, root, l.FrameBase, l.FrameResult)
	if err != nil {
		return landWait("the result could not be read: %v", err)
	}
	// Markers an author left after a repair are a failed try; those of its first turn never land.
	if len(marked) > 0 && tries == 0 {
		return landWait("the result holds conflict markers in %s", namedPaths(marked))
	}

	st.Setup, st.Check = private.trusted(st.Platform, st.Setup, st.Check)
	untouched, err := s.pruneUndecided(ctx, j, root, l.FrameResult)
	if err != nil {
		return landWait("the repaired result could not be read: %v", err)
	}

	var stuck landOutcome
	proposed := false
	for moves := 0; ; moves++ {
		if moves > maxLandMoves {
			if stuck.reason != "" {
				return stuck
			}
			return landWait("%s kept moving: it changed %d times while it was being landed", firstNonEmpty(st.Branch, root), moves)
		}
		before := st.gitRoot()
		outcome, again := s.landOnce(ctx, j, &st, &proposed, title, marked, untouched)
		// A worktree that went meanwhile leaves the work to its branch.
		gone := !outcome.landed && !outcome.unknown && outcome.partial == "" && st.gitRoot() != before
		if !again && !gone {
			return outcome
		}
		stuck = outcome
	}
}

// landOnce merges the work and puts it where it belongs. again says that place changed meanwhile.
func (s *JobStore) landOnce(ctx context.Context, j *Job, st *jobSync, proposed *bool, title string, marked, untouched []string) (outcome landOutcome, again bool) {
	root, l := st.gitRoot(), st.Landing
	if st.Land == landApply {
		on, err := onStartBranch(ctx, st)
		if err != nil {
			return landWait("the branch of %s could not be read: %v", st.Root, err), false
		}
		j.mu.Lock()
		j.Sync.Landing.LeftBranch, l.LeftBranch = !on, !on
		j.mu.Unlock()
	}
	s.setLanding(j, landMerging)
	// What the change is merged onto: the branch t, or with env a snapshot of the folder.
	var t *target
	var env []string
	var err error
	tip, name := "", applyFolder
	if st.applies() {
		if tip, env, err = folderNow(ctx, root, j.ID); err != nil {
			return landWait("%v", err), false
		}
		syncStep("snapshot")
		if on, err := onStartBranch(ctx, st); err != nil {
			return landWait("the branch of %s could not be read: %v", st.Root, err), false
		} else if !on {
			return landOutcome{}, true
		}
	} else {
		if t, err = landTarget(ctx, root, st.Branch); err != nil {
			return landWait("%v", err), false
		}
		tip, name = t.Tip, t.Branch
	}
	tree, conflicts, err := mergeFrame(ctx, root, l.FrameBase, tip, l.FrameResult)
	if err != nil {
		return landWait("the merge could not be made: %v", err), false
	}
	tipTree, err := gitOutput(ctx, root, nil, "rev-parse", tip+"^{tree}")
	if err != nil {
		return landWait("%v", err), false
	}
	if st.InFolder && !st.applies() {
		left := fmt.Sprintf("your folder has left %s", st.Branch)
		if root != st.Root {
			left = fmt.Sprintf("the folder %s is gone", st.Root)
		}
		if len(conflicts) == 0 && tree == tipTree {
			return landWait("%s, and there is nothing in this for %s", left, st.Branch), false
		}
		return landWait("%s, and this builds on work that may have been put into the folder or fitted to its files, so it is not committed for you", left), false
	}
	if t != nil && !*proposed && st.Check == "" {
		*proposed = true
		asked := *st
		goSync(func() { s.proposeCommands(j, asked, t.Tip) })
	}
	if !st.applies() && (len(conflicts) > 0 || tree != tipTree) {
		drafts, err := draftsAtRisk(ctx, root, st, tip, len(conflicts) > 0)
		if err != nil {
			return landWait("your uncommitted edits could not be told from the work: %v", err), false
		}
		if len(drafts) > 0 {
			return landWait("the work depends on uncommitted edits you had when it started, in %s", namedPaths(drafts)), false
		}
	}
	if len(conflicts) > 0 {
		outcome = s.landConflicted(ctx, root, st, tip, tree, conflicts, untouched)
		if outcome.repair != nil {
			outcome.repair.folder = st.applies()
		}
		return outcome, false
	}
	// A file that the tip no longer has either is nothing to decide.
	open, err := pathsIn(ctx, root, tree, untouched)
	if err != nil {
		return landWait("the merged files could not be read: %v", err), false
	}
	if f := st.Repair.unsolved(j.ID, l.FrameResult, marked, open); f != nil {
		f.tip, f.folder, f.tree = tip, st.applies(), tree
		return repairable(*f), false
	}
	if tree == tipTree {
		outcome = landWait("%s already holds the job's change", name)
		outcome.held = true
		return outcome, false
	}
	if !st.applies() {
		return s.landOnBranch(ctx, j, st, t, tree, tipTree, title)
	}
	if outcome, again = s.applyToFolder(ctx, j, st, tip, env, tree); again {
		if why := j.applyStop(ctx); why != "" {
			return landWait("%s, so nothing was changed in %s", why, root), false
		}
	}
	return outcome, again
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
	// The check can outlast the session, or be the time in which one first reads the job.
	if j.attached() && !sessionThere(ctx, j) {
		return landWait("%s", j.noSession()), false
	}
	// The user may have changed the settings since the check started.
	if _, kept := keptBySettings(st); kept != nil {
		return *kept, false
	}
	return s.moveLanding(ctx, j, t, commit, verified, verified && landed != tree)
}

// draftsAtRisk are files with uncommitted edits the job started with that a landing on the branch could commit. A merge
// leaves those edits out by itself, but not from a file the job moved away, nor from what an author makes of a conflict.
// It asks for no renames: git may see them in the merge or not.
func draftsAtRisk(ctx context.Context, root string, st *jobSync, tip string, conflicted bool) ([]string, error) {
	// A repair starts from the branch tip, which has none of those edits, and so does what builds on it.
	if st.Repair.based() || st.Head == st.Base {
		return nil, nil
	}
	head := st.Head
	if head == "" {
		// The start had no commit yet: every file was uncommitted.
		var err error
		if head, err = gitOutput(ctx, root, nil, "hash-object", "-t", "tree", "--stdin"); err != nil {
			return nil, err
		}
	}
	var err error
	changed := func(from, to string) (paths []string) {
		if err == nil {
			paths, err = landChangedPaths(ctx, root, from, to)
		}
		return paths
	}
	within := func(tree string, paths []string) (found []string) {
		if err == nil {
			found, err = pathsIn(ctx, root, tree, paths)
		}
		return found
	}
	result := st.Landing.FrameResult
	// What the user had deleted is in no commit, and what they have committed since is on the branch.
	since := changed(st.Base, tip)
	drafts := slices.DeleteFunc(within(st.Base, changed(head, st.Base)), func(p string) bool { return !slices.Contains(since, p) })
	left := within(result, drafts)
	var touched []string
	if conflicted {
		// The second also has what a turn put back as it was at the start.
		touched = append(changed(st.Base, result), changed(st.Landing.FrameBase, result)...)
	}
	return slices.DeleteFunc(drafts, func(p string) bool {
		return slices.Contains(left, p) && !slices.Contains(touched, p)
	}), err
}

func (s *JobStore) landConflicted(ctx context.Context, root string, st *jobSync, tip, tree string, conflicts []landConflict, undecided []string) landOutcome {
	if st.applies() {
		// The folder's snapshot, which a repair starts from, has the user's uncommitted edits.
		f, err := conflictFailure(ctx, root, applyFolder, tip, tree, conflicts, undecided)
		if err != nil {
			return landWait("the conflict could not be read: %v", err)
		}
		return repairable(f)
	}
	f, err := conflictFailure(ctx, root, st.Branch, tip, tree, conflicts, undecided)
	if err != nil {
		return landWait("the conflict could not be read: %v", err)
	}
	return repairable(f)
}

func (j *Job) attached() bool {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.Sync.Attached
}

func (s *JobStore) setLanding(j *Job, state string) {
	j.mu.Lock()
	j.Sync.Landing.State = state
	j.mu.Unlock()
	s.save(j)
}

// moveLanding puts commit on the branch. again says the branch moved first, so it has to be merged anew.
func (s *JobStore) moveLanding(ctx context.Context, j *Job, t *target, commit string, verified, hooksChanged bool) (outcome landOutcome, again bool) {
	j.mu.Lock()
	st := j.Sync
	l := st.Landing
	if why := j.applyStopLocked(ctx); why != "" {
		j.mu.Unlock()
		return landWait("%s", why), false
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
	syncStep("moved")
	return landOutcome{landed: true, commit: commit, verified: verified, hooksChanged: hooksChanged}, false
}

func partialOutcome(worktree, when string, partial error) landOutcome {
	out := landWait("%s%s may hold part of the landing", when, worktree)
	out.partial = partial.Error()
	return out
}

type landUnknownError struct{ err error }

func (e *landUnknownError) Error() string { return e.err.Error() }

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

// Whatever is sent to a host goes through here: the scan and size limit of a launch, without its way past the
// limit.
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

// It takes its place in line at once and looks at a move there, so the hub's start waits for nothing.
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
	if move.Before != "" {
		out = takeUpApply(ctx, j.ID, &st, *move)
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

// A single marker line, such as the underline of a heading, is not a conflict.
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
