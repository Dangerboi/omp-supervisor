package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	landRepairing      = "repairing"
	defaultRepairTries = 2
	maxRepairTries     = 10
	// repairStem marks the ref of the commit that a repair's checkout is set to.
	repairStem            = "repair-"
	maxRepairOutput       = 8000
	maxRepairEndedMessage = 300
	// keepAsGiven starts a line of the author's final report that decides a file it left unchanged.
	keepAsGiven  = "KEEP AS GIVEN: "
	maxTipChecks = 256
)

// repairFailure is a conflict or a failed check that the job's author can be asked to fix.
type repairFailure struct {
	// reason is for the result, detail for the author. failed and failedDetail are those of the
	// conflict or check that a later failure of the repair itself goes back to; empty means these.
	reason, detail, failed, failedDetail string
	// tip and tree are the branch tip and the merged tree the author gets.
	tip, tree string
	conflicts bool
	// markerless are conflicted files that hold one side and no markers.
	markerless []string
	// folder says tip is a snapshot of the caller's folder, which an apply writes into.
	folder bool
}

// undecidedFiles is replaced, never changed, as the record that holds it is.
type undecidedFiles struct {
	Commit string   `json:"commit"`
	Paths  []string `json:"paths"`
}

// repairRecord is all a job keeps of its last repair. It is written before the checkout is
// touched; closeRepairLocked alone ends it being open.
type repairRecord struct {
	// Job is whose repair it is: a continuation keeps the record, and its own tries.
	Job string `json:"job"`
	// Commit is what the checkout was set to, and Frame the branch tip in it.
	Commit    string `json:"commit"`
	Frame     string `json:"frame"`
	Conflicts bool   `json:"conflicts,omitempty"`
	// Undecided are conflicted files git left no markers in: one that stays as Commit holds it was
	// not decided by anyone, so it must not land.
	Undecided []string `json:"undecided,omitempty"`
	// Before are the undecided files with the commit they were given in, from before this repair.
	// Undecided take their place once a result builds on Commit: the checkout may never get it.
	Before *undecidedFiles `json:"before,omitempty"`
	// Report and Added are the job's from before the repair.
	Report string `json:"report,omitempty"`
	Added  string `json:"added,omitempty"`
	// Keep are the undecided files the author said are right as given, read when its turn ended.
	Keep []string `json:"keep,omitempty"`
	// Try counts the repairs the author was resumed for.
	Try int `json:"try,omitempty"`
	// Failed is the conflict or failed check the author was last asked to fix, and Detail what it
	// was told of it.
	Failed string `json:"failed,omitempty"`
	Detail string `json:"detail,omitempty"`
	// Open says no finished repair has been collected, and Done that the author's turn ended well.
	Open bool `json:"open,omitempty"`
	Done bool `json:"done,omitempty"`
	// Based says the job's work builds on a repair's commit.
	Based bool `json:"based,omitempty"`
	// Confirmed says the author kept a file as given on purpose.
	Confirmed bool `json:"confirmed,omitempty"`
}

func (r *repairRecord) triesOf(jobID string) int {
	if r == nil || r.Job != jobID {
		return 0
	}
	return r.Try
}

// setsAside reports a checkout of this job whose HEAD an unfinished repair left, which is not the
// job's result.
func (s *jobSync) setsAside(jobID string) bool {
	r := s.Repair
	return r != nil && r.Open && !r.Done && r.Job == jobID
}

// buildsOn reports whether the collected commit descends from the open repair's, which means the
// checkout was really set to it.
func (r *repairRecord) buildsOn(ctx context.Context, root, commit string) (bool, error) {
	if r == nil || !r.Open || commit == "" {
		return false, nil
	}
	have, err := gitCommit(ctx, root, r.Commit)
	if err != nil || have == "" {
		return false, err
	}
	return isAncestor(ctx, root, r.Commit, commit)
}

// saidOr is report and added, with what the job had before the repair where nothing was said since.
func (r *repairRecord) saidOr(report, added string) (string, string) {
	return cmp.Or(report, r.Report), cmp.Or(added, r.Added)
}

// keptAsGiven are the files the repair asked about that said decides to leave as they are.
func (r *repairRecord) keptAsGiven(said string) []string {
	var kept []string
	for _, line := range strings.Split(said, "\n") {
		path, ok := strings.CutPrefix(strings.TrimSpace(line), keepAsGiven)
		if ok && slices.Contains(r.Undecided, path) {
			kept = append(kept, path)
		}
	}
	return kept
}

// confirm takes the files the author keeps as given off the undecided ones.
func (r *repairRecord) confirm(kept []string) {
	if len(kept) == 0 {
		return
	}
	decided := func(path string) bool { return slices.Contains(kept, path) }
	r.Confirmed = r.Confirmed || slices.ContainsFunc(r.Undecided, decided)
	r.Undecided = slices.DeleteFunc(slices.Clone(r.Undecided), decided)
	if r.Before != nil {
		r.Before = &undecidedFiles{r.Before.Commit, slices.DeleteFunc(slices.Clone(r.Before.Paths), decided)}
	}
}

// closeRepairLocked is the one place a repair stops being open: a turn that ended well was
// collected. built says its work builds on the repair's commit.
func (j *Job) closeRepairLocked(built bool) bool {
	r := j.Sync.Repair
	if r == nil || !r.Open || !r.Done {
		return false
	}
	next := *r
	next.Open = false
	if built {
		next.confirm(next.Keep)
		next.Based = true
		next.Before = &undecidedFiles{next.Commit, next.Undecided}
		j.Sync.FrameBase = next.Frame
	}
	j.Sync.Repair = &next
	return true
}

// pruneUndecided drops the undecided files that result changed, and returns the rest.
func (s *JobStore) pruneUndecided(ctx context.Context, j *Job, root, result string) ([]string, error) {
	j.mu.RLock()
	r := j.Sync.Repair
	j.mu.RUnlock()
	if r == nil {
		return nil, nil
	}
	builtOn := func(commit string) (bool, error) {
		have, err := gitCommit(ctx, root, commit)
		if err != nil || have == "" {
			return false, err
		}
		return isAncestor(ctx, root, commit, result)
	}
	// A result that does not build on the repair's commit says nothing about the files in it.
	built, err := builtOn(r.Commit)
	if err != nil {
		return nil, err
	}
	pair := r.Before
	if built {
		pair = &undecidedFiles{r.Commit, r.Undecided}
	}
	if pair == nil {
		return nil, nil
	}
	left := pair.Paths
	seen, err := builtOn(pair.Commit)
	if err != nil {
		return nil, err
	}
	if seen && len(left) > 0 {
		out, err := gitOutput(ctx, root, nil, "diff-tree", "-r", "-z", "--no-renames", "--name-only", pair.Commit, result)
		if err != nil {
			return nil, err
		}
		changed := map[string]bool{}
		for _, path := range splitNUL(out) {
			changed[path] = true
		}
		left = slices.DeleteFunc(slices.Clone(left), func(path string) bool { return changed[path] })
	}
	next := *r
	next.Before = &undecidedFiles{pair.Commit, left}
	if built {
		next.Undecided = left
	}
	j.mu.Lock()
	j.Sync.Repair = &next
	j.mu.Unlock()
	s.save(j)
	return left, nil
}

// pathsIn returns those of paths that tree holds.
func pathsIn(ctx context.Context, root, tree string, paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	// The names are matched here: as arguments, many of them would pass the command line's limit.
	out, err := gitOutput(ctx, root, nil, "ls-tree", "-r", "-z", "--name-only", "--full-tree", tree)
	if err != nil {
		return nil, err
	}
	held := map[string]bool{}
	for _, path := range splitNUL(out) {
		held[path] = true
	}
	return slices.DeleteFunc(slices.Clone(paths), func(path string) bool { return !held[path] }), nil
}

func repairable(f repairFailure) landOutcome { return landOutcome{repair: &f} }

func conflictFailure(ctx context.Context, root, branch, tip, tree string, conflicts []landConflict, undecided []string) (repairFailure, error) {
	marked, err := markedFiles(ctx, root, tip, tree)
	if err != nil {
		return repairFailure{}, err
	}
	paths := make([]string, len(conflicts))
	markerless := slices.Clone(undecided)
	var detail strings.Builder
	fmt.Fprintf(&detail, "merging it onto %s conflicts in these files, with git's message for each:", branch)
	for i, c := range conflicts {
		paths[i] = c.Path
		if !slices.Contains(marked, c.Path) && !slices.Contains(markerless, c.Path) {
			markerless = append(markerless, c.Path)
		}
		if i < maxNamedWarnings {
			fmt.Fprintf(&detail, "\n- %s: %s", c.Path, firstNonEmpty(c.Message, c.Kind))
		}
	}
	if more := len(conflicts) - maxNamedWarnings; more > 0 {
		fmt.Fprintf(&detail, "\n- and %d more", more)
	}
	// Such as a path both sides renamed: git names it, and no tree has it.
	markerless, err = pathsIn(ctx, root, tree, markerless)
	if err != nil {
		return repairFailure{}, err
	}
	if len(undecided) > 0 {
		fmt.Fprintf(&detail, "\nStill undecided from before: %s", namedPaths(undecided))
	}
	return repairFailure{
		reason: fmt.Sprintf("it has a conflict with %s in %s", branch, namedPaths(paths)),
		detail: detail.String(), tip: tip, tree: tree, conflicts: true, markerless: markerless,
	}, nil
}

func repairPrompt(branch, check string, f *repairFailure, try, of int) string {
	var b strings.Builder
	if f.folder {
		branch = applyFolder
		fmt.Fprintf(&b, "Your work could not be applied to the folder you were started from: %s\n\n", f.detail)
	} else {
		fmt.Fprintf(&b, "Your work could not be landed on %s: %s\n\n", branch, f.detail)
	}
	if !f.conflicts && check != "" {
		fmt.Fprintf(&b, "The check is this command:\n%s\n\n", check)
	}
	has, edits := fmt.Sprintf("the tip of %s, with what was committed there since you started,", branch), "Uncommitted edits the user had when you started are not there"
	if f.folder {
		has, edits = "the files of the folder you were started from as they are now,", "Uncommitted edits there are included"
	}
	fmt.Fprintf(&b, "The files in this checkout have changed. It is now on a commit that has %s merged with your change", has)
	if f.conflicts {
		b.WriteString(", conflicts included")
	}
	fmt.Fprintf(&b, ". Your earlier commits are in its history. %s, and ignored files are as you left them.\n\nFix only your own change, so that it ", edits)
	if f.conflicts {
		b.WriteString("merges with these files. Resolve every conflict marker.")
		if len(f.markerless) > 0 {
			fmt.Fprintf(&b, " Git left no markers in these files, which hold one side only: %s. Write into each what should land, or delete it; one you leave exactly as it is counts as unsolved. If a file is right exactly as it is, say so with one line for it in your final report, in this form and with nothing else on the line: %s<path>", strings.Join(f.markerless, ", "), keepAsGiven)
		}
	} else {
		b.WriteString("passes the check with these files.")
	}
	fmt.Fprintf(&b, " Do not revert or redo what others changed. Your work is landed again when you finish. This is try %d of %d.", try, of)
	return b.String()
}

// startRepair sets the author's checkout to the branch tip merged with its change and resumes its
// session. When it does not, the returned outcome says why the work waits.
func (s *JobStore) startRepair(ctx context.Context, j *Job, f *repairFailure) (bool, landOutcome) {
	j.mu.RLock()
	st := *j.Sync
	tries := st.Repair.triesOf(j.ID)
	session, deadline, machine := j.SessionID, j.Deadline, j.Machine
	passed := j.deadlinePassedLocked(time.Now())
	j.mu.RUnlock()

	// Why there is no repair comes first: the start of a reason survives its limit.
	handed := func(why string, args ...any) (bool, landOutcome) {
		if why != "" {
			why = fmt.Sprintf(why, args...) + ": "
		}
		out := landWait("%s%s", why, f.reason)
		out.handed = true
		return false, out
	}
	canceled := func() (bool, landOutcome) { return false, landWait("%s", landCanceledBy) }
	// The check can take long, and the user may have changed the settings since it started.
	limit := defaultRepairTries
	private, err := enabledEntry(st.CommonDir)
	if err == nil && private.repairTries != nil {
		limit = *private.repairTries
	}
	switch {
	case ctx.Err() != nil:
		return canceled()
	case err != nil:
		return false, landWait("%v: %s", err, f.reason)
	case private.land != nil && *private.land == "branch":
		return false, landWait(`"land" is "branch" in the private entry of the repository, so no repair was tried: %s`, f.reason)
	case limit == 0:
		return handed("")
	case tries >= limit:
		return handed("after %d repair tries", tries)
	case session == "":
		return handed("the job's agent cannot be resumed, as it has no session")
	case passed:
		return handed("no time is left for a repair")
	case st.Checkout == "" || !st.Removed.IsZero() || !st.Removing.IsZero():
		return handed("the job's checkout is gone")
	}

	root := st.Root
	if _, err := os.Stat(root); errors.Is(err, os.ErrNotExist) {
		root = st.CommonDir
	}
	// Nothing moves unless the repository already has what the checkout holds.
	if missing, err := unheldCommit(ctx, root, []string{st.Result}); err != nil || missing != "" {
		return handed("the last result is not safe in the repository")
	}
	// Both parents: the tip the files come from, and the result, so that the job's branch keeps its history.
	commit, err := gitOutput(ctx, root, []string{
		"GIT_AUTHOR_NAME=omp-supervisor", "GIT_AUTHOR_EMAIL=omp-supervisor@localhost",
		"GIT_COMMITTER_NAME=omp-supervisor", "GIT_COMMITTER_EMAIL=omp-supervisor@localhost",
	}, "commit-tree", "--no-gpg-sign", "-m", "omp-supervisor repair of "+j.ID, "-p", f.tip, "-p", st.Result, f.tree)
	if err == nil {
		_, err = gitOutput(ctx, root, nil, "update-ref", syncRefPrefix+repairStem+j.ID+"/base", commit)
	}
	if err != nil {
		return handed("the files for a repair could not be made (%v)", err)
	}
	defer func() {
		if err := dropSnapshot(context.WithoutCancel(ctx), root, repairStem+j.ID); err != nil {
			log.Printf("job %s: the ref of the repair commit could not be removed: %v", j.ID, err)
		}
	}()

	// From here the checkout may hold what is not the job's result, also after a restart or a cancel.
	next := &repairRecord{Job: j.ID, Commit: commit, Frame: f.tip, Conflicts: f.conflicts, Undecided: f.markerless, Try: tries, Open: true}
	next.Failed = cutReason(sanitizeSecretString(firstNonEmpty(f.failed, f.reason)))
	// What the prompt promises is kept whole for a later try: the reason's limit is far below it.
	next.Detail, _ = headCut(sanitizeSecretString(firstNonEmpty(f.failedDetail, f.detail)), maxRepairOutput+maxLandReason)
	j.mu.Lock()
	next.Report, next.Added = j.Report, j.Added
	if r := j.Sync.Repair; r != nil {
		next.Based, next.Before = r.Based, r.Before
	}
	j.Sync.Repair = next
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		return handed("the repair could not be saved (%v)", err)
	}
	sendCtx, sent := context.WithTimeout(ctx, reconnectLimit())
	defer sent()
	if !deadline.IsZero() {
		var stop context.CancelFunc
		sendCtx, stop = context.WithDeadline(sendCtx, deadline)
		defer stop()
	}
	var refused error
	err = retryHost(sendCtx, j.ID, "setting the checkout for a repair", func() error {
		target, err := syncTarget(machine)
		if err != nil {
			return err
		}
		have, err := hostSyncHave(sendCtx, target, st.RepoKey)
		if err != nil {
			return err
		}
		// Not sent, and asking again would find the same.
		if refused = checkSendSafe(sendCtx, root, &st, commit, have); refused != nil {
			return nil
		}
		needed, err := bundleNeeded(sendCtx, root, commit, have)
		if err != nil {
			return err
		}
		var bundle func(io.Writer) error
		if needed {
			bundle = func(w io.Writer) error { return writeBundle(sendCtx, root, repairStem+j.ID, commit, have, w) }
		}
		return hostSyncSet(sendCtx, target, syncSet{RepoKey: st.RepoKey, JobID: st.CheckoutID, Base: st.Base, Commit: commit, Subdir: st.Subdir}, bundle)
	})
	if ctx.Err() != nil && (err != nil || refused != nil) {
		return canceled()
	}
	if err == nil && refused != nil {
		return handed("the files for a repair were not sent to %s (%s)", machine, hostText(refused.Error()))
	}
	if err != nil {
		return handed("the job's checkout on %s could not be prepared for a repair (%s)", machine, hostText(err.Error()))
	}

	j.mu.Lock()
	if j.Status != "running" {
		j.mu.Unlock()
		return canceled()
	}
	cur := j.Sync
	l := cur.Landing
	if ctx.Err() != nil || cur.Pending == nil || cur.Pending.Status != "done" {
		j.mu.Unlock()
		return canceled()
	}
	// The try is counted in the same save that resumes the author, so a restart neither repeats nor
	// skips one.
	handover := *cur.Repair
	handover.Try++
	cur.Repair = &handover
	l.State, l.Reason = landRepairing, hostNote{machine, cutReason(sanitizeSecretString(f.reason))}
	cur.Pending, cur.Unfinished, cur.LaunchID = nil, nil, newLaunchID()
	cur.Unsent = syncPromptPrefix + "\n\n" + repairPrompt(cur.Branch, cur.Check, f, handover.Try, limit)
	cur.Resumes, cur.Attempts, cur.LastError, cur.HostLive = 0, 0, hostNote{}, false
	j.EndTime, j.reportPinned = time.Time{}, false
	// Only what the author says from here on answers this repair; next holds what was said before.
	j.Report, j.Added, j.TurnAdded = "", "", false
	log.Printf("job %s: repair %d of %d on %s: %s", j.ID, handover.Try, limit, machine, l.Reason.Text)
	s.armDeadlineLocked(j)
	s.resumeLocked(j)
	j.mu.Unlock()
	s.save(j)
	return true, landOutcome{}
}

// endRepairLocked settles the landing of a job that ends while its author repairs it. The work was
// finished before the repair, so only a cancel changes how the job ended.
func (j *Job) endRepairLocked() {
	st := j.Sync
	l, r := st.Landing, st.Repair
	if l == nil || l.State != landRepairing || r == nil {
		return
	}
	end := st.Pending
	var why string
	switch {
	case end.Status == "canceled":
		why = "the job was canceled during the repair"
	case r.Done && st.Error.Text != "":
		why, l.Handed = "the repaired work could not be collected", true
	case r.Done:
		why, l.Handed = "the repair left nothing to land", true
	default:
		switch {
		case end.TerminationReason == costCapReason:
			why = "the cost limit was reached during the repair"
		case end.ExitCode == deadlineExpired:
			why = "the deadline passed during the repair"
		default:
			said, _ := headCut(strings.TrimSpace(j.lastSaidLocked()), maxRepairEndedMessage)
			if said == "" {
				said = fmt.Sprintf("exit code %d", end.ExitCode)
			}
			why = "the repair did not finish (" + said + ")"
		}
		l.Handed = true
		*end = syncEnd{Status: "done"}
		j.deadlineMessage = ""
	}
	// A turn that ended well has them back already.
	if !r.Done {
		j.Added = r.Added
		if r.Report != "" {
			j.Report = r.Report
		}
	}
	l.State = landWaiting
	// What the repair was for is cut to what is left, so that its own start and end both stay.
	why = sanitizeSecretString(why + ": ")
	l.Reason = hostNote{j.Machine, why + cutMiddle(l.Reason.Text, maxLandReason-len(why))}
}

// setAside turns the commit of an unfinished repair into an extra one, so that the job's branch keeps
// its last complete result.
func setAside(found hostCollected, result string) (hostCollected, bool) {
	if !found.Changed || result == "" || found.Commit == result {
		return found, false
	}
	found.Extras = append(slices.Clone(found.Extras), found.Commit)
	found.Commit, found.Changed = result, false
	return found, true
}

// tipChecks remembers why the check of a branch tip fails by itself, "" when it passes.
var (
	tipChecks     sync.Map
	tipCheckCount atomic.Int32
)

// keepTipCheck drops what it holds once that is much: an answer costs one more run of the check.
func keepTipCheck(key, why string) {
	if tipCheckCount.Add(1) > maxTipChecks {
		tipChecks.Clear()
		tipCheckCount.Store(1)
	}
	tipChecks.Store(key, why)
}
