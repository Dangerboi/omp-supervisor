package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"strings"
	"time"
)

const (
	landRepairing         = "repairing"
	defaultRepairTries    = 2
	maxRepairTries        = 10
	repairStem            = "repair-"
	maxRepairOutput       = 8000
	maxRepairEndedMessage = 300
	// keepAsGiven starts a line of the author's final report that decides a file it left unchanged.
	keepAsGiven = "KEEP AS GIVEN: "
)

type repairFailure struct {
	// reason is for the result, detail for the author. failed and failedDetail are those of the
	// conflict or check that a later failure of the repair itself goes back to; empty means these.
	reason, detail, failed, failedDetail string
	// tip and tree are the branch tip and the merged tree the author gets.
	tip, tree string
	// head is the commit the folder is on, where tip is a snapshot of the folder.
	head      string
	conflicts bool
	// task gives the author the command that failed; empty for a conflict.
	task string
	// markerless are conflicted files that hold one side and no markers.
	markerless []string
}

// undecidedFiles is replaced, never changed, as the record that holds it is.
type undecidedFiles struct {
	Commit string   `json:"commit"`
	Paths  []string `json:"paths"`
}

// repairRecord is all a job keeps of its last repair. A record is replaced, never changed, and only this file reads
// or makes one. The rest of the hub says what happened:
//
//	begun                  before the checkout is touched, and saved
//	handedOver             the author is resumed
//	repairTurnEndedLocked  the first end of any turn of the job, a follow-up's too
//	closeRepairLocked      the work of that turn was collected, also after the job's end
//	pruneUndecided         a result is about to land
//	endRepairLocked        the job ends while its author repairs
//	continued              a follow-up job takes the checkout over
type repairRecord struct {
	// Job is whose repair it is: a continuation keeps the record, and its own tries.
	Job string `json:"job"`
	// Commit is what the checkout was set to, and Frame the branch tip in it.
	Commit    string `json:"commit"`
	Frame     string `json:"frame"`
	FrameHead string `json:"frame_head,omitempty"`
	Conflicts bool   `json:"conflicts,omitempty"`
	// Undecided are conflicted files git left no markers in: one that stays as Commit holds it was
	// not decided by anyone, so it must not land.
	Undecided []string `json:"undecided,omitempty"`
	// Before are the undecided files with the commit they were given in, from before this repair.
	// Undecided take their place once a result builds on Commit: the checkout may never get it.
	Before *undecidedFiles `json:"before,omitempty"`
	// Said is what the job had said before the repair.
	Said said `json:"said"`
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

// begun keeps from an earlier repair what holds until a result builds on this one.
func (r *repairRecord) begun(jobID, commit string, f *repairFailure, before said) *repairRecord {
	next := &repairRecord{
		Job: jobID, Commit: commit, Frame: f.tip, FrameHead: f.head, Conflicts: f.conflicts, Undecided: f.markerless,
		Said: before, Try: r.triesOf(jobID), Open: true,
		Failed: cutReason(sanitizeSecretString(firstNonEmpty(f.failed, f.reason))),
	}
	// What the prompt promises is kept whole for a later try: the reason's limit is far below it.
	next.Detail, _ = headCut(sanitizeSecretString(firstNonEmpty(f.failedDetail, f.detail)), maxRepairOutput+maxLandReason)
	if r != nil {
		next.Based, next.Before = r.Based, r.Before
	}
	return next
}

func (r *repairRecord) handedOver() *repairRecord {
	next := *r
	next.Try++
	return &next
}

// held says the caller's branch or folder has the work already, so nothing of it is left to decide.
func (r *repairRecord) continued(held bool) *repairRecord {
	if r == nil {
		return nil
	}
	next := *r
	next.Done, next.Confirmed = false, false
	if held {
		next.Undecided = nil
	}
	return &next
}

// What a turn that ended well said answers the repair and is read now, once: also for a follow-up, and when the
// repair was collected before or never reached the checkout.
func (j *Job) repairTurnEndedLocked(good bool) {
	if j.Sync.Repair == nil {
		return
	}
	next := *j.Sync.Repair
	if good {
		next.confirm(next.keptAsGiven(j.saidLocked().shown()))
	}
	if next.Open {
		next.Done = good
		if good && next.Job == j.ID {
			j.setSaidLocked(j.saidLocked().or(next.Said))
		}
	}
	j.Sync.Repair = &next
}

// based says the job's work builds on a repair's commit.
func (r *repairRecord) based() bool { return r != nil && r.Based }

// unsolved is why a result that merges must not land after a repair, or nil. marked are its files with conflict
// markers, open those pruneUndecided left that the merge has.
func (r *repairRecord) unsolved(jobID, result string, marked, open []string) *repairFailure {
	repaired := r.triesOf(jobID) > 0
	var what string
	switch {
	case repaired && r.Conflicts && !r.Confirmed && result == r.Commit:
		what = "the repair changed nothing"
	case repaired && len(marked) > 0:
		what = "the result still holds conflict markers in " + namedPaths(marked)
	case r != nil && len(open) > 0:
		what = "a conflict git left no markers for is unsolved: " + namedPaths(open) + " is as the repair was given it"
	default:
		return nil
	}
	return &repairFailure{
		reason: what + ", after this: " + r.Failed, detail: what + ". Before it, " + r.Detail,
		failed: r.Failed, failedDetail: r.Detail, conflicts: true, markerless: open,
	}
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

// Only a commit that descends from the repair's shows that the checkout was really set to it.
func (r *repairRecord) buildsOn(ctx context.Context, root, commit string) (bool, error) {
	if r == nil || !r.Open || commit == "" {
		return false, nil
	}
	return hasAncestor(ctx, root, r.Commit, commit)
}

func (r *repairRecord) keptAsGiven(text string) []string {
	var kept []string
	for _, line := range strings.Split(text, "\n") {
		path, ok := strings.CutPrefix(strings.TrimSpace(line), keepAsGiven)
		if ok && slices.Contains(r.Undecided, path) {
			kept = append(kept, path)
		}
	}
	return kept
}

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

// built says its work builds on the repair's commit.
func (j *Job) closeRepairLocked(built bool) bool {
	r := j.Sync.Repair
	if r == nil || !r.Open || !r.Done {
		return false
	}
	next := *r
	next.Open = false
	if built {
		next.Based = true
		next.Before = &undecidedFiles{next.Commit, next.Undecided}
		j.Sync.FrameBase, j.Sync.FrameHead = next.Frame, next.FrameHead
		if next.FrameHead == "" {
			// It was made for the branch, from all the job has done.
			j.Sync.Unlanded = nil
		}
	}
	j.Sync.Repair = &next
	return true
}

func (s *JobStore) pruneUndecided(ctx context.Context, j *Job, root, result string) ([]string, error) {
	j.mu.RLock()
	r := j.Sync.Repair
	j.mu.RUnlock()
	if r == nil {
		return nil, nil
	}
	// A result that does not build on the repair's commit says nothing about the files in it.
	built, err := hasAncestor(ctx, root, r.Commit, result)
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
	seen, err := hasAncestor(ctx, root, pair.Commit, result)
	if err != nil {
		return nil, err
	}
	if seen && len(left) > 0 {
		paths, err := landChangedPaths(ctx, root, pair.Commit, result)
		if err != nil {
			return nil, err
		}
		changed := map[string]bool{}
		for _, path := range paths {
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

// apply means that the job writes into the caller's folder, so that f.tip is a snapshot of it.
func repairPrompt(branch string, apply bool, f *repairFailure, try, of int) string {
	var b strings.Builder
	if apply {
		branch = applyFolder
		fmt.Fprintf(&b, "Your work could not be applied to the folder you were started from: %s\n\n", f.detail)
	} else {
		fmt.Fprintf(&b, "Your work could not be landed on %s: %s\n\n", branch, f.detail)
	}
	b.WriteString(f.task)
	has, edits := fmt.Sprintf("the tip of %s, with what was committed there since you started,", branch), "Uncommitted edits the user had when you started are not there"
	if apply {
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
	case private.keepsFromLanding():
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

	root := st.gitRoot()
	// Nothing moves unless the repository already has what the checkout holds.
	if missing, err := unheldCommit(ctx, root, []string{st.Result}); err != nil || missing != "" {
		return handed("the last result is not safe in the repository")
	}
	// Both parents: the tip the files come from, and the result, so that the job's branch keeps its history.
	commit, err := hubCommit(ctx, root, jobRef(repairStem+j.ID, "base"), "omp-supervisor repair of "+j.ID, f.tree, nil, f.tip, st.Result)
	if err != nil {
		return handed("the files for a repair could not be made (%v)", err)
	}
	defer func() {
		if err := dropSnapshot(context.WithoutCancel(ctx), root, repairStem+j.ID); err != nil {
			log.Printf("job %s: the ref of the repair commit could not be removed: %v", j.ID, err)
		}
	}()

	// From here the checkout may hold what is not the job's result, also after a restart or a cancel.
	j.mu.Lock()
	j.Sync.Repair = j.Sync.Repair.begun(j.ID, commit, f, j.saidLocked())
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
	err = retryHost(sendCtx, j.ID, "setting the checkout for a repair", func() error {
		target, err := syncTarget(machine)
		if err != nil {
			return err
		}
		return sendCommit(sendCtx, target, root, st.RepoKey, repairStem+j.ID, commit,
			func(have []string) error { return checkSendSafe(sendCtx, root, &st, commit, have) },
			func(bundle func(io.Writer) error) error {
				return hostSyncSet(sendCtx, target, syncSet{RepoKey: st.RepoKey, JobID: st.CheckoutID, Base: st.Base, Commit: commit, Subdir: st.Subdir}, bundle)
			})
	})
	if ctx.Err() != nil && err != nil {
		return canceled()
	}
	var refused sendRefused
	if errors.As(err, &refused) {
		return handed("the files for a repair were not sent to %s (%s)", machine, hostText(refused.Error()))
	}
	if err != nil {
		return handed("the job's checkout on %s could not be prepared for a repair (%s)", machine, hostText(err.Error()))
	}

	j.mu.Lock()
	if j.landingOverLocked(ctx) {
		j.mu.Unlock()
		return canceled()
	}
	cur := j.Sync
	l := cur.Landing
	// The try is counted in the same save that resumes the author, so a restart neither repeats nor
	// skips one.
	cur.Repair = cur.Repair.handedOver()
	l.State, l.Reason = landRepairing, hostNote{machine, cutReason(sanitizeSecretString(f.reason))}
	cur.Pending, cur.Unfinished, cur.Resumes, cur.syncLink = nil, nil, 0, syncLink{}
	j.beginTurnLocked(newLaunchID(), repairPrompt(cur.Branch, cur.applies(), f, cur.Repair.Try, limit), true)
	j.EndTime, j.reportPinned = time.Time{}, false
	// Only what the author says from here on answers this repair; the record holds what was said before.
	j.setSaidLocked(said{})
	log.Printf("job %s: repair %d of %d on %s: %s", j.ID, cur.Repair.Try, limit, machine, l.Reason.Text)
	s.armDeadlineLocked(j)
	s.resumeLocked(j)
	j.mu.Unlock()
	s.save(j)
	return true, landOutcome{}
}

func (s *jobSync) underRepair() bool {
	return s.Landing != nil && s.Landing.State == landRepairing
}

// shownSaidLocked is what the job has said. A repair under way has not replaced what was said before
// it until it says something.
func (j *Job) shownSaidLocked() said {
	spoken := j.saidLocked()
	if st := j.Sync; st != nil && st.Repair != nil && st.underRepair() {
		spoken = spoken.or(st.Repair.Said)
	}
	return spoken
}

// endRepairLocked settles the landing of a job that ends while its author repairs it. The work was
// finished before the repair, so only a cancel changes how the job ended.
func (j *Job) endRepairLocked() {
	st := j.Sync
	l, r := st.Landing, st.Repair
	if !st.underRepair() || r == nil {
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
			last, _ := headCut(strings.TrimSpace(j.lastSaidLocked()), maxRepairEndedMessage)
			if last == "" {
				last = fmt.Sprintf("exit code %d", end.ExitCode)
			}
			why = "the repair did not finish (" + last + ")"
		}
		l.Handed = true
		*end = syncEnd{Status: "done"}
		j.deadlineMessage = ""
	}
	// A turn that ended well has them back already.
	if !r.Done {
		j.setSaidLocked(r.Said.insteadOf(j.saidLocked()))
	}
	l.State = landWaiting
	// What the repair was for is cut to what is left, so that its own start and end both stay.
	why = sanitizeSecretString(why + ": ")
	l.Reason = hostNote{j.Machine, why + cutMiddle(l.Reason.Text, maxLandReason-len(why))}
}

// The job's branch keeps its last complete result.
func setAside(found hostCollected, result string) (hostCollected, bool) {
	if !found.Changed || result == "" || found.Commit == result {
		return found, false
	}
	found.Extras = append(slices.Clone(found.Extras), found.Commit)
	found.Commit, found.Changed = result, false
	return found, true
}
