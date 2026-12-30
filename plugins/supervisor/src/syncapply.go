package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// A job that applies puts its change into the folder it was started from, as uncommitted edits: the
// merge is that of a landing, onto a new snapshot of the folder, and git writes it through an index
// of its own, so the folder's index stays as it is. Nothing is committed, so no check or hook runs.
// The folder's index.lock is held for the check and the write, so that no git command of the user's
// runs in between.
const (
	applyStem   = "apply-"
	applyFolder = "your folder"

	landSessionEnded = "the session that started the job ended before its result"
)

var (
	// An attached job is applied only while its session still looks at it.
	applyWatchFresh = 15 * time.Second
	applyWatchWait  = 30 * time.Second
)

// watched notes that the session that started the job read its events, or says that it is ending.
// A job its session reads is attached to it from then on, and from a continuation's first read the
// limit on an unread job runs.
func (s *JobStore) watched(j *Job, session string, gone bool) {
	j.mu.Lock()
	if j.Sync == nil || session == "" || session != j.RootSessionID {
		j.mu.Unlock()
		return
	}
	attach := (!j.Sync.Attached || j.Sync.Unread) && j.Sync.Land == landApply && j.Status == "running"
	if attach {
		j.Sync.Attached, j.Sync.Unread = true, false
	}
	j.Sync.seen, j.Sync.gone = time.Now(), gone
	j.mu.Unlock()
	if attach {
		s.save(j)
		s.endUnread(j)
	}
}

// sessionThere waits for a look of the session that started an attached job, which a hub that has
// just restarted has not seen yet.
func sessionThere(ctx context.Context, j *Job) bool {
	for deadline := time.Now().Add(applyWatchWait); ; {
		j.mu.RLock()
		seen, gone := j.Sync.seen, j.Sync.gone
		j.mu.RUnlock()
		switch {
		case gone:
			return false
		case !seen.IsZero() && time.Since(seen) < applyWatchFresh:
			return true
		case time.Now().After(deadline):
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// applyDir holds the index of a job's apply, at a path a restart knows.
func applyDir(jobID string) string { return filepath.Join(syncDataDir(), "apply", jobID) }

func applyIndex(jobID string) string { return filepath.Join(applyDir(jobID), "index") }

func indexEnv(index string) []string { return []string{"GIT_INDEX_FILE=" + index} }

// folderNow commits the folder's files, ignored ones left out, without touching its index. The
// returned index, which env names, holds that commit with the files' stat data.
func folderNow(ctx context.Context, root, jobID string) (commit string, env []string, err error) {
	if err := refuseUnfinished(ctx, root); err != nil {
		return "", nil, err
	}
	dir := applyDir(jobID)
	if err := os.RemoveAll(dir); err != nil {
		return "", nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", nil, err
	}
	env = indexEnv(applyIndex(jobID))
	err = copyIndex(ctx, root, applyIndex(jobID))
	var head string
	if err == nil {
		head, err = gitCommit(ctx, root, "HEAD")
	}
	if err == nil {
		commit, err = commitWorktree(ctx, root, applyStem+jobID, head, env)
	}
	if err == nil {
		_, err = gitOutput(ctx, root, nil, "update-ref", jobRef(applyStem+jobID, "base"), commit)
	}
	return commit, env, err
}

// holdIndex takes the folder's index.lock as git does, and waits for one that a git command holds
// for a moment. The file says whose it is, so that a restart knows its own.
func holdIndex(ctx context.Context, root, jobID string) (release func(), err error) {
	lock, err := indexLock(ctx, root)
	if err != nil {
		return nil, err
	}
	mine := []byte("omp-supervisor apply " + jobID + "\n")
	release = func() {
		if held, err := os.ReadFile(lock); err == nil && bytes.Equal(held, mine) {
			_ = os.Remove(lock)
		}
	}
	err = retryMove(ctx, func() (bool, error) {
		err := placeLock(lock, lock+".omp-"+jobID, mine)
		if !errors.Is(err, fs.ErrExist) {
			return false, err
		}
		if held, readErr := os.ReadFile(lock); readErr == nil && bytes.Equal(held, mine) {
			return false, nil
		}
		return true, fmt.Errorf("%s exists: a git command runs there, or one was interrupted and left it", lock)
	})
	if err != nil {
		return nil, err
	}
	return release, nil
}

// placeLock makes lock holding mine: written to draft and linked into place, so that it is never
// there half written. It fails with fs.ErrExist while the lock is taken.
func placeLock(lock, draft string, mine []byte) error {
	defer os.Remove(draft)
	// A draft a killed hub left may still be the lock under its other name: writing into it would
	// write into the lock.
	_ = os.Remove(draft)
	if err := os.WriteFile(draft, mine, 0o644); err != nil {
		return err
	}
	err := os.Link(draft, lock)
	if err == nil || errors.Is(err, fs.ErrExist) {
		return err
	}
	// Not every file system has hard links.
	file, err := os.OpenFile(lock, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = file.Write(mine)
	if err = errors.Join(err, file.Close()); err != nil {
		_ = os.Remove(lock)
	}
	return err
}

// noSession says why no session is there to take an attached job's work.
func (j *Job) noSession() string {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.Sync.Unread {
		return "no session has read this job"
	}
	return landSessionEnded
}

// landingOverLocked reports a landing that was canceled, or whose job has nothing to land any more.
func (j *Job) landingOverLocked(ctx context.Context) bool {
	st := j.Sync
	return ctx.Err() != nil || st.Landing.cancelAsked || j.Status != "running" || st.Pending == nil || st.Pending.Status != "done"
}

// applyStop says why nothing may be written any more, "" when it may. It is asked right before the
// write.
func (j *Job) applyStop(ctx context.Context) string {
	j.mu.RLock()
	defer j.mu.RUnlock()
	st := j.Sync
	switch {
	case j.landingOverLocked(ctx):
		return landCanceledBy
	case st.Attached && st.gone:
		return landSessionEnded
	}
	return ""
}

// applyToFolder writes what tree changes against the folder's snapshot tip into the folder. again
// says that nothing was written because the folder changed, so it has to be merged anew; the outcome
// then says why, should that go on.
func (s *JobStore) applyToFolder(ctx context.Context, j *Job, root, tip string, env []string, tree string) (outcome landOutcome, again bool) {
	changed, err := landChangedPaths(ctx, root, tip, tree)
	if err != nil {
		return landWait("%v", err), false
	}
	after, err := hubCommit(ctx, root, jobRef(applyStem+j.ID, "merged"), "omp-supervisor apply of "+j.ID, tree, nil, tip)
	if err != nil {
		return landWait("the combined files could not be kept: %v", err), false
	}

	landStep("merged")
	// A session that has not looked for a while gets the time to, before a cancel is too late and
	// before the folder is locked.
	j.mu.RLock()
	attached := j.Sync.Attached
	j.mu.RUnlock()
	there := !attached || sessionThere(ctx, j)
	if why := j.applyStop(ctx); why != "" {
		return landWait("%s, so nothing was changed in %s", why, root), false
	}
	if !there {
		return landWait("%s, so nothing was changed in %s", j.noSession(), root), false
	}
	j.mu.Lock()
	l := j.Sync.Landing
	l.Move = &landMove{Before: tip, Commit: after, Worktree: root}
	j.mu.Unlock()
	// A restart compares the folder with these two commits, so they are saved before a file is written.
	if err := s.save(j); err != nil {
		return landWait("the apply could not be saved: %v", err), false
	}
	unmoved := func() {
		j.mu.Lock()
		l.Move = nil
		j.mu.Unlock()
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), landMoveLimit)
	defer cancel()
	landStep("saved")
	release, err := holdIndex(writeCtx, root, j.ID)
	if err != nil {
		unmoved()
		return landWait("%s cannot take the change: %v", root, err), false
	}
	defer release()
	landStep("apply")
	edited, err := editedSince(writeCtx, root, env, changed)
	if err != nil {
		unmoved()
		return landWait("%s could not be read: %v", root, err), false
	}
	if edited {
		unmoved()
		return landWait("%s kept changing while the change was being applied", root), true
	}
	// git would write over an ignored file, which no snapshot holds.
	blocked, err := ignoredInTheWay(writeCtx, root, env, changed)
	if err == nil && len(blocked) > 0 {
		err = fmt.Errorf("ignored files are in the way: %s", namedPaths(blocked))
	}
	if err != nil {
		unmoved()
		return landWait("%s cannot take the change: %v", root, err), false
	}
	if why := j.applyStop(ctx); why != "" {
		unmoved()
		return landWait("%s, so nothing was changed in %s", why, root), false
	}
	landStep("write")
	if err := readTree(writeCtx, root, env, tip, after); err != nil {
		written, partial, cause := failedWrite(writeCtx, root, tip, after, changed, err)
		if !partial {
			unmoved()
			return landWait("%s cannot take the change: %v", root, err), true
		}
		return partialApply(writeCtx, root, tip, after, written, cause), false
	}
	landStep("applied")
	return appliedOutcome(writeCtx, root, env, tip, after), false
}

// appliedOutcome looks for what was written. What git only noted in the index, as it does outside a
// sparse checkout or for a submodule, is not in the folder: then all of it is taken back.
func appliedOutcome(ctx context.Context, root string, env []string, before, after string) landOutcome {
	kept, err := indexOnly(ctx, root, env, before, after)
	if err == nil && len(kept) == 0 {
		return landOutcome{landed: true}
	}
	if back := readTree(ctx, root, env, after, before); back != nil {
		return partialApply(ctx, root, before, after, kept, errors.Join(err, back))
	}
	if err != nil {
		return landWait("%s could not be read after the write, which was taken back: %v", root, err)
	}
	return landWait("git cannot write %s in %s, where it is marked skip-worktree, outside the sparse checkout or a submodule", namedPaths(kept), root)
}

// indexOnly returns those of paths that the index env names holds as after does and the folder does
// not.
func indexOnly(ctx context.Context, root string, env []string, before, after string) ([]string, error) {
	flags, err := gitOutput(ctx, root, env, "ls-files", "-v", "-z")
	if err != nil {
		return nil, err
	}
	skipped := map[string]bool{}
	for _, entry := range splitNUL(flags) {
		if len(entry) > 2 && (entry[0] == 'S' || entry[0] == 's') {
			skipped[entry[2:]] = true
		}
	}
	raw, err := gitOutput(ctx, root, nil, "diff-tree", "-r", "-z", "--no-renames", "--no-abbrev", before, after)
	if err != nil {
		return nil, err
	}
	var kept []string
	fields := splitNUL(raw)
	for i := 0; i+1 < len(fields); i += 2 {
		meta, path := strings.Fields(strings.TrimPrefix(fields[i], ":")), fields[i+1]
		if len(meta) < 4 {
			return nil, fmt.Errorf("cannot read git diff-tree's line %q", clipText(fields[i], 80))
		}
		full := filepath.Join(root, filepath.FromSlash(path))
		switch {
		case meta[1] == "160000":
			// git leaves a submodule's folder as it is.
			head, err := gitOutput(ctx, full, nil, "rev-parse", "--show-toplevel", "HEAD")
			if top, id, _ := strings.Cut(head, "\n"); err != nil || id != meta[3] || !sameFile(top, full) {
				kept = append(kept, path)
			}
		case meta[0] == "160000" && meta[1] == "000000":
			if _, err := os.Lstat(full); err == nil {
				kept = append(kept, path)
			}
		case skipped[path]:
			kept = append(kept, path)
		}
	}
	return kept, nil
}

// editedSince reports whether one of paths changed, or appeared, since the index that env names was
// written.
func editedSince(ctx context.Context, root string, env, paths []string) (bool, error) {
	dirty, err := gitOutput(ctx, root, env, "diff-files", "-z", "--name-only", "--no-renames")
	if err != nil {
		return false, err
	}
	added, err := gitOutput(ctx, root, env, "ls-files", "-z", "--others", "--exclude-standard")
	if err != nil {
		return false, err
	}
	found := map[string]bool{}
	for _, path := range slices.Concat(splitNUL(dirty), splitNUL(added)) {
		found[path] = true
	}
	return slices.ContainsFunc(paths, func(path string) bool { return found[path] }), nil
}

// partialApply says what is left of a write that stopped halfway, and how to finish or undo it.
func partialApply(ctx context.Context, root, before, after string, paths []string, cause error) landOutcome {
	gitDir, err := gitOutput(ctx, root, nil, "rev-parse", "--absolute-git-dir")
	if err != nil {
		gitDir = filepath.Join(root, ".git")
	}
	index := shellQuote(filepath.ToSlash(gitDir) + "/omp-apply-index")
	// A git alias that starts with ! runs in git's own shell, also where the user's is not sh.
	command := func(from, to string) string {
		script := fmt.Sprintf("!export GIT_INDEX_FILE=%[1]s && git read-tree %[2]s && git read-tree --reset -u %[2]s %[3]s && rm -f %[1]s", index, from, to)
		return fmt.Sprintf("git -C %s -c %s omp-apply", quoteShell(root), quoteShell("alias.omp-apply="+script))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s holds part of the change", root)
	if cause != nil {
		fmt.Fprintf(&b, " (%v)", cause)
	}
	if len(paths) > 0 {
		fmt.Fprintf(&b, "; these files there are not as before the apply: %s", namedPaths(paths))
	}
	fmt.Fprintf(&b, ". The commands work until the job's checkout is removed, about %d days after it ends", int(checkoutKeep().Hours())/24)
	fmt.Fprintf(&b, ". Your index is as it was. Save your own edits and files at the paths of the change first. To finish, run `%s`. To undo, run `%s`.", command(before, after), command(after, before))
	out := landWait("%s holds part of the change", root)
	out.partial = b.String()
	return out
}

// takeUpApply looks at the write into the folder that a restart cut off. nil says that it wrote
// nothing.
func takeUpApply(ctx context.Context, jobID string, move landMove) *landOutcome {
	root := move.Worktree
	unread := func(err error) *landOutcome {
		out := landWait("the Supervisor restarted while it wrote into %s, and the folder could not be read: %v", root, err)
		// Its commands may still be needed.
		out.unknown = true
		return &out
	}
	index := applyIndex(jobID)
	running := awaitGit(index + ".lock")
	release, err := holdIndex(ctx, root, jobID)
	if err != nil {
		return unread(err)
	}
	defer release()
	changed, err := landChangedPaths(ctx, root, move.Before, move.Commit)
	if err != nil {
		return unread(err)
	}
	// git writes its index after the last file: one that holds the change says the write was done,
	// whatever the user edited since.
	env := indexEnv(index)
	done := false
	if _, err := os.Stat(index); err == nil && !running() {
		if done, err = indexHolds(ctx, root, env, move.Commit, changed); err != nil {
			return unread(err)
		}
	}
	if done {
		out := appliedOutcome(ctx, root, env, move.Before, move.Commit)
		return &out
	}
	written, behind, err := sortWritten(ctx, root, move.Before, move.Commit, changed, running())
	switch {
	case err != nil:
		return unread(err)
	case len(behind) == 0:
		return &landOutcome{landed: true}
	case len(written) == 0:
		return nil
	}
	out := partialApply(ctx, root, move.Before, move.Commit, written, nil)
	out.reason = "the Supervisor restarted while it wrote into the folder: " + out.reason
	return &out
}

func dropApplyRefs(j *Job) {
	j.mu.RLock()
	id, root := j.ID, j.Sync.CommonDir
	j.mu.RUnlock()
	if err := dropSnapshot(context.Background(), root, applyStem+id); err != nil {
		log.Printf("job %s: the refs of the apply could not be removed: %v", id, err)
	}
}

var (
	// A job whose work only its session takes is ended once no session has read it for this long.
	attachedUnread = 5 * time.Minute
	attachedLook   = time.Second
)

// endUnread cancels an attached job that no session has read for attachedUnread while its agent is
// still to finish: nothing would take its work. It counts its own looks, so that the time a
// machine slept, when no session could read, is not counted.
func (s *JobStore) endUnread(j *Job) {
	goSync(func() {
		var quiet time.Duration
		var last time.Time
		tick := time.NewTicker(attachedLook)
		defer tick.Stop()
		for range tick.C {
			j.mu.RLock()
			over, finished, seen := j.Status != "running", j.Sync.Pending != nil, j.Sync.seen
			j.mu.RUnlock()
			switch {
			case over:
				return
			case finished || !seen.Equal(last):
				quiet, last = 0, seen
				continue
			}
			if quiet += attachedLook; quiet < attachedUnread {
				continue
			}
			s.addWarning(j, fmt.Sprintf("No session read this job for %s, so it was ended.", attachedUnread))
			s.cancelSyncJob(j)
			return
		}
	})
}
