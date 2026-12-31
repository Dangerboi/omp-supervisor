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

// An applied job's change reaches the folder as uncommitted edits: nothing is committed, so no check or hook runs,
// and git writes through an index of its own, so the folder's index stays as it is. The folder's index.lock is
// held for the check and the write, so that no git command of the user's runs in between.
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

// A hub that has just restarted has not seen the session yet, so this waits for its next look.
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

// A restart knows this path.
func applyDir(jobID string) string { return filepath.Join(syncDataDir(), "apply", jobID) }

func applyIndex(jobID string) string { return filepath.Join(applyDir(jobID), "index") }

func indexEnv(index string) []string { return []string{"GIT_INDEX_FILE=" + index} }

// onStartBranch says whether the folder still is where the job started: on its branch, or on none as then.
func onStartBranch(ctx context.Context, st *jobSync) (bool, error) {
	if st.gitRoot() != st.Root {
		return false, nil
	}
	head, err := headRef(ctx, st.Root)
	if st.Branch == "" {
		return head == "", err
	}
	return head == "refs/heads/"+st.Branch, err
}

// The folder's own index is not touched; env names the one that holds the commit.
func folderNow(ctx context.Context, root, jobID string) (commit, head string, env []string, err error) {
	if err := refuseUnfinished(ctx, root); err != nil {
		return "", "", nil, err
	}
	dir := applyDir(jobID)
	if err := os.RemoveAll(dir); err != nil {
		return "", "", nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", "", nil, err
	}
	env = indexEnv(applyIndex(jobID))
	err = copyIndex(ctx, root, applyIndex(jobID))
	if err == nil {
		head, err = gitCommit(ctx, root, "HEAD")
	}
	if err == nil {
		commit, err = commitWorktree(ctx, root, applyStem+jobID, head, env)
	}
	if err == nil {
		_, err = gitOutput(ctx, root, nil, "update-ref", jobRef(applyStem+jobID, "base"), commit)
	}
	return commit, head, env, err
}

func applyLockText(jobID string) []byte { return []byte("omp-supervisor apply " + jobID + "\n") }

func dropOwnLock(lock, jobID string) {
	if held, err := os.ReadFile(lock); err == nil && bytes.Equal(held, applyLockText(jobID)) {
		_ = os.Remove(lock)
	}
}

// The lock file says whose it is, so that a restart knows its own.
func holdIndex(ctx context.Context, root, jobID string) (release func(), err error) {
	lock, err := indexLock(ctx, root)
	if err != nil {
		return nil, err
	}
	mine := applyLockText(jobID)
	release = func() { dropOwnLock(lock, jobID) }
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

// Written to draft and linked into place, so that the lock is never there half written. Fails with fs.ErrExist
// while it is taken.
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

func (j *Job) noSession() string {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.Sync.Unread {
		return "no session has read this job"
	}
	return landSessionEnded
}

func (j *Job) landingOverLocked(ctx context.Context) bool {
	st := j.Sync
	return ctx.Err() != nil || st.Landing.cancelAsked || j.Status != "running" || st.Pending == nil || st.Pending.Status != "done"
}

// Asked right before the write.
func (j *Job) applyStop(ctx context.Context) string {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.applyStopLocked(ctx)
}

func (j *Job) applyStopLocked(ctx context.Context) string {
	st := j.Sync
	switch {
	case j.landingOverLocked(ctx):
		return landCanceledBy
	case st.Attached && st.gone:
		return landSessionEnded
	}
	return ""
}

// again means that nothing was written because the folder changed: merge anew.
func (s *JobStore) applyToFolder(ctx context.Context, j *Job, st *jobSync, tip string, env []string, tree string) (outcome landOutcome, again bool) {
	root := st.Root
	changed, err := landChangedPaths(ctx, root, tip, tree)
	if err != nil {
		return landWait("%v", err), false
	}
	after, err := hubCommit(ctx, root, jobRef(applyStem+j.ID, "merged"), "omp-supervisor apply of "+j.ID, tree, nil, tip)
	if err != nil {
		return landWait("the combined files could not be kept: %v", err), false
	}

	syncStep("merged")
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
	syncStep("saved")
	release, err := holdIndex(writeCtx, root, j.ID)
	if err != nil {
		unmoved()
		return landWait("%s cannot take the change: %v", root, err), false
	}
	defer release()
	syncStep("apply")
	// A switch to other files waits for the lock from here on.
	on, err := onStartBranch(writeCtx, st)
	if err != nil {
		unmoved()
		return landWait("the branch of %s could not be read: %v", root, err), false
	}
	if !on {
		unmoved()
		return landWait("%s kept being switched between branches", root), true
	}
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
	j.mu.Lock()
	writing := *l.Move
	writing.Writing = true
	l.Move = &writing
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		unmoved()
		return landWait("the apply could not be saved: %v", err), false
	}
	syncStep("write")
	if err := readTree(writeCtx, root, env, tip, after); err != nil {
		written, partial, cause := failedWrite(writeCtx, root, tip, after, changed, err)
		if !partial {
			unmoved()
			return landWait("%s cannot take the change: %v", root, err), true
		}
		return partialApply(writeCtx, root, tip, after, written, cause), false
	}
	syncStep("applied")
	return appliedOutcome(writeCtx, root, env, tip, after), false
}

// What git only noted in the index, as outside a sparse checkout or for a submodule, is not in the folder: then
// all of it is taken back.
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

// nil means that it wrote nothing.
func takeUpApply(ctx context.Context, jobID string, st *jobSync, move landMove) *landOutcome {
	root := move.Worktree
	if !move.Writing {
		// The hub may have died with the folder locked.
		if lock, err := indexLock(ctx, root); err == nil {
			dropOwnLock(lock, jobID)
		}
		return nil
	}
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
	// Files of another branch say nothing about the write.
	if on, err := onStartBranch(ctx, st); err != nil {
		return unread(err)
	} else if !on {
		return unread(errors.New("it is on another branch now"))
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

// It counts its own looks, so that time the machine slept, when no session could read, does not count.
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
