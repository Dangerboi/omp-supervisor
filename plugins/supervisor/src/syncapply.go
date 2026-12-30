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

// A job that applies puts its change into the folder it was started from, as uncommitted edits: the
// merge is that of a landing, onto a new snapshot of the folder, and git writes it through an index
// of its own, so the folder's index stays as it is. Nothing is committed, so no check or hook runs.
const (
	landApply   = "apply"
	applyStem   = "apply-"
	applyFolder = "your folder"
)

var (
	// An attached job is applied only while its session still looks at it.
	applyWatchFresh = 15 * time.Second
	applyWatchWait  = 30 * time.Second
)

// watched notes that the session that started the job read its events, or says that it is ending.
func (s *JobStore) watched(j *Job, session string, gone bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.Sync == nil || session == "" || session != j.RootSessionID {
		return
	}
	j.Sync.seen, j.Sync.gone = time.Now(), gone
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

// folderNow commits the folder's files, ignored ones left out, without touching its index. The
// returned index, which env names, holds that commit with the files' stat data.
func folderNow(ctx context.Context, root, jobID string) (commit string, env []string, done func(), err error) {
	if err := refuseUnfinished(ctx, root); err != nil {
		return "", nil, nil, err
	}
	tmp, err := os.MkdirTemp("", "omp-apply-index-")
	if err != nil {
		return "", nil, nil, err
	}
	done = func() { _ = os.RemoveAll(tmp) }
	index := filepath.Join(tmp, "index")
	env = []string{"GIT_INDEX_FILE=" + index}
	err = copyIndex(ctx, root, index)
	var head string
	if err == nil {
		head, err = gitCommit(ctx, root, "HEAD")
	}
	if err == nil {
		commit, err = commitWorktree(ctx, root, applyStem+jobID, head, env)
	}
	if err == nil {
		_, err = gitOutput(ctx, root, nil, "update-ref", syncRefPrefix+applyStem+jobID+"/base", commit)
	}
	if err != nil {
		done()
		return "", nil, nil, err
	}
	return commit, env, done, nil
}

// applyTree writes what tree changes against the folder's snapshot t.Tip into the folder. again says
// that a file it writes changed since the snapshot, so it has to be merged anew.
func (s *JobStore) applyTree(ctx context.Context, j *Job, t *target, env []string, tree string) (outcome landOutcome, again bool) {
	root := t.Root
	changed, err := landChangedPaths(ctx, root, t.Tip, tree)
	if err != nil {
		return landWait("%v", err), false
	}
	after, err := gitOutput(ctx, root, []string{
		"GIT_AUTHOR_NAME=omp-supervisor", "GIT_AUTHOR_EMAIL=omp-supervisor@localhost",
		"GIT_COMMITTER_NAME=omp-supervisor", "GIT_COMMITTER_EMAIL=omp-supervisor@localhost",
	}, "commit-tree", "--no-gpg-sign", "-m", "omp-supervisor apply of "+j.ID, "-p", t.Tip, tree)
	if err == nil {
		_, err = gitOutput(ctx, root, nil, "update-ref", syncRefPrefix+applyStem+j.ID+"/merged", after)
	}
	if err != nil {
		return landWait("the combined files could not be kept: %v", err), false
	}

	j.mu.Lock()
	l := j.Sync.Landing
	if ctx.Err() != nil || j.Status != "running" || j.Sync.Pending == nil || j.Sync.Pending.Status != "done" {
		j.mu.Unlock()
		return landWait("%s", landCanceledBy), false
	}
	l.moving, l.Before, l.Commit, l.Worktree = true, t.Tip, after, root
	j.mu.Unlock()
	// A restart compares the folder with these two commits, so they are saved before a file is written.
	if err := s.save(j); err != nil {
		return landWait("the apply could not be saved: %v", err), false
	}
	unmoved := func() {
		j.mu.Lock()
		l.moving, l.Before, l.Commit, l.Worktree = false, "", "", ""
		j.mu.Unlock()
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), landMoveLimit)
	defer cancel()
	landStep("apply")
	edited, err := editedSince(writeCtx, root, env, changed)
	if err != nil {
		unmoved()
		return landWait("%s could not be read: %v", root, err), false
	}
	if edited {
		unmoved()
		return landOutcome{}, true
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
	// A refusal comes before git writes anything.
	if err := moveGitEnv(writeCtx, root, env, "read-tree", "-n", "-m", "-u", t.Tip, after); err != nil {
		unmoved()
		return landWait("%s cannot take the change: %v", root, err), false
	}
	if err := moveGitEnv(writeCtx, root, env, "read-tree", "-m", "-u", "--no-recurse-submodules", t.Tip, after); err != nil {
		left, readErr := folderDiffers(writeCtx, root, t.Tip, changed)
		if readErr == nil && len(left) == 0 {
			unmoved()
			return landWait("%s cannot take the change: %v", root, err), false
		}
		return partialApply(root, t.Tip, after, left, errors.Join(err, readErr)), false
	}
	landStep("applied")
	return landOutcome{landed: true, applied: true}, false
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

// ignoredInTheWay returns those of paths where the folder has something the index that env names
// does not hold.
func ignoredInTheWay(ctx context.Context, root string, env, paths []string) ([]string, error) {
	listing, err := gitOutput(ctx, root, env, "ls-files", "-s", "-z")
	if err != nil {
		return nil, err
	}
	ignoreCase, err := gitOutput(ctx, root, nil, "config", "--type=bool", "--get", "core.ignorecase")
	if err != nil && gitExitCode(err) != 1 {
		return nil, err
	}
	fold := func(p string) string { return p }
	if ignoreCase == "true" {
		fold = strings.ToLower
	}
	tracked := map[string]bool{}
	for _, entry := range splitNUL(listing) {
		if meta, path, ok := strings.Cut(entry, "\t"); ok {
			tracked[fold(path)] = strings.HasPrefix(meta, "160000 ")
		}
	}
	var found []string
	for _, path := range paths {
		in, err := untrackedInTheWay(root, path, tracked, fold)
		if err != nil {
			return nil, err
		}
		if in {
			found = append(found, path)
		}
	}
	return found, nil
}

// folderDiffers returns those of paths that the folder does not hold as rev has them.
func folderDiffers(ctx context.Context, root, rev string, paths []string) ([]string, error) {
	tmp, err := os.MkdirTemp("", "omp-apply-index-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	env := []string{"GIT_INDEX_FILE=" + filepath.Join(tmp, "index")}
	if _, err := gitOutput(ctx, root, env, "read-tree", rev); err != nil {
		return nil, err
	}
	if _, err := gitOutput(ctx, root, env, "update-index", "-q", "--refresh"); err != nil {
		// -q still fails for files that differ, which is what is asked next.
		var failed *gitError
		if !errors.As(err, &failed) || gitExitCode(err) != 1 {
			return nil, err
		}
	}
	out, err := gitOutput(ctx, root, env, "diff-files", "-z", "--name-only", "--no-renames")
	if err != nil {
		return nil, err
	}
	dirty := map[string]bool{}
	for _, path := range splitNUL(out) {
		dirty[path] = true
	}
	held, err := pathsIn(ctx, root, rev, paths)
	if err != nil {
		return nil, err
	}
	inRev := map[string]bool{}
	for _, path := range held {
		inRev[path] = true
	}
	var differ []string
	for _, path := range paths {
		if inRev[path] {
			if dirty[path] {
				differ = append(differ, path)
			}
			continue
		}
		if info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(path))); err == nil && !info.IsDir() {
			differ = append(differ, path)
		}
	}
	return differ, nil
}

// partialApply says what is left of a write that stopped halfway, and how to finish or undo it.
func partialApply(root, before, after string, paths []string, cause error) landOutcome {
	command := func(from, to string) string {
		return fmt.Sprintf(`git -C %[1]s diff --name-only --no-renames %[2]s %[3]s | (cd %[1]s && export GIT_INDEX_FILE="$(git rev-parse --absolute-git-dir)/omp-apply-index" && git read-tree %[2]s && git --literal-pathspecs restore --source=%[3]s --worktree --pathspec-from-file=- ; rm -f "$GIT_INDEX_FILE")`,
			shellQuote(root), from, to)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s holds part of the change", root)
	if cause != nil {
		fmt.Fprintf(&b, " (%v)", cause)
	}
	if len(paths) > 0 {
		fmt.Fprintf(&b, "; these files there are not as before the apply: %s", namedPaths(paths))
	}
	fmt.Fprintf(&b, ". Nothing else was touched. Save edits of your own in them first. To finish, run `%s`. To undo, run `%s`.", command(before, after), command(after, before))
	out := landWait("%s", "")
	// Not cut: the commands have to stay whole.
	out.reason, out.keep = b.String(), true
	return out
}

// takeUpApply settles a write that a restart cut off. false says that it wrote nothing: the apply
// starts from the beginning.
func (s *JobStore) takeUpApply(j *Job, st jobSync, l landState) (landOutcome, bool) {
	root := l.Worktree
	ctx, cancel := context.WithTimeout(context.Background(), landMoveLimit)
	defer cancel()
	changed, err := landChangedPaths(ctx, root, l.Before, l.Commit)
	var left, behind []string
	if err == nil {
		left, err = folderDiffers(ctx, root, l.Commit, changed)
	}
	if err == nil && len(left) > 0 {
		behind, err = folderDiffers(ctx, root, l.Before, changed)
	}
	switch {
	case err != nil:
		out := landWait("the Supervisor restarted while it wrote into %s, and the folder could not be read: %v", root, err)
		out.keep = true
		return out, true
	case len(left) == 0:
		return landOutcome{landed: true, applied: true}, true
	case len(behind) == 0:
		j.mu.Lock()
		j.Sync.Landing.Before, j.Sync.Landing.Commit, j.Sync.Landing.Worktree, j.Sync.Landing.moving = "", "", "", false
		j.mu.Unlock()
		if st.Pending.Status != "done" {
			return landWait("%s", landCanceledBy), true
		}
		return landOutcome{}, false
	}
	out := partialApply(root, l.Before, l.Commit, behind, nil)
	out.reason = "the Supervisor restarted while it wrote into the folder. " + out.reason
	return out, true
}

func dropApplyRefs(j *Job) {
	j.mu.RLock()
	id, root := j.ID, j.Sync.CommonDir
	j.mu.RUnlock()
	if err := dropSnapshot(context.Background(), root, applyStem+id); err != nil {
		log.Printf("job %s: the refs of the apply could not be removed: %v", id, err)
	}
}
