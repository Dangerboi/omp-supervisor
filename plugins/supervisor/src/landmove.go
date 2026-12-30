package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const (
	// landMarkName is the file in a worktree's git dir that is also its index.lock while a
	// landing moves the branch, which tells that lock from one of git's own.
	landMarkName  = "omp-supervisor-move.json"
	landIndexName = "omp-supervisor-index"
)

// landStep is where a test stands, or dies, between the steps of a move.
var landStep = func(string) {}

var errLandHeadMoved = errors.New("the branch was checked out or switched away from during the landing")

type landLockedError struct{ Lock string }

func (e *landLockedError) Error() string {
	return fmt.Sprintf("%s exists: another git command runs there, or one was interrupted", e.Lock)
}

// moveMark is what an interrupted move leaves behind for the next hub. Worktree is "" where the
// branch was checked out nowhere, so there are no files to look at.
type moveMark struct {
	Tip      string `json:"tip"`
	Commit   string `json:"commit"`
	Worktree string `json:"worktree,omitempty"`
}

func readMoveMark(gitDir string) (mark moveMark, ok bool) {
	data, err := os.ReadFile(filepath.Join(gitDir, landMarkName))
	return mark, err == nil && json.Unmarshal(data, &mark) == nil
}

func holdsIndex(gitDir string) bool {
	return sameFile(filepath.Join(gitDir, landMarkName), filepath.Join(gitDir, "index.lock"))
}

// holdIndex takes a worktree's index lock as git does, so that no switch, commit or add runs
// there until releaseIndex.
func holdIndex(gitDir string, mark moveMark) error {
	if held, ok := readMoveMark(gitDir); ok && held == mark && holdsIndex(gitDir) {
		return nil
	}
	marker, lock := filepath.Join(gitDir, landMarkName), filepath.Join(gitDir, "index.lock")
	if holdsIndex(gitDir) {
		return &landLockedError{lock}
	}
	data, err := json.Marshal(mark)
	if err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.WriteFile(marker, data, 0o600); err != nil {
		return err
	}
	if err := os.Link(marker, lock); err != nil {
		_ = os.Remove(marker)
		if errors.Is(err, fs.ErrExist) {
			return &landLockedError{lock}
		}
		return fmt.Errorf("cannot lock the index in %s: %w", gitDir, err)
	}
	return nil
}

func releaseIndex(gitDir string) {
	// A killed move leaves its copy of the index, and git's lock on that copy.
	for _, name := range []string{landIndexName, landIndexName + ".lock"} {
		_ = os.Remove(filepath.Join(gitDir, name))
	}
	if holdsIndex(gitDir) {
		_ = os.Remove(filepath.Join(gitDir, "index.lock"))
	}
	_ = os.Remove(filepath.Join(gitDir, landMarkName))
}

// gitDirs lists the git dir of the repository and of each of its linked worktrees.
func gitDirs(common string) ([]string, error) {
	dirs := []string{common}
	entries, err := os.ReadDir(filepath.Join(common, "worktrees"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	for _, entry := range entries {
		dirs = append(dirs, filepath.Join(common, "worktrees", entry.Name()))
	}
	return dirs, nil
}

// moveBranch puts commit, whose parent is t.Tip, on the branch. It names the branch itself, so
// that no switch of a worktree can make it move another one.
func moveBranch(ctx context.Context, t *target, commit string) error {
	// The branch may have moved, or been checked out elsewhere, since t was read.
	now, err := landTarget(ctx, t.Root, t.Branch)
	if err != nil {
		return err
	}
	if now.Tip != t.Tip {
		return &landTipMovedError{t.Branch, t.Tip, now.Tip}
	}
	if now.Worktree == "" {
		return moveUnheld(ctx, t, commit)
	}
	return moveCheckedOut(ctx, t, now, commit)
}

func (t *target) setRef(ctx context.Context, dir, commit string) error {
	ref := "refs/heads/" + t.Branch
	_, err := gitOutput(ctx, dir, nil, "update-ref", "-m", "omp-supervisor: land", ref, commit, t.Tip)
	if err != nil {
		if got, readErr := gitCommit(context.WithoutCancel(ctx), dir, ref); readErr == nil && got != t.Tip {
			return &landTipMovedError{t.Branch, t.Tip, got}
		}
	}
	return err
}

// moveUnheld moves a branch no worktree has. A switch to it that is under way holds the index
// lock of its worktree, so all of those are taken: it cannot write the old tip's files under the
// new one.
func moveUnheld(ctx context.Context, t *target, commit string) (err error) {
	common, err := gitOutput(ctx, t.Root, nil, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return err
	}
	dirs, err := gitDirs(common)
	if err != nil {
		return err
	}
	var held []string
	release := func() {
		for _, dir := range held {
			releaseIndex(dir)
		}
	}
	for _, dir := range dirs {
		if _, err := os.Stat(filepath.Join(dir, "index")); err != nil {
			continue
		}
		if err := holdIndex(dir, moveMark{Tip: t.Tip, Commit: commit}); err != nil {
			release()
			return err
		}
		held = append(held, dir)
	}
	now, err := landTarget(ctx, t.Root, t.Branch)
	switch {
	case err != nil:
	case now.Worktree != "":
		err = errLandHeadMoved
	default:
		landStep("locked")
		err = t.setRef(ctx, t.Root, commit)
		landStep("ref")
	}
	release()
	return err
}

// moveCheckedOut moves the branch and brings the worktree's files along, all under the index
// lock: files into a copy of the index first, then the ref, then that copy as the index. Where
// it fails, or the hub dies, settleFiles brings the files to whatever HEAD then is.
func moveCheckedOut(ctx context.Context, t, now *target, commit string) error {
	wt := now.Worktree
	gitDir, err := gitOutput(ctx, wt, nil, "rev-parse", "--path-format=absolute", "--git-dir")
	if err != nil {
		return err
	}
	changed, err := landChangedPaths(ctx, t.Root, t.Tip, commit)
	if err != nil {
		return err
	}
	if err := holdIndex(gitDir, moveMark{Tip: t.Tip, Commit: commit, Worktree: wt}); err != nil {
		return err
	}
	work := filepath.Join(gitDir, landIndexName)
	written := false
	err = func() error {
		head, err := gitOutput(ctx, wt, nil, "symbolic-ref", "-q", "HEAD")
		if err != nil && gitExitCode(err) != 1 {
			return err
		}
		if head != "refs/heads/"+t.Branch {
			return errLandHeadMoved
		}
		if got, err := gitCommit(ctx, wt, head); err != nil {
			return err
		} else if got != t.Tip {
			return &landTipMovedError{t.Branch, t.Tip, got}
		}
		overlap, err := dirtyOverlap(ctx, now, changed)
		if err != nil {
			return err
		}
		if len(overlap) > 0 {
			return &landOverwriteError{overlap}
		}
		env, err := workIndex(ctx, wt, work)
		if err != nil {
			return err
		}
		if _, err := gitOutput(ctx, wt, env, "update-index", "-q", "--refresh"); err != nil {
			return err
		}
		landStep("locked")
		written = true
		if _, err := gitOutput(ctx, wt, env, "read-tree", "-m", "-u", t.Tip, commit); err != nil {
			return err
		}
		landStep("files")
		if err := t.setRef(ctx, wt, commit); err != nil {
			return err
		}
		landStep("ref")
		if err := replaceIndex(work, gitDir); err != nil {
			return err
		}
		landStep("index")
		return nil
	}()
	if err != nil && written {
		// Also after a move that ran out of time, and to wherever HEAD is by now.
		undo := context.WithoutCancel(ctx)
		head, settleErr := gitCommit(undo, wt, "HEAD")
		if settleErr == nil {
			_, settleErr = settleFiles(undo, wt, gitDir, moveMark{Tip: t.Tip, Commit: commit}, head)
		}
		if settleErr != nil {
			err = errors.Join(err, fmt.Errorf("%s may hold part of the landing: %w", wt, settleErr))
		}
	}
	releaseIndex(gitDir)
	return err
}

// replaceIndex puts the copy in place of the index. Windows refuses while another process reads
// it.
func replaceIndex(work, gitDir string) (err error) {
	for range 50 {
		if err = os.Rename(work, filepath.Join(gitDir, "index")); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	return err
}

// workIndex copies the worktree's index to path and returns the environment that uses the copy.
func workIndex(ctx context.Context, worktree, path string) ([]string, error) {
	for _, stale := range []string{path, path + ".lock"} {
		if err := os.Remove(stale); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return []string{"GIT_INDEX_FILE=" + path}, copyIndex(ctx, worktree, path)
}

type treeEntry struct{ mode, id string }

func (e treeEntry) absent() bool { return e.mode == "000000" }

type movedPath struct {
	path     string
	old, new treeEntry
}

func movedPaths(ctx context.Context, root, from, to string) ([]movedPath, error) {
	out, err := gitOutput(ctx, root, nil, "diff-tree", "-r", "-z", "--no-renames", "--no-abbrev", from, to)
	if err != nil {
		return nil, err
	}
	fields := splitNUL(out)
	var paths []movedPath
	for i := 0; i+1 < len(fields); i += 2 {
		meta := strings.Fields(strings.TrimPrefix(fields[i], ":"))
		if len(meta) < 4 {
			return nil, fmt.Errorf("cannot read git diff-tree's line %q", clipText(fields[i], 80))
		}
		paths = append(paths, movedPath{fields[i+1], treeEntry{meta[0], meta[2]}, treeEntry{meta[1], meta[3]}})
	}
	return paths, nil
}

// onDisk is what a worktree holds at a path: absent, a directory, or the id git would give the
// file.
func onDisk(ctx context.Context, worktree, path string, symlink bool) (entry treeEntry, dir bool, err error) {
	full := filepath.Join(worktree, filepath.FromSlash(path))
	info, err := os.Lstat(full)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return treeEntry{mode: "000000"}, false, nil
	}
	if err != nil {
		return entry, false, err
	}
	if info.IsDir() {
		return entry, true, nil
	}
	var id strings.Builder
	switch {
	case info.Mode()&fs.ModeSymlink != 0:
		target, err := os.Readlink(full)
		if err != nil {
			return entry, false, err
		}
		err = runGit(ctx, worktree, nil, strings.NewReader(filepath.ToSlash(target)), &id, "hash-object", "--no-filters", "--stdin")
		if err != nil {
			return entry, false, err
		}
		return treeEntry{"120000", strings.TrimSpace(id.String())}, false, nil
	case symlink:
		// core.symlinks is off: the link is a file that holds its target.
		err = runGit(ctx, worktree, nil, nil, &id, "hash-object", "--no-filters", "--", path)
	default:
		err = runGit(ctx, worktree, nil, nil, &id, "hash-object", "--", path)
	}
	mode := "100644"
	if info.Mode()&0o111 != 0 {
		mode = "100755"
	}
	return treeEntry{mode, strings.TrimSpace(id.String())}, false, err
}

type diskState struct {
	movedPath
	disk         treeEntry
	dir          bool
	isOld, isNew bool
}

func diskStates(ctx context.Context, worktree string, paths []movedPath) ([]diskState, error) {
	states := make([]diskState, 0, len(paths))
	for _, p := range paths {
		if p.old.mode == "160000" || p.new.mode == "160000" {
			// The move never writes a submodule's folder.
			states = append(states, diskState{movedPath: p})
			continue
		}
		disk, dir, err := onDisk(ctx, worktree, p.path, p.old.mode == "120000" || p.new.mode == "120000")
		if err != nil {
			return nil, err
		}
		is := func(e treeEntry) bool { return !dir && disk.absent() == e.absent() && (e.absent() || disk.id == e.id) }
		states = append(states, diskState{p, disk, dir, is(p.old), is(p.new)})
	}
	return states, nil
}

// moveStarted reports whether any file of the landing was written or removed.
func moveStarted(ctx context.Context, worktree string, mark moveMark) (bool, error) {
	paths, err := movedPaths(ctx, worktree, mark.Tip, mark.Commit)
	if err != nil {
		return false, err
	}
	states, err := diskStates(ctx, worktree, paths)
	if err != nil {
		return false, err
	}
	for _, s := range states {
		if s.isNew && !s.isOld || !s.dir && s.disk.absent() && !s.old.absent() && !s.new.absent() {
			return true, nil
		}
	}
	return false, nil
}

// inTheWay reports whether writing path would remove a file that is not one of the landing's own.
func inTheWay(worktree, path string, ours map[string]bool) (bool, error) {
	for i := range len(path) {
		if path[i] != '/' {
			continue
		}
		info, err := os.Lstat(filepath.Join(worktree, filepath.FromSlash(path[:i])))
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() {
			return !ours[path[:i]], nil
		}
	}
	full := filepath.Join(worktree, filepath.FromSlash(path))
	if info, err := os.Lstat(full); err != nil || !info.IsDir() {
		return false, nil
	}
	found := false
	err := filepath.WalkDir(full, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(worktree, p)
		if err != nil {
			return err
		}
		if !ours[filepath.ToSlash(rel)] {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found, err
}

// settleFiles brings the index and files of a worktree that a move left between mark.Tip and
// mark.Commit to what the commit `to` holds. Only files that hold one side of the move, or are
// gone, are written: anything else is the user's, is left as it is and is returned.
func settleFiles(ctx context.Context, worktree, gitDir string, mark moveMark, to string) (left []string, err error) {
	paths, err := movedPaths(ctx, worktree, mark.Tip, mark.Commit)
	if err != nil {
		return nil, err
	}
	states, err := diskStates(ctx, worktree, paths)
	if err != nil {
		return nil, err
	}
	want := make([]treeEntry, len(states))
	switch to {
	case mark.Tip:
		for i, s := range states {
			want[i] = s.old
		}
	case mark.Commit:
		for i, s := range states {
			want[i] = s.new
		}
	default:
		for i, s := range states {
			want[i] = treeEntry{mode: "000000"}
			out, err := gitOutput(ctx, worktree, []string{"GIT_LITERAL_PATHSPECS=1"}, "ls-tree", "-z", "--full-tree", to, "--", s.path)
			if err != nil {
				return nil, err
			}
			if meta, _, ok := strings.Cut(out, "\t"); ok {
				if f := strings.Fields(meta); len(f) == 3 {
					want[i] = treeEntry{f[0], f[2]}
				}
			}
		}
	}
	ours := map[string]bool{}
	for _, s := range states {
		// A folder stands for a file only where it holds nothing but the landing's files.
		if s.isOld || s.isNew || s.disk.absent() {
			ours[s.path] = true
		}
	}

	var index, write strings.Builder
	for i, s := range states {
		w := want[i]
		if w.absent() {
			fmt.Fprintf(&index, "0 %s\t%s\x00", strings.Repeat("0", len(s.old.id)), s.path)
		}
	}
	var removals, writes []string
	for i, s := range states {
		w := want[i]
		if !w.absent() {
			fmt.Fprintf(&index, "%s %s\t%s\x00", w.mode, w.id, s.path)
		}
		if w.mode == "160000" || s.old.mode == "160000" || s.new.mode == "160000" {
			continue
		}
		if !s.dir && s.disk.absent() == w.absent() && (w.absent() || s.disk == w) {
			continue
		}
		switch {
		case s.dir && w.absent():
		case !s.dir && !s.isOld && !s.isNew && !s.disk.absent():
			left = append(left, s.path)
		case w.absent():
			removals = append(removals, s.path)
		default:
			blocked, err := inTheWay(worktree, s.path, ours)
			if err != nil {
				return nil, err
			}
			if blocked {
				left = append(left, s.path)
			} else {
				writes = append(writes, s.path)
			}
		}
	}

	work := filepath.Join(gitDir, landIndexName)
	env, err := workIndex(ctx, worktree, work)
	if err != nil {
		return nil, err
	}
	defer os.Remove(work)
	if err := runGit(ctx, worktree, env, strings.NewReader(index.String()), nil, "update-index", "-z", "--index-info"); err != nil {
		return nil, err
	}
	for _, path := range removals {
		full := filepath.Join(worktree, filepath.FromSlash(path))
		if err := os.Remove(full); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		for dir := filepath.Dir(full); dir != filepath.Clean(worktree) && os.Remove(dir) == nil; dir = filepath.Dir(dir) {
		}
	}
	for _, path := range writes {
		write.WriteString(path + "\x00")
	}
	if write.Len() > 0 {
		if err := runGit(ctx, worktree, env, strings.NewReader(write.String()), nil, "checkout-index", "-f", "-z", "--stdin"); err != nil {
			return nil, err
		}
	}
	if _, err := gitOutput(ctx, worktree, env, "update-index", "-q", "--refresh"); err != nil {
		return nil, err
	}
	return left, replaceIndex(work, gitDir)
}

// recoveredMove is what finishing an interrupted move found.
type recoveredMove struct {
	worktree string
	left     []string // files of the landing that hold the user's content, not the commit's
}

// recoverMove takes up a move of the branch to commit that a killed hub left half done: what
// only took the lock is undone, what wrote files is finished.
func recoverMove(ctx context.Context, root, common, branch, commit string) (found recoveredMove, err error) {
	dirs, err := gitDirs(common)
	if err != nil {
		return found, err
	}
	for _, dir := range dirs {
		mark, ok := readMoveMark(dir)
		if !ok || mark.Commit != commit {
			continue
		}
		if mark.Worktree == "" {
			releaseIndex(dir)
			continue
		}
		found.worktree = mark.Worktree
		if _, err := os.Stat(mark.Worktree); err != nil {
			releaseIndex(dir)
			continue
		}
		if err := retryLocked(ctx, func() error { return holdIndex(dir, mark) }); err != nil {
			return found, err
		}
		found.left, err = finishMove(ctx, root, dir, branch, mark)
		if err != nil {
			return found, err
		}
		releaseIndex(dir)
	}
	return found, nil
}

func finishMove(ctx context.Context, root, gitDir, branch string, mark moveMark) ([]string, error) {
	wt := mark.Worktree
	head, err := gitCommit(ctx, wt, "HEAD")
	if err != nil {
		return nil, err
	}
	if head == mark.Tip {
		started, err := moveStarted(ctx, wt, mark)
		if err != nil || !started {
			return nil, err
		}
		on, err := gitOutput(ctx, wt, nil, "symbolic-ref", "-q", "HEAD")
		if err != nil && gitExitCode(err) != 1 {
			return nil, err
		}
		if on == "refs/heads/"+branch {
			t := &target{Root: root, Branch: branch, Tip: mark.Tip}
			if err := t.setRef(ctx, wt, mark.Commit); err != nil {
				return nil, err
			}
			head = mark.Commit
		}
	}
	return settleFiles(ctx, wt, gitDir, mark, head)
}
