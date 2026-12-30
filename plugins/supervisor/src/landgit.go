package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	landHookLimit      = 5 * time.Minute
	landSignLimit      = time.Minute
	landCleanupLimit   = 2 * time.Minute
	maxLandOutputBytes = 4096
	maxLandTitleBytes  = 200
	landChecksPassed   = "passed"
	landFolderPrefix   = "omp-land-"
	landMarkerName     = "omp-supervisor-landing.json"
)

type landConflict struct {
	Path    string
	Kind    string // git's conflict type, such as "CONFLICT (contents)"
	Message string
}

// target is the branch a landing moves, as it was when looked at.
type target struct {
	Root     string
	Branch   string
	Tip      string
	Worktree string // where the branch is checked out, "" when nowhere
}

type landOptions struct {
	Root     string
	Parent   string // the branch tip the tree was merged onto
	Tree     string
	Title    string
	JobID    string
	Dir      string // holds the temporary worktree
	Verified bool

	HookLimit, SignLimit time.Duration // zero takes the default
}

var errNothingToLand = errors.New("nothing to land: the branch already holds this content")

type landTipMovedError struct{ Branch, Want, Got string }

func (e *landTipMovedError) Error() string {
	return fmt.Sprintf("branch %s moved from %s to %s during the landing", e.Branch, e.Want, e.Got)
}

type landOverwriteError struct{ Paths []string }

func (e *landOverwriteError) Error() string {
	named := e.Paths
	if len(named) > maxNamedWarnings {
		named = named[:maxNamedWarnings]
	}
	msg := fmt.Sprintf("the landing would overwrite uncommitted or ignored content: %q", named)
	if more := len(e.Paths) - len(named); more > 0 {
		msg += fmt.Sprintf(" and %d more", more)
	}
	return msg
}

type landStepError struct {
	Step     string
	Output   string
	TimedOut time.Duration // the limit that ended the step, else zero
	Err      error
}

func (e *landStepError) Error() string {
	msg := fmt.Sprintf("%s failed: %v", e.Step, e.Err)
	if e.TimedOut > 0 {
		msg = fmt.Sprintf("%s did not finish within %s", e.Step, e.TimedOut)
	}
	if e.Output != "" {
		msg += ": " + e.Output
	}
	return msg
}

func (e *landStepError) Unwrap() error { return e.Err }

// mergeFrame applies what changed from frameBase to result onto tip. With
// conflicts the returned tree holds the conflict markers.
func mergeFrame(ctx context.Context, root, frameBase, tip, result string) (string, []landConflict, error) {
	var out strings.Builder
	err := runGit(ctx, root, nil, nil, &out, "merge-tree", "--write-tree", "-z", "--name-only", "--merge-base="+frameBase, tip, result)
	if err != nil && gitExitCode(err) != 1 {
		return "", nil, err
	}
	fields := strings.Split(strings.TrimSuffix(out.String(), "\x00"), "\x00")
	if !isObjectID(fields[0]) {
		return "", nil, fmt.Errorf("git merge-tree reported no tree: %w", err)
	}
	if err == nil {
		return fields[0], nil, nil
	}

	i := 1
	var files []string
	for ; i < len(fields) && fields[i] != ""; i++ {
		files = append(files, fields[i])
	}
	byPath := map[string]landConflict{}
	var conflicts, unlisted []landConflict
	// Each message is: a path count, that many paths, its type, its text.
	for i++; i < len(fields); {
		n, err := strconv.Atoi(fields[i])
		if err != nil || n < 0 || i+n+2 >= len(fields) {
			return "", nil, fmt.Errorf("cannot read git merge-tree's messages at %q", clipText(fields[i], 80))
		}
		paths, kind, message := fields[i+1:i+1+n], fields[i+1+n], strings.TrimSpace(fields[i+2+n])
		i += n + 3
		if !strings.HasPrefix(kind, "CONFLICT") {
			continue
		}
		listed := false
		for _, path := range paths {
			if slices.Contains(files, path) {
				listed = true
				if _, ok := byPath[path]; !ok {
					byPath[path] = landConflict{path, kind, message}
				}
			}
		}
		if !listed && n > 0 {
			unlisted = append(unlisted, landConflict{paths[0], kind, message})
		}
	}
	for _, path := range files {
		c, ok := byPath[path]
		if !ok {
			c = landConflict{Path: path, Kind: "CONFLICT"}
		}
		conflicts = append(conflicts, c)
	}
	return fields[0], append(conflicts, unlisted...), nil
}

func landTarget(ctx context.Context, root, branch string) (*target, error) {
	if branch == "" {
		return nil, errors.New("there is no branch to land on: the job started on a detached HEAD")
	}
	ref := "refs/heads/" + branch
	missing := fmt.Errorf("branch %q does not exist any more", branch)
	if _, err := gitOutput(ctx, root, nil, "check-ref-format", ref); gitExitCode(err) == 1 {
		return nil, missing
	} else if err != nil {
		return nil, err
	}
	tip, err := gitCommit(ctx, root, ref)
	if err != nil {
		return nil, err
	}
	if tip == "" {
		return nil, missing
	}
	common, err := gitOutput(ctx, root, nil, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return nil, err
	}
	if err := refuseRebasing(common, ref); err != nil {
		return nil, err
	}

	list, err := gitOutput(ctx, root, nil, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return nil, err
	}
	var holders []string
	var path string
	var holds, gone bool
	for _, field := range strings.Split(list, "\x00") {
		name, value, _ := strings.Cut(field, " ")
		switch name {
		case "worktree":
			path = value
		case "branch":
			holds = value == ref
		case "prunable":
			gone = true
		case "":
			if holds {
				if _, err := os.Stat(path); gone || err != nil {
					return nil, fmt.Errorf("branch %q is checked out in %q, which is missing; restore it or run `git worktree prune`", branch, path)
				}
				holders = append(holders, path)
			}
			path, holds, gone = "", false, false
		}
	}
	t := &target{Root: root, Branch: branch, Tip: tip}
	switch len(holders) {
	case 0:
		return t, nil
	case 1:
		t.Worktree = holders[0]
	default:
		return nil, fmt.Errorf("branch %q is checked out in several worktrees: %q", branch, holders)
	}
	// With a separate git dir, as in a submodule, git lists that dir.
	if sameFile(t.Worktree, common) {
		dir, err := gitOutput(ctx, common, nil, "config", "--get", "core.worktree")
		if err != nil {
			return nil, fmt.Errorf("cannot find the folder that has branch %q checked out: %w", branch, err)
		}
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(common, dir)
		}
		t.Worktree = filepath.Clean(dir)
	}
	if err := refuseBusyWorktree(ctx, t.Worktree); err != nil {
		return nil, err
	}
	return t, nil
}

func sameFile(a, b string) bool {
	x, errX := os.Stat(a)
	y, errY := os.Stat(b)
	return errX == nil && errY == nil && os.SameFile(x, y)
}

// refuseRebasing looks in every worktree's git dir: a rebase detaches HEAD, so
// no worktree lists the branch it will overwrite when it ends.
func refuseRebasing(common, ref string) error {
	dirs := []string{common}
	entries, err := os.ReadDir(filepath.Join(common, "worktrees"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, entry := range entries {
		dirs = append(dirs, filepath.Join(common, "worktrees", entry.Name()))
	}
	for _, dir := range dirs {
		for _, name := range []string{"rebase-merge/head-name", "rebase-apply/head-name", "rebase-merge/update-refs"} {
			data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if slices.Contains(strings.Split(string(data), "\n"), ref) {
				return fmt.Errorf("a rebase of %s is in progress", strings.TrimPrefix(ref, "refs/heads/"))
			}
		}
	}
	return nil
}

func refuseBusyWorktree(ctx context.Context, worktree string) error {
	operation, unmerged, err := unfinished(ctx, worktree)
	switch {
	case err != nil:
		return err
	case operation != "":
		return fmt.Errorf("%s is in progress in %q", operation, worktree)
	case unmerged:
		return fmt.Errorf("the index of %q has unresolved conflicts", worktree)
	}
	return nil
}

func landChangedPaths(ctx context.Context, root, from, to string) ([]string, error) {
	out, err := gitOutput(ctx, root, nil, "diff-tree", "-r", "-z", "--name-only", "--no-renames", from, to)
	if err != nil {
		return nil, err
	}
	return splitNUL(out), nil
}

func splitNUL(s string) []string {
	if s = strings.TrimSuffix(s, "\x00"); s == "" {
		return nil
	}
	return strings.Split(s, "\x00")
}

// dirtyOverlap returns the changedPaths that the landing could not write in the
// branch's worktree without losing something git has no commit of.
func dirtyOverlap(ctx context.Context, t *target, changedPaths []string) ([]string, error) {
	if t.Worktree == "" || len(changedPaths) == 0 {
		return nil, nil
	}
	status, err := gitOutput(ctx, t.Worktree, nil, "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all")
	if err != nil {
		return nil, err
	}
	dirty, holdsDirty := map[string]bool{}, map[string]bool{}
	for _, entry := range splitNUL(status) {
		if len(entry) < 4 {
			continue
		}
		path := strings.TrimSuffix(entry[3:], "/")
		dirty[path] = true
		for i := range len(path) {
			if path[i] == '/' {
				holdsDirty[path[:i]] = true
			}
		}
	}
	var overlap, clean []string
	for _, path := range changedPaths {
		hit := dirty[path] || holdsDirty[path]
		for i := 0; !hit && i < len(path); i++ {
			hit = path[i] == '/' && dirty[path[:i]]
		}
		if hit {
			overlap = append(overlap, path)
		} else {
			clean = append(clean, path)
		}
	}
	ignored, err := ignoredInTheWay(ctx, t.Worktree, nil, clean)
	if err != nil {
		return nil, err
	}
	overlap = append(overlap, ignored...)
	slices.Sort(overlap)
	return slices.Compact(overlap), nil
}

// untrackedInTheWay finds what status leaves out: ignored files.
func untrackedInTheWay(worktree, path string, tracked map[string]bool, fold func(string) string) (bool, error) {
	full := func(p string) string { return filepath.Join(worktree, filepath.FromSlash(p)) }
	for i := range len(path) {
		if path[i] != '/' {
			continue
		}
		info, err := os.Lstat(full(path[:i]))
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() {
			_, ok := tracked[fold(path[:i])]
			return !ok, nil
		}
	}
	info, err := os.Lstat(full(path))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	gitlink, ok := tracked[fold(path)]
	if !info.IsDir() {
		return !ok, nil
	}
	if gitlink {
		return false, nil
	}
	found := false
	err = filepath.WalkDir(full(path), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(worktree, p)
		if err != nil {
			return err
		}
		if _, ok := tracked[fold(filepath.ToSlash(rel))]; !ok {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found, err
}

// commitLanding makes the landing's commit in a worktree of its own, so that the
// user's hooks see the change as staged. No branch moves.
func commitLanding(ctx context.Context, o landOptions) (string, error) {
	if o.HookLimit == 0 {
		o.HookLimit = landHookLimit
	}
	if o.SignLimit == 0 {
		o.SignLimit = landSignLimit
	}
	parentTree, err := gitOutput(ctx, o.Root, nil, "rev-parse", o.Parent+"^{tree}")
	if err != nil {
		return "", err
	}
	if o.Tree == parentTree {
		return "", errNothingToLand
	}
	common, err := gitOutput(ctx, o.Root, nil, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(o.Dir, 0o700); err != nil {
		return "", err
	}
	dir, err := filepath.EvalSymlinks(o.Dir)
	if err != nil {
		return "", err
	}
	if dir, err = filepath.Abs(dir); err != nil {
		return "", err
	}
	folder, err := os.MkdirTemp(dir, landFolderPrefix)
	if err != nil {
		return "", err
	}
	// A failed removal keeps the marker, so the next cleanup tries again.
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), landCleanupLimit)
		defer cancel()
		_ = removeLandFolder(ctx, common, folder)
	}()
	marker, err := json.Marshal(landMarker{Repo: common})
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(folder, landMarkerName), marker, 0o600); err != nil {
		return "", err
	}
	tree := filepath.Join(folder, filepath.Base(folder))
	if _, err := gitOutput(ctx, o.Root, nil, "worktree", "add", "--quiet", "--detach", "--no-checkout", tree, o.Parent); err != nil {
		return "", err
	}
	if _, err := gitOutput(ctx, tree, nil, "read-tree", "--reset", "-u", o.Tree); err != nil {
		return "", err
	}

	gitDir, err := gitOutput(ctx, tree, nil, "rev-parse", "--path-format=absolute", "--git-dir")
	if err != nil {
		return "", err
	}
	msgFile := filepath.Join(gitDir, "COMMIT_EDITMSG")
	if err := os.WriteFile(msgFile, []byte(landMessage(o)), 0o600); err != nil {
		return "", err
	}
	if err := runLandHooks(ctx, o, tree, gitDir, msgFile); err != nil {
		return "", err
	}

	staged, err := gitOutput(ctx, tree, nil, "write-tree")
	if err != nil {
		return "", fmt.Errorf("the hooks left an index that cannot be committed: %w", err)
	}
	if staged == parentTree {
		return "", errNothingToLand
	}
	raw, err := os.ReadFile(msgFile)
	if err != nil {
		return "", err
	}
	if o.Verified && staged != o.Tree {
		// The check ran on the tree as it was before the hooks.
		const trailer = "\nChecks: " + landChecksPassed
		if at := strings.LastIndex(string(raw), trailer+"\n"); at >= 0 {
			at += len(trailer)
			raw = slices.Concat(raw[:at], []byte(", before the hooks changed files"), raw[at:])
		}
	}
	var message strings.Builder
	if err := runGit(ctx, tree, nil, strings.NewReader(string(raw)), &message, "stripspace"); err != nil {
		return "", err
	}
	if message.Len() == 0 {
		return "", errors.New("a hook left the commit message empty")
	}
	if err := os.WriteFile(msgFile, []byte(message.String()), 0o600); err != nil {
		return "", err
	}

	args := []string{"commit-tree", staged, "-p", o.Parent, "-F", msgFile}
	sign, err := gitOutput(ctx, tree, nil, "config", "--type=bool", "--get", "commit.gpgsign")
	if err != nil && gitExitCode(err) != 1 {
		return "", err
	}
	if sign == "true" {
		args = append(args, "-S")
	}
	signCtx, cancel := context.WithTimeout(ctx, o.SignLimit)
	defer cancel()
	var commit strings.Builder
	output := &tailBuffer{max: maxGitStderrBytes * 8}
	// Without a display a pinentry cannot open a window and wait for someone.
	if err := runUserGit(signCtx, tree, []string{"GPG_TTY", "DISPLAY", "WAYLAND_DISPLAY"}, nil, &commit, output, args...); err != nil {
		step := "git commit-tree"
		if sign == "true" {
			step = "signing the commit"
		}
		return "", landFailure(ctx, signCtx, step, o.SignLimit, output, err)
	}
	return strings.TrimSpace(commit.String()), nil
}

func landMessage(o landOptions) string {
	title := strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(o.Title, "\uFFFD")))
	title = strings.TrimSpace(clipText(title, maxLandTitleBytes))
	if title == "" {
		title = "omp-supervisor job " + o.JobID
	}
	checks := "none (unverified)"
	if o.Verified {
		checks = landChecksPassed
	}
	return fmt.Sprintf("%s\n\nSupervisor-Job: %s\nChecks: %s\n", title, o.JobID, checks)
}

func runLandHooks(ctx context.Context, o landOptions, tree, gitDir, msgFile string) error {
	folder, err := landHooksFolder(ctx, o, tree)
	if err != nil {
		return err
	}
	config := []string{"-c", "core.hooksPath=" + folder}
	hookCtx, cancel := context.WithTimeout(ctx, o.HookLimit)
	defer cancel()
	for _, hook := range [][]string{{"pre-commit"}, {"prepare-commit-msg", "--", msgFile, "message"}, {"commit-msg", "--", msgFile}} {
		output := &tailBuffer{max: maxGitStderrBytes * 32}
		args := append(append(slices.Clone(config), "hook", "run", "--ignore-missing"), hook...)
		env := []string{"GIT_INDEX_FILE=" + filepath.Join(gitDir, "index"), "GIT_EDITOR=:"}
		if err := runUserGit(hookCtx, tree, []string{"GPG_TTY"}, env, output, output, args...); err != nil {
			return landFailure(ctx, hookCtx, "the "+hook[0]+" hook", o.HookLimit, output, err)
		}
	}
	return nil
}

// landHooksFolder answers two questions. Do the merged files hold the hooks folder? Then that is
// used, which the job must not have changed. Else it is the folder git takes for a commit of the
// user's in the job's worktree, or in the main one once that is gone.
func landHooksFolder(ctx context.Context, o landOptions, tree string) (string, error) {
	top, err := gitOutput(ctx, o.Root, nil, "rev-parse", "--show-toplevel")
	gone := err != nil
	if gone {
		list, err := gitOutput(ctx, o.Root, nil, "worktree", "list", "--porcelain", "-z")
		if err != nil {
			return "", err
		}
		top, _ = strings.CutPrefix(strings.SplitN(list, "\x00", 2)[0], "worktree ")
	}
	hooks, err := gitOutputUser(ctx, top, "config", "--type=path", "--get", "core.hooksPath")
	if err != nil && gitExitCode(err) != 1 {
		return "", err
	}
	if hooks == "" {
		common, err := gitOutput(ctx, o.Root, nil, "rev-parse", "--path-format=absolute", "--git-common-dir")
		return filepath.Join(common, "hooks"), err
	}
	folder, inside := hooks, ""
	if filepath.IsAbs(hooks) {
		if inside, err = inWorktree(ctx, o.Root, hooks); err != nil {
			return "", err
		}
	} else {
		folder = filepath.Join(top, hooks)
		if clean := filepath.Clean(hooks); clean != ".." && !strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			inside = clean
		}
	}
	if inside != "" {
		changed, err := landChangedPaths(ctx, o.Root, o.Parent, o.Tree)
		if err != nil {
			return "", err
		}
		if path := changedHook(tree, inside, changed); path != "" {
			return "", fmt.Errorf("the change touches %s, which belongs to the hooks folder %s (core.hooksPath); hooks the job wrote do not run on this machine", path, inside)
		}
		if held := filepath.Join(tree, inside); isDir(held) {
			return held, nil
		}
	}
	// Without the worktree a generated folder is lost, and its hooks would be skipped silently.
	if gone && !isDir(folder) {
		return "", fmt.Errorf("the hooks cannot run: the worktree the job started in is gone, and core.hooksPath %q is neither in the merged files nor in %s", hooks, top)
	}
	return folder, nil
}

func isDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// inWorktree returns path relative to the worktree of the repository it is in, or "" when it is in
// none or in the git dir.
func inWorktree(ctx context.Context, root, path string) (string, error) {
	list, err := gitOutput(ctx, root, nil, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return "", err
	}
	common, err := gitOutput(ctx, root, nil, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		return "", err
	}
	// The folder itself may be a link the job can change, so only what leads to it is resolved.
	resolved := func(p string) string {
		if dir, err := filepath.EvalSymlinks(filepath.Dir(p)); err == nil {
			return filepath.Join(dir, filepath.Base(p))
		}
		return p
	}
	under := func(dir string) string {
		rel, err := filepath.Rel(resolved(dir), resolved(path))
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return ""
		}
		return rel
	}
	if under(common) != "" {
		return "", nil
	}
	found := ""
	for _, field := range strings.Split(list, "\x00") {
		top, ok := strings.CutPrefix(field, "worktree ")
		if !ok {
			continue
		}
		// Worktrees may hold each other; the innermost leaves the shortest path.
		if rel := under(top); rel != "" && (found == "" || len(rel) < len(found)) {
			found = rel
		}
	}
	return found, nil
}

// changedHook returns a changed path that is part of the hooks folder, or of what a hook in it
// links to inside the repository.
func changedHook(tree, hooks string, changed []string) string {
	var parts []string
	for _, name := range []string{"", "pre-commit", "prepare-commit-msg", "commit-msg"} {
		parts = append(parts, linkedPaths(tree, filepath.ToSlash(filepath.Join(hooks, name)))...)
	}
	for i := range parts {
		// A file system may ignore case.
		parts[i] = strings.ToLower(parts[i])
	}
	for _, path := range changed {
		lower := strings.ToLower(path)
		for _, part := range parts {
			if part == "." || lower == part || strings.HasPrefix(lower, part+"/") {
				return path
			}
		}
	}
	return ""
}

// linkedPaths lists the symlinks on the way to rel and where it ends, as far as that is inside tree.
func linkedPaths(tree, rel string) []string {
	var paths []string
	todo := strings.Split(rel, "/")
	at := "."
	for links := 0; len(todo) > 0; {
		next := path.Join(at, todo[0])
		todo = todo[1:]
		if next == ".." || strings.HasPrefix(next, "../") {
			return paths
		}
		target, err := os.Readlink(filepath.Join(tree, filepath.FromSlash(next)))
		if err != nil || links > 40 {
			at = next
			continue
		}
		links++
		paths = append(paths, next)
		if filepath.IsAbs(target) {
			inside, err := filepath.Rel(tree, target)
			if err != nil {
				return paths
			}
			target, at = inside, "."
		}
		todo = append(strings.Split(filepath.ToSlash(target), "/"), todo...)
	}
	return append(paths, at)
}

func landFailure(parent, limited context.Context, step string, limit time.Duration, output *tailBuffer, err error) error {
	if parent.Err() != nil {
		return parent.Err()
	}
	clean := sanitizeSecretString(strings.TrimSpace(output.String()))
	clean, _ = tailCut(clean, maxLandOutputBytes)
	failure := &landStepError{Step: step, Output: clean, Err: err}
	if errors.Is(limited.Err(), context.DeadlineExceeded) {
		failure.TimedOut = limit
	}
	return failure
}

// runUserGit runs git as the user would, hooks and signing program included,
// but with no terminal. The whole process group ends with ctx.
func runUserGit(ctx context.Context, dir string, drop, env []string, stdout, stderr io.Writer, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(gitEnv(drop...), "GIT_TERMINAL_PROMPT=0", "SSH_ASKPASS_REQUIRE=never")
	cmd.Env = append(cmd.Env, env...)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	detachFromTerminal(cmd)
	cmd.WaitDelay = 2 * time.Second
	err := cmd.Run()
	// git succeeded; something it started still holds the pipes.
	if errors.Is(err, exec.ErrWaitDelay) && ctx.Err() == nil {
		return nil
	}
	return err
}

// gitOutputUser reads config as the hooks will see it, without runGit's overrides.
func gitOutputUser(ctx context.Context, dir string, args ...string) (string, error) {
	var out strings.Builder
	err := runUserGit(ctx, dir, nil, nil, &out, io.Discard, args...)
	return strings.TrimSuffix(out.String(), "\n"), err
}

// landStep is where a test stands, or dies, between the steps of a move.
var landStep = func(string) {}

// landTakenError says a commit made during the move took the landing's files in.
type landTakenError struct{ commit string }

func (e *landTakenError) Error() string {
	return "the commit " + e.commit + " took the landing in"
}

// tookIn returns the branch's tip when it moved on from tip to a commit that holds each of paths as
// commit does, else "".
func tookIn(ctx context.Context, root, branch, tip, commit string, paths []string) (string, error) {
	now, err := gitCommit(ctx, root, "refs/heads/"+branch)
	if err != nil || now == "" || now == tip {
		return "", err
	}
	if on, err := isAncestor(ctx, root, tip, now); err != nil || !on {
		return "", err
	}
	out, err := landChangedPaths(ctx, root, now, commit)
	if err != nil {
		return "", err
	}
	differs := map[string]bool{}
	for _, path := range out {
		differs[path] = true
	}
	if slices.ContainsFunc(paths, func(p string) bool { return differs[p] }) {
		return "", nil
	}
	return now, nil
}

var errLandHeadMoved = errors.New("the branch was checked out or switched away from during the landing")

// landPartialError is a move that left files of the landing in a worktree. It is never tried again,
// and its message ends with the commands that finish and undo it.
type landPartialError struct{ message string }

func (e *landPartialError) Error() string { return e.message }

// moveBranch puts commit, whose parent is t.Tip, on the branch. The branch is named, never
// "whatever HEAD is", and git alone writes the files.
func moveBranch(ctx context.Context, t *target, commit string) error {
	// The branch may have moved, or been checked out elsewhere, since t was read.
	now, err := landTarget(ctx, t.Root, t.Branch)
	if err != nil {
		return err
	}
	if now.Tip != t.Tip {
		return &landTipMovedError{t.Branch, t.Tip, now.Tip}
	}
	if now.Worktree != t.Worktree {
		return errLandHeadMoved
	}
	if now.Worktree != "" {
		return moveCheckedOut(ctx, t, commit)
	}
	landStep("nowhere")
	if err := t.setRef(ctx, t.Root, commit); err != nil {
		return err
	}
	landStep("ref")
	// A worktree that switched to the branch in between holds the old files. Where git refuses, the
	// landing's warning names them.
	if after, err := landTarget(ctx, t.Root, t.Branch); err == nil && after.Worktree != "" {
		if err := bringOver(ctx, after.Worktree, t.Tip, commit); err != nil {
			log.Printf("the files of %s were not brought to %s: %v", after.Worktree, commit, err)
		}
	}
	return nil
}

func (t *target) setRef(ctx context.Context, dir, commit string) error {
	ref := "refs/heads/" + t.Branch
	_, err := gitOutput(ctx, dir, nil, "update-ref", "-m", "omp-supervisor: land", ref, commit, t.Tip)
	if err != nil {
		got, readErr := gitCommit(context.WithoutCancel(ctx), dir, ref)
		switch {
		case readErr != nil:
		case got == commit:
			return nil
		case got != t.Tip:
			return &landTipMovedError{t.Branch, t.Tip, got}
		}
	}
	return err
}

func onBranch(ctx context.Context, worktree, branch string) (bool, error) {
	head, err := gitOutput(ctx, worktree, nil, "symbolic-ref", "-q", "HEAD")
	if err != nil && gitExitCode(err) != 1 {
		return false, err
	}
	return head == "refs/heads/"+branch, nil
}

// moveCheckedOut takes the worktree's files from the tip to the commit as `git merge --ff-only`
// does, then moves the ref. Where HEAD changed in between, or the ref cannot move, it takes the
// files back.
func moveCheckedOut(ctx context.Context, t *target, commit string) error {
	wt := t.Worktree
	if on, err := onBranch(ctx, wt, t.Branch); err != nil {
		return err
	} else if !on {
		return errLandHeadMoved
	}
	changed, err := landChangedPaths(ctx, t.Root, t.Tip, commit)
	if err != nil {
		return err
	}
	overlap, err := dirtyOverlap(ctx, t, changed)
	if err != nil {
		return err
	}
	if len(overlap) > 0 {
		return &landOverwriteError{overlap}
	}
	landStep("head")
	if err := bringOver(ctx, wt, t.Tip, commit); err != nil {
		fresh, cancel := context.WithTimeout(context.WithoutCancel(ctx), landCleanupLimit)
		defer cancel()
		written, partial, cause := failedWrite(fresh, wt, t.Tip, commit, changed, err)
		if !partial {
			return err
		}
		return partialMove(fresh, t, commit, written, cause)
	}
	landStep("files")
	on, err := onBranch(ctx, wt, t.Branch)
	if err == nil && !on {
		err = errLandHeadMoved
	}
	if err == nil {
		err = t.setRef(ctx, wt, commit)
		landStep("ref")
	}
	if err == nil {
		return nil
	}
	// Also after a move that ran out of time.
	back, cancel := context.WithTimeout(context.WithoutCancel(ctx), landMoveLimit)
	defer cancel()
	// Back to what HEAD is by now, not to the old tip: a two-way merge keeps the files that a commit
	// of the user's took in, which going to the tip would stage in reverse.
	head, backErr := gitCommit(back, wt, "HEAD")
	if backErr == nil {
		backErr = bringOver(back, wt, commit, head)
	}
	if backErr != nil {
		left, readErr := dirtyOverlap(back, t, changed)
		return partialMove(back, t, commit, left, errors.Join(err, backErr, readErr))
	}
	if taken, readErr := tookIn(back, t.Root, t.Branch, t.Tip, commit, changed); readErr != nil {
		return errors.Join(err, readErr)
	} else if taken != "" {
		return &landTakenError{taken}
	}
	return err
}

// bringOver takes index and files from one commit to another: git keeps staged and flagged
// entries, applies filters and sparse rules, and takes and frees the index lock.
func bringOver(ctx context.Context, worktree, from, to string) error {
	// git looks at files whose times changed: read-tree refuses them unread.
	if err := moveGit(ctx, worktree, nil, "update-index", "-q", "--refresh"); err != nil {
		return err
	}
	return readTree(ctx, worktree, nil, from, to)
}

// moveGit runs a git command of a move in a process group of its own, so that what kills the hub's
// does not cut it off halfway. Its messages go to a file: a pipe to a dead hub would kill it.
func moveGit(ctx context.Context, dir string, env []string, args ...string) error {
	said, err := os.CreateTemp("", "omp-land-git-*")
	if err != nil {
		return err
	}
	defer os.Remove(said.Name())
	defer said.Close()
	cmd := exec.CommandContext(ctx, "git", append([]string{
		"-c", "core.hooksPath=" + os.DevNull, "-c", "core.fsmonitor=false", "-c", "submodule.recurse=false",
		"-c", "gc.auto=0",
	}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(gitEnv(), "LC_ALL=C", "GIT_TERMINAL_PROMPT=0", "SSH_ASKPASS_REQUIRE=never")
	cmd.Env = append(cmd.Env, env...)
	cmd.Stderr = said
	detachFromTerminal(cmd)
	endGently(cmd)
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		data, _ := os.ReadFile(said.Name())
		text, _ := tailCut(strings.TrimSpace(string(data)), maxGitStderrBytes)
		return &gitError{command: args[0], stderr: text, err: err}
	}
	return nil
}

func indexLock(ctx context.Context, worktree string) (string, error) {
	return gitOutput(ctx, worktree, nil, "rev-parse", "--path-format=absolute", "--git-path", "index.lock")
}

// partialMove says what is left in the worktree and how to finish or undo it by hand.
func partialMove(ctx context.Context, t *target, commit string, paths []string, cause error) error {
	wt := quoteShell(t.Worktree)
	var b strings.Builder
	fmt.Fprintf(&b, "%s may hold part of the landing", t.Worktree)
	if cause != nil {
		fmt.Fprintf(&b, " (%v)", cause)
	}
	if len(paths) > 0 {
		fmt.Fprintf(&b, "; git reports these files there: %s", namedPaths(paths))
	}
	// read-tree --reset needs no list of paths, works whichever side the index is on, and writes
	// nothing through a link. What it keeps is what the two commits have alike.
	reset := func(from, to string) string {
		return fmt.Sprintf("git -C %s read-tree --reset -u %s %s", wt, from, to)
	}
	fmt.Fprintf(&b, ". Save your own edits and files at the paths of the landing first. The commands name a commit that no branch holds, which git keeps for about two weeks.")
	if lock, err := indexLock(ctx, t.Worktree); err == nil {
		if _, err := os.Lstat(lock); err == nil {
			fmt.Fprintf(&b, " Remove %s once no git command runs there.", lock)
		}
	}
	fmt.Fprintf(&b, " To finish, run `%s` and then `git -C %s update-ref %s %s %s`. To undo, run that first command and then `%s`.",
		reset(t.Tip, commit), wt, quoteShell("refs/heads/"+t.Branch), commit, t.Tip, reset(commit, t.Tip))
	return &landPartialError{b.String()}
}

// indexHolds reports whether the worktree's index has each of paths as commit does.
func indexHolds(ctx context.Context, worktree string, env []string, commit string, paths []string) (bool, error) {
	out, err := gitOutput(ctx, worktree, env, "diff-index", "--cached", "--name-only", "-z", "--no-renames", commit)
	if err != nil {
		return false, err
	}
	differs := map[string]bool{}
	for _, path := range splitNUL(out) {
		differs[path] = true
	}
	return !slices.ContainsFunc(paths, func(p string) bool { return differs[p] }), nil
}

// finishMove takes up a move of the branch to commit that a restart cut off in worktree. moved says
// the branch holds the commit. Otherwise, without an error, nothing was written and the landing can
// start again.
func finishMove(ctx context.Context, root, branch, commit, worktree string) (moved bool, err error) {
	if moved, err = landedOn(root, branch, commit); moved || err != nil || worktree == "" {
		return moved, err
	}
	if _, err := os.Stat(worktree); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	lock, err := indexLock(ctx, worktree)
	if err != nil {
		return false, err
	}
	locked := awaitGit(lock)
	if moved, err = landedOn(root, branch, commit); moved || err != nil {
		return moved, err
	}
	tip, err := gitCommit(ctx, root, commit+"^")
	if err != nil {
		return false, err
	}
	t := &target{Root: root, Branch: branch, Tip: tip, Worktree: worktree}
	changed, err := landChangedPaths(ctx, root, tip, commit)
	if err != nil {
		return false, err
	}
	if taken, err := tookIn(ctx, root, branch, tip, commit, changed); err != nil {
		return false, err
	} else if taken != "" {
		return false, &landTakenError{taken}
	}
	on, err := onBranch(ctx, worktree, branch)
	if err != nil {
		return false, err
	}
	if on && !locked() {
		if held, err := indexHolds(ctx, worktree, nil, commit, changed); err != nil {
			return false, err
		} else if held {
			now, err := gitCommit(ctx, root, "refs/heads/"+branch)
			if err != nil {
				return false, err
			}
			if now == tip {
				if err := t.setRef(ctx, worktree, commit); err != nil {
					return false, partialMove(ctx, t, commit, changed, err)
				}
				return true, nil
			}
		}
	}
	written, _, err := sortWritten(ctx, worktree, tip, commit, changed, locked())
	if err != nil || len(written) == 0 && !locked() {
		return false, err
	}
	return false, partialMove(ctx, t, commit, written, nil)
}

func containsLanding(ctx context.Context, root, branch, commit string) (bool, error) {
	if branch == "" || commit == "" {
		return false, nil
	}
	tip, err := gitCommit(ctx, root, "refs/heads/"+branch)
	if err != nil || tip == "" {
		return false, err
	}
	return hasAncestor(ctx, root, commit, tip)
}

type landMarker struct {
	Repo string `json:"repo"` // git common dir
}

// cleanLandingWorktrees removes what an interrupted landing left in dir. Only
// folders with a marker are touched, and no landing may be running.
func cleanLandingWorktrees(ctx context.Context, dir string) error {
	dir, err := filepath.EvalSymlinks(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if dir, err = filepath.Abs(dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var failed []error
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), landFolderPrefix) {
			continue
		}
		folder := filepath.Join(dir, entry.Name())
		data, err := os.ReadFile(filepath.Join(folder, landMarkerName))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		var marker landMarker
		if err == nil {
			err = json.Unmarshal(data, &marker)
		}
		if err == nil {
			err = removeLandFolder(ctx, marker.Repo, folder)
		}
		if err != nil {
			failed = append(failed, fmt.Errorf("remove the landing worktree in %q: %w", folder, err))
		}
	}
	return errors.Join(failed...)
}

func removeLandFolder(ctx context.Context, common, folder string) error {
	tree := filepath.Join(folder, filepath.Base(folder))
	// Twice forced: an interrupted `worktree add` leaves its worktree locked.
	_, gitErr := gitOutput(ctx, common, nil, "worktree", "remove", "--force", "--force", tree)
	if err := os.RemoveAll(tree); err != nil {
		return err
	}
	if gitErr != nil {
		// git will not remove a half-made worktree; its entry still names it.
		admins, err := filepath.Glob(filepath.Join(common, "worktrees", filepath.Base(folder)+"*"))
		if err != nil {
			return err
		}
		for _, admin := range admins {
			if err := os.RemoveAll(admin); err != nil {
				return err
			}
		}
	}
	return os.RemoveAll(folder)
}

// The waits of a write into a folder.
var (
	// landMoveLimit only ends a move that hangs; a cancel does not interrupt it.
	landMoveLimit = 30 * time.Minute
	// landRetryDelay is the pause between two tries of a move.
	landRetryDelay = 200 * time.Millisecond
	// landRecoverWait is how long a restart waits for the git of a move to let go of the index.
	landRecoverWait = 2 * time.Minute
)

// awaitGit waits for the git of a write that a restart cut off, which outlives the hub and holds
// lock while it writes. running says whether it still does.
func awaitGit(lock string) (running func() bool) {
	running = func() bool { _, err := os.Lstat(lock); return err == nil }
	for deadline := time.Now().Add(landRecoverWait); running() && time.Now().Before(deadline); {
		time.Sleep(landRetryDelay)
	}
	return running
}

// readTree takes the index env names, and the folder's files, from one commit to another.
func readTree(ctx context.Context, folder string, env []string, from, to string) error {
	return moveGit(ctx, folder, env, "read-tree", "-m", "-u", "--no-recurse-submodules", from, to)
}

// failedWrite looks at what a readTree from before to after that failed with cause left. A refusal
// comes before git writes anything; another failure may not. partial says something may have been
// written, and err then holds why it could not be told too.
func failedWrite(ctx context.Context, folder, before, after string, paths []string, cause error) (written []string, partial bool, err error) {
	written, _, readErr := sortWritten(ctx, folder, before, after, paths, gitKilled(cause))
	return written, readErr != nil || len(written) > 0, errors.Join(cause, readErr)
}

// gitKilled reports whether git was cut off, which may leave a file half written. A refusal is an
// exit of its own.
func gitKilled(err error) bool { return gitExitCode(err) != 128 }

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
		} else if info := fileAt(root, path); info != nil && !info.IsDir() {
			differ = append(differ, path)
		}
	}
	return differ, nil
}

// fileAt is what the folder has at path, nil for nothing. What lies behind a link is not at path.
func fileAt(root, path string) fs.FileInfo {
	for i := range len(path) {
		if path[i] != '/' {
			continue
		}
		if info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(path[:i]))); err != nil || !info.IsDir() {
			return nil
		}
	}
	info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(path)))
	if err != nil {
		return nil
	}
	return info
}

// sortWritten sorts the paths that a write from before to after was to change: each is as before, as
// after, or neither. written are those a write reached: as after, or removed on the way to it, since
// git unlinks a file before it writes it. After a git that was killed, every path that is not as
// before counts. Anything else is the user's. behind are those not yet as after.
func sortWritten(ctx context.Context, root, before, after string, paths []string, killed bool) (written, behind []string, err error) {
	old, err := folderDiffers(ctx, root, before, paths)
	if err != nil {
		return nil, nil, err
	}
	behind, err = folderDiffers(ctx, root, after, paths)
	if err != nil {
		return nil, nil, err
	}
	stays, err := pathsIn(ctx, root, after, paths)
	if err != nil {
		return nil, nil, err
	}
	stays, err = pathsIn(ctx, root, before, stays)
	if err != nil {
		return nil, nil, err
	}
	for _, path := range old {
		if killed || !slices.Contains(behind, path) || slices.Contains(stays, path) && fileAt(root, path) == nil {
			written = append(written, path)
		}
	}
	return written, behind, nil
}

// quoteShell quotes a word for the shell of the hub's machine, where the commands of a half written
// folder are run.
func quoteShell(word string) string {
	if runtime.GOOS == "windows" {
		return `"` + word + `"`
	}
	return shellQuote(word)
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

// landedOn reports whether the branch holds commit, with time of its own.
func landedOn(root, branch, commit string) (on bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), landCleanupLimit)
	defer cancel()
	return containsLanding(ctx, root, branch, commit)
}

func namedPaths(paths []string) string {
	named := paths[:min(len(paths), maxNamedWarnings)]
	text := strings.Join(named, ", ")
	if more := len(paths) - len(named); more > 0 {
		text += fmt.Sprintf(" and %d more", more)
	}
	return text
}
