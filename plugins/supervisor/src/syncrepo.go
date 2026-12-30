package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

type repoSnapshot struct {
	Root      string // top level of the worktree cwd is in
	CommonDir string // absolute git common dir
	Subdir    string // cwd relative to Root, slash-separated, "" at the top
	Branch    string // short branch name, "" when HEAD is detached
	Head      string // "" before the first commit
	Base      string // the snapshot commit
	Warnings  []string

	jobID string
	// known are commits the host already holds besides what a remote has: they are not scanned or
	// measured again.
	known   []string
	objects string   // temporary folder of the snapshot's new objects, "" once moved or discarded
	env     []string // lets git read them
}

const (
	syncRefPrefix     = "refs/omp-supervisor/"
	maxSyncBranches   = 100
	maxNamedWarnings  = 10
	maxGitStderrBytes = 2048
)

// Variables that would point git at another repository, index or object store
// than the one the caller's directory belongs to.
var gitLocalEnv = map[string]bool{
	"GIT_ALTERNATE_OBJECT_DIRECTORIES": true,
	"GIT_ATTR_SOURCE":                  true,
	"GIT_COMMON_DIR":                   true,
	"GIT_CONFIG":                       true,
	"GIT_CONFIG_COUNT":                 true,
	"GIT_CONFIG_PARAMETERS":            true,
	"GIT_DIR":                          true,
	"GIT_GLOB_PATHSPECS":               true,
	"GIT_GRAFT_FILE":                   true,
	"GIT_ICASE_PATHSPECS":              true,
	"GIT_IMPLICIT_WORK_TREE":           true,
	"GIT_INDEX_FILE":                   true,
	"GIT_LITERAL_PATHSPECS":            true,
	"GIT_NAMESPACE":                    true,
	"GIT_NOGLOB_PATHSPECS":             true,
	"GIT_NO_REPLACE_OBJECTS":           true,
	"GIT_OBJECT_DIRECTORY":             true,
	"GIT_PREFIX":                       true,
	"GIT_QUARANTINE_PATH":              true,
	"GIT_REPLACE_REF_BASE":             true,
	"GIT_SHALLOW_FILE":                 true,
	"GIT_WORK_TREE":                    true,
}

type gitError struct {
	command string
	stderr  string
	err     error
}

func (e *gitError) Error() string {
	if e.stderr == "" {
		return fmt.Sprintf("git %s: %v", e.command, e.err)
	}
	return fmt.Sprintf("git %s: %v: %s", e.command, e.err, e.stderr)
}

func (e *gitError) Unwrap() error { return e.err }

func gitExitCode(err error) int {
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode()
	}
	return -1
}

// gitEnv is this process's environment without what would point git elsewhere, and without drop.
func gitEnv(drop ...string) []string {
	var env []string
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); !gitLocalEnv[name] && !slices.Contains(drop, name) {
			env = append(env, kv)
		}
	}
	return env
}

func runGit(ctx context.Context, dir string, env []string, stdin io.Reader, stdout io.Writer, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", append([]string{
		"-c", "core.hooksPath=" + os.DevNull,
		"-c", "core.fsmonitor=false",
		"-c", "core.splitIndex=false",
		"-c", "gc.auto=0",
		"-c", "maintenance.auto=false",
	}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(gitEnv(), "LC_ALL=C", "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0")
	cmd.Env = append(cmd.Env, env...)
	stderr := &tailBuffer{max: maxGitStderrBytes}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
	// A killed git can leave a child holding the output pipes open.
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		command := args[0]
		if strings.HasPrefix(command, "-") && len(args) > 1 {
			command = args[1]
		}
		return &gitError{command: command, stderr: strings.TrimSpace(stderr.String()), err: err}
	}
	return nil
}

// gitOutput strips only the final newline: paths may end in spaces.
func gitOutput(ctx context.Context, dir string, env []string, args ...string) (string, error) {
	var out strings.Builder
	err := runGit(ctx, dir, env, nil, &out, args...)
	return strings.TrimSuffix(out.String(), "\n"), err
}

// gitCommit resolves rev to a commit id, or "" when it names none.
func gitCommit(ctx context.Context, root, rev string) (string, error) {
	id, err := gitOutput(ctx, root, nil, "rev-parse", "-q", "--verify", rev+"^{commit}")
	if gitExitCode(err) == 1 {
		return "", nil
	}
	return id, err
}

// unheldCommit returns the first of ids that no ref of the repository reaches.
func unheldCommit(ctx context.Context, root string, ids []string) (string, error) {
	for _, id := range ids {
		if !isObjectID(id) {
			return id, nil
		}
		have, err := gitCommit(ctx, root, id)
		if err != nil {
			return "", err
		}
		if have == "" {
			return id, nil
		}
		ref, err := gitOutput(ctx, root, nil, "for-each-ref", "--count=1", "--format=%(refname)", "--contains="+id)
		if err != nil {
			return "", err
		}
		if ref == "" {
			return id, nil
		}
	}
	return "", nil
}

// repoCommonDir returns the git common dir of the checkout cwd is in, and refuses a folder a
// snapshot cannot be taken of.
func repoCommonDir(ctx context.Context, cwd string) (string, error) {
	if info, err := os.Stat(cwd); err != nil {
		return "", fmt.Errorf("cannot sync from %q: %w", cwd, err)
	} else if !info.IsDir() {
		return "", fmt.Errorf("cannot sync from %q: it is not a directory", cwd)
	}
	kind, err := gitOutput(ctx, cwd, nil, "rev-parse", "--is-bare-repository", "--is-inside-work-tree")
	if err != nil {
		return "", fmt.Errorf("cannot sync from %q: it must be inside a git repository: %w", cwd, err)
	}
	switch kind {
	case "false\ntrue":
	case "true\nfalse":
		return "", fmt.Errorf("cannot sync from %q: it is a bare repository; use a worktree of it", cwd)
	default:
		return "", fmt.Errorf("cannot sync from %q: it is not inside a working tree; use a directory of the checkout", cwd)
	}

	return gitOutput(ctx, cwd, nil, "rev-parse", "--path-format=absolute", "--git-common-dir")
}

// takeSnapshot commits the files of the checkout cwd is in without changing the repository: new
// objects go to a temporary folder until keep, and no ref is written before it.
func takeSnapshot(ctx context.Context, cwd, jobID string, fromCommit bool) (_ *repoSnapshot, err error) {
	commonDir, err := repoCommonDir(ctx, cwd)
	if err != nil {
		return nil, err
	}

	shallow, err := gitOutput(ctx, cwd, nil, "rev-parse", "--is-shallow-repository")
	if err != nil {
		return nil, err
	}
	if shallow == "true" {
		return nil, fmt.Errorf("cannot sync from %q: this repo is a shallow clone, whose history cannot be copied; run `git fetch --unshallow` first", cwd)
	}

	snap := &repoSnapshot{CommonDir: commonDir, jobID: jobID}
	defer func() {
		if err != nil {
			snap.discard()
		}
	}()
	if snap.Root, err = gitOutput(ctx, cwd, nil, "rev-parse", "--show-toplevel"); err != nil {
		return nil, err
	}
	prefix, err := gitOutput(ctx, cwd, nil, "rev-parse", "--show-prefix")
	if err != nil {
		return nil, err
	}
	snap.Subdir = strings.TrimSuffix(prefix, "/")
	ref, err := gitOutput(ctx, snap.Root, nil, "symbolic-ref", "-q", "HEAD")
	if err != nil && gitExitCode(err) != 1 {
		return nil, err
	}
	snap.Branch = strings.TrimPrefix(ref, "refs/heads/")
	if snap.Head, err = gitCommit(ctx, snap.Root, "HEAD"); err != nil {
		return nil, err
	}

	var indexEnv []string
	if fromCommit {
		if snap.Head == "" {
			return nil, errors.New("cannot sync from a commit: the repository has none yet; commit first or sync the working tree")
		}
		snap.Base = snap.Head
	} else {
		if err := refuseUnfinished(ctx, snap.Root); err != nil {
			return nil, err
		}
		tmp, err := os.MkdirTemp("", "omp-sync-index-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(tmp)
		index := filepath.Join(tmp, "index")
		if err := copyIndex(ctx, snap.Root, index); err != nil {
			return nil, err
		}
		if err := snap.openObjects(ctx); err != nil {
			return nil, err
		}
		indexEnv = append([]string{"GIT_INDEX_FILE=" + index}, snap.env...)
		if snap.Base, err = commitWorktree(ctx, snap.Root, jobID, snap.Head, indexEnv); err != nil {
			return nil, fmt.Errorf("snapshot of %q failed: %w", snap.Root, err)
		}
	}

	if !fromCommit {
		if snap.Warnings, err = submoduleWarnings(ctx, snap.Root, indexEnv); err != nil {
			return nil, err
		}
	}
	lfs, err := gitOutput(ctx, snap.Root, indexEnv, "ls-files", "-z", "--", ":(attr:filter=lfs)")
	if err != nil {
		return nil, err
	}
	if lfs != "" {
		paths := strings.Split(strings.TrimSuffix(lfs, "\x00"), "\x00")
		for i, path := range paths {
			paths[i] = strconv.Quote(clipText(path, 200))
		}
		snap.Warnings = append(snap.Warnings, "Git LFS content is not carried: these files arrive as pointers: "+namedPaths(paths))
	}

	return snap, nil
}

const (
	snapshotObjectsPrefix = "omp-supervisor-snapshot-"
	snapshotOwnerFile     = "hub.pid"
)

// openObjects makes the snapshot's object folder inside the repository's own, so that moving an
// object in is a rename, and removes what hubs that were killed left there.
func (s *repoSnapshot) openObjects(ctx context.Context) error {
	objects, err := gitOutput(ctx, s.Root, nil, "rev-parse", "--path-format=absolute", "--git-path", "objects")
	if err != nil {
		return err
	}
	dropLeftObjects(objects)
	if s.objects, err = os.MkdirTemp(objects, snapshotObjectsPrefix); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(s.objects, snapshotOwnerFile), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		return err
	}
	alternate := objects
	// git splits the list at the path separator unless an entry is quoted.
	if strings.ContainsRune(alternate, os.PathListSeparator) || strings.HasPrefix(alternate, `"`) {
		alternate = `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(alternate) + `"`
	}
	s.env = []string{"GIT_OBJECT_DIRECTORY=" + s.objects, "GIT_ALTERNATE_OBJECT_DIRECTORIES=" + alternate}
	return nil
}

func dropLeftObjects(objects string) {
	found, _ := os.ReadDir(objects)
	for _, entry := range found {
		if !strings.HasPrefix(entry.Name(), snapshotObjectsPrefix) {
			continue
		}
		dir := filepath.Join(objects, entry.Name())
		owner, err := os.ReadFile(filepath.Join(dir, snapshotOwnerFile))
		if err == nil && len(owner) > 0 {
			if pid, err := strconv.Atoi(string(owner)); err != nil || isProcessAlive(pid) {
				continue
			}
		} else if info, err := entry.Info(); err != nil || time.Since(info.ModTime()) < time.Hour {
			// Another launch may be about to write its owner file.
			continue
		}
		_ = os.RemoveAll(dir)
	}
}

// keep moves the snapshot's objects into the repository and then writes the ref that names them.
func (s *repoSnapshot) keep(ctx context.Context) error {
	if s.objects != "" {
		if err := moveObjects(s.objects, filepath.Dir(s.objects)); err != nil {
			return fmt.Errorf("cannot keep the snapshot in %q: %w", s.Root, err)
		}
		s.discard()
		s.env = nil
	}
	_, err := gitOutput(ctx, s.Root, nil, "update-ref", jobRef(s.jobID, "base"), s.Base)
	return err
}

// discard removes the objects that were not kept.
func (s *repoSnapshot) discard() {
	if s.objects != "" {
		_ = os.RemoveAll(s.objects)
		s.objects = ""
	}
}

// moveObjects moves the loose objects and packs of one object folder into another, which may hold
// some of them already. A pack's index goes last, since git reads a pack as soon as it has one.
func moveObjects(from, to string) error {
	mode := os.FileMode(0o777)
	if info, err := os.Stat(to); err == nil {
		mode = info.Mode() & (os.ModePerm | os.ModeSetgid)
	}
	dirs, err := os.ReadDir(from)
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		name := dir.Name()
		if !dir.IsDir() || name != "pack" && (len(name) != 2 || strings.Trim(name, "0123456789abcdef") != "") {
			continue
		}
		files, err := os.ReadDir(filepath.Join(from, name))
		if err != nil {
			return err
		}
		slices.SortStableFunc(files, func(a, b os.DirEntry) int {
			return cmp.Compare(boolInt(strings.HasSuffix(a.Name(), ".idx")), boolInt(strings.HasSuffix(b.Name(), ".idx")))
		})
		target := filepath.Join(to, name)
		if err := os.Mkdir(target, 0o777); err == nil {
			// As the repository's own, so that the users who share it can add objects there.
			if err := os.Chmod(target, mode); err != nil {
				return err
			}
		} else if !errors.Is(err, fs.ErrExist) {
			return err
		}
		for _, file := range files {
			if strings.HasPrefix(file.Name(), "tmp_") {
				continue
			}
			dst := filepath.Join(target, file.Name())
			if _, err := os.Lstat(dst); err == nil {
				continue
			}
			if err := os.Rename(filepath.Join(from, name, file.Name()), dst); err != nil {
				if _, there := os.Lstat(dst); there != nil {
					return err
				}
			}
		}
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

type anyOutput bool

func (a *anyOutput) Write(p []byte) (int, error) {
	*a = *a || len(p) > 0
	return len(p), nil
}

func refuseUnfinished(ctx context.Context, root string) error {
	state, unmerged, err := unfinished(ctx, root)
	if unmerged {
		state = "the index has unresolved conflicts"
	} else if state != "" {
		state += " is in progress"
	}
	if err != nil || state == "" {
		return err
	}
	return errors.New("cannot snapshot: " + state + `; finish or abort it, or sync with from: "commit"`)
}

// unfinished says what is left half done in a worktree: the operation that is under way, "" for
// none, and whether the index has conflicts.
func unfinished(ctx context.Context, worktree string) (operation string, unmerged bool, err error) {
	gitDir, err := gitOutput(ctx, worktree, nil, "rev-parse", "--path-format=absolute", "--git-dir")
	if err != nil {
		return "", false, err
	}
	for _, state := range []struct{ path, name string }{
		{"MERGE_HEAD", "a merge"},
		{"rebase-merge", "a rebase"},
		{"rebase-apply", "a rebase or am"},
		{"CHERRY_PICK_HEAD", "a cherry-pick"},
		{"REVERT_HEAD", "a revert"},
		{"sequencer", "a cherry-pick or revert of several commits"},
	} {
		if _, err := os.Lstat(filepath.Join(gitDir, state.path)); err == nil {
			operation = state.name
			break
		} else if !errors.Is(err, fs.ErrNotExist) {
			return "", false, err
		}
	}
	var listed anyOutput
	err = runGit(ctx, worktree, nil, nil, &listed, "ls-files", "-u", "-z")
	return operation, bool(listed), err
}

// copyIndex keeps the index's modification time: git compares it with file
// times to find changes made in the same instant the index was written.
func copyIndex(ctx context.Context, root, dst string) error {
	src, err := gitOutput(ctx, root, nil, "rev-parse", "--path-format=absolute", "--git-path", "index")
	if err != nil {
		return err
	}
	in, err := os.Open(src)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err := errors.Join(err, out.Close()); err != nil {
		return err
	}
	return os.Chtimes(dst, info.ModTime(), info.ModTime())
}

func commitWorktree(ctx context.Context, root, jobID, head string, indexEnv []string) (string, error) {
	if _, err := gitOutput(ctx, root, indexEnv, "add", "-A"); err != nil {
		return "", err
	}
	tree, err := gitOutput(ctx, root, indexEnv, "write-tree")
	if err != nil {
		return "", err
	}
	var parents []string
	if head != "" {
		headTree, err := gitOutput(ctx, root, nil, "rev-parse", head+"^{tree}")
		if err != nil {
			return "", err
		}
		if tree == headTree {
			return head, nil
		}
		parents = []string{head}
	}
	return hubCommit(ctx, root, "", "omp-supervisor snapshot "+jobID, tree, indexEnv, parents...)
}

// jobRef names a private ref of a job, or of one of its stems such as its check: "base", "setup",
// "merged", "result", "delivered" or "extra/N"; "" is the prefix of them all.
func jobRef(jobID, name string) string { return syncRefPrefix + jobID + "/" + name }

// hubCommit commits tree in the hub's own name and points ref at it, where ref is not "".
func hubCommit(ctx context.Context, root, ref, message, tree string, env []string, parents ...string) (string, error) {
	args := []string{"commit-tree", "--no-gpg-sign", "-m", message}
	for _, parent := range parents {
		args = append(args, "-p", parent)
	}
	commit, err := gitOutput(ctx, root, append([]string{
		"GIT_AUTHOR_NAME=omp-supervisor", "GIT_AUTHOR_EMAIL=omp-supervisor@localhost",
		"GIT_COMMITTER_NAME=omp-supervisor", "GIT_COMMITTER_EMAIL=omp-supervisor@localhost",
	}, env...), append(args, tree)...)
	if err == nil && ref != "" {
		_, err = gitOutput(ctx, root, nil, "update-ref", ref, commit)
	}
	return commit, err
}

// submoduleWarnings names submodules with changes a gitlink cannot carry, and
// untracked nested repositories, which the snapshot records as gitlinks too.
func submoduleWarnings(ctx context.Context, root string, indexEnv []string) ([]string, error) {
	staged, err := gitOutput(ctx, root, indexEnv, "ls-files", "-s", "-z")
	if err != nil {
		return nil, err
	}
	var links []string
	for _, entry := range strings.Split(staged, "\x00") {
		if meta, path, ok := strings.Cut(entry, "\t"); ok && strings.HasPrefix(meta, "160000 ") {
			links = append(links, path)
		}
	}
	if len(links) == 0 {
		return nil, nil
	}
	status, err := gitOutput(ctx, root, nil, append([]string{
		"--literal-pathspecs", "status", "--porcelain=v2", "-z", "--no-renames",
		"--untracked-files=normal", "--ignore-submodules=none", "--",
	}, links...)...)
	if err != nil {
		return nil, err
	}
	var warnings []string
	more := 0
	for _, entry := range strings.Split(status, "\x00") {
		var format, path string
		if rest, ok := strings.CutPrefix(entry, "? "); ok {
			format, path = "nested repository %q is not carried: only a pointer to its commit is sent", strings.TrimSuffix(rest, "/")
		} else if fields := strings.SplitN(entry, " ", 9); len(fields) == 9 && fields[0] == "1" && strings.HasPrefix(fields[2], "S") && fields[2] != "S..." {
			format, path = "submodule %q has changes that are not carried: only a pointer to its commit is sent", fields[8]
		} else {
			continue
		}
		if len(warnings) == maxNamedWarnings {
			more++
			continue
		}
		warnings = append(warnings, fmt.Sprintf(format, clipText(path, 200)))
	}
	if more > 0 {
		warnings = append(warnings, fmt.Sprintf("%d more submodules or nested repositories are not carried", more))
	}
	return warnings, nil
}

func isObjectID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	return strings.Trim(s, "0123456789abcdef") == ""
}

// localCommits returns the ids in have that name commits of this repository.
func localCommits(ctx context.Context, root string, have []string) ([]string, error) {
	var in strings.Builder
	for _, id := range have {
		if isObjectID(id) {
			in.WriteString(id + "\n")
		}
	}
	if in.Len() == 0 {
		return nil, nil
	}
	var out strings.Builder
	if err := runGit(ctx, root, nil, strings.NewReader(in.String()), &out, "cat-file", "--batch-check"); err != nil {
		return nil, err
	}
	var local []string
	for _, line := range strings.Split(out.String(), "\n") {
		if fields := strings.Fields(line); len(fields) == 3 && fields[1] == "commit" {
			local = append(local, fields[0])
		}
	}
	return local, nil
}

func excludeRevs(ids []string) string {
	var b strings.Builder
	for _, id := range ids {
		b.WriteString("^" + id + "\n")
	}
	return b.String()
}

func bundleNeeded(ctx context.Context, root, base string, have []string) (bool, error) {
	if slices.Contains(have, base) {
		return false, nil
	}
	local, err := localCommits(ctx, root, have)
	if err != nil || len(local) == 0 {
		return err == nil, err
	}
	var out anyOutput
	err = runGit(ctx, root, nil, strings.NewReader(base+"\n"+excludeRevs(local)), &out, "rev-list", "--max-count=1", "--stdin")
	return bool(out), err
}

type errWriter struct {
	w   io.Writer
	err error
}

func (e *errWriter) Write(p []byte) (int, error) {
	n, err := e.w.Write(p)
	if err != nil {
		e.err = err
	}
	return n, err
}

func writeBundle(ctx context.Context, root, jobID, base string, have []string, w io.Writer) error {
	ref := jobRef(jobID, "base")
	if got, err := gitCommit(ctx, root, ref); err != nil {
		return err
	} else if got != base {
		return fmt.Errorf("snapshot ref %s no longer holds %s; launch the job again", ref, base)
	}
	local, err := localCommits(ctx, root, have)
	if err != nil {
		return err
	}
	out := &errWriter{w: w}
	err = runGit(ctx, root, nil, strings.NewReader(excludeRevs(local)), out, "bundle", "create", "-", ref, "--stdin")
	// git dies of a broken pipe when w fails; the cause is w's error.
	if out.err != nil {
		return out.err
	}
	return err
}

// fetchResult takes the result and the extra commits out of a host's bundle. commit is "" when the
// bundle brings no result, only extras; then there is no branch.
func fetchResult(ctx context.Context, root, jobID, commit string, extras []string, bundle io.Reader) (string, error) {
	if commit != "" && !isObjectID(commit) {
		return "", fmt.Errorf("the host reported %q as the result, which is not a commit id", clipText(commit, 80))
	}
	for _, extra := range extras {
		if !isObjectID(extra) {
			return "", fmt.Errorf("the host reported %q as an extra commit, which is not a commit id", clipText(extra, 80))
		}
	}
	file, err := os.CreateTemp("", "omp-sync-result-*.bundle")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	_, err = io.Copy(file, bundle)
	if err := errors.Join(err, file.Close()); err != nil {
		return "", fmt.Errorf("receive the result bundle: %w", err)
	}
	if _, err := gitOutput(ctx, root, nil, "bundle", "verify", "-q", file.Name()); err != nil {
		return "", fmt.Errorf("the result bundle cannot be applied to %q: %w", root, err)
	}
	heads, err := gitOutput(ctx, root, nil, "bundle", "list-heads", file.Name())
	if err != nil {
		return "", err
	}
	names := map[string]string{}
	for _, line := range strings.Split(heads, "\n") {
		if id, name, ok := strings.Cut(line, " "); ok {
			names[id] = name
		}
	}
	args := []string{"fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--no-recurse-submodules", "--no-prune", file.Name()}
	want := func(id, ref string) error {
		source, ok := names[id]
		if !ok {
			return fmt.Errorf("the result bundle does not hold the reported commit %s", id)
		}
		args = append(args, "+"+source+":"+jobRef(jobID, ref))
		return nil
	}
	if commit != "" {
		if err := want(commit, "result"); err != nil {
			return "", err
		}
	}
	for i, extra := range extras {
		if err := want(extra, "extra/"+strconv.Itoa(i+1)); err != nil {
			return "", err
		}
	}
	if commit == "" && len(extras) == 0 {
		return "", pruneExtras(ctx, root, jobID, 0)
	}
	if _, err := gitOutput(ctx, root, nil, args...); err != nil {
		return "", err
	}
	if err := pruneExtras(ctx, root, jobID, len(extras)); err != nil {
		return "", err
	}
	if commit == "" {
		return "", nil
	}
	ref := jobRef(jobID, "result")
	if got, err := gitCommit(ctx, root, ref); err != nil {
		return "", err
	} else if got != commit {
		return "", fmt.Errorf("%s holds %s after the fetch, not the reported commit %s", ref, got, commit)
	}
	return pointResultBranch(ctx, root, jobID, commit)
}

// pruneExtras removes the extra refs an earlier collection of the job left past the first keep.
func pruneExtras(ctx context.Context, root, jobID string, keep int) error {
	prefix := jobRef(jobID, "extra/")
	refs, err := gitOutput(ctx, root, nil, "for-each-ref", "--format=%(refname)", prefix)
	if err != nil {
		return err
	}
	var drop strings.Builder
	for _, ref := range strings.Fields(refs) {
		if n, err := strconv.Atoi(strings.TrimPrefix(ref, prefix)); err != nil || n > keep {
			fmt.Fprintf(&drop, "delete %s\n", ref)
		}
	}
	if drop.Len() == 0 {
		return nil
	}
	return runGit(ctx, root, nil, strings.NewReader(drop.String()), nil, "update-ref", "--stdin")
}

func setResult(ctx context.Context, root, jobID, commit string) (string, error) {
	if !isObjectID(commit) {
		return "", fmt.Errorf("the host reported %q as the result, which is not a commit id", clipText(commit, 80))
	}
	if _, err := gitOutput(ctx, root, nil, "update-ref", jobRef(jobID, "result"), commit); err != nil {
		return "", err
	}
	return pointResultBranch(ctx, root, jobID, commit)
}

// pointResultBranch never moves a branch that is checked out or holds commits
// the result does not build on; it takes the next free name instead.
func pointResultBranch(ctx context.Context, root, jobID, commit string) (string, error) {
	worktrees, err := gitOutput(ctx, root, nil, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return "", err
	}
	checkedOut := map[string]bool{}
	for _, field := range strings.Split(worktrees, "\x00") {
		if ref, ok := strings.CutPrefix(field, "branch "); ok {
			checkedOut[ref] = true
		}
	}
	// Set once a branch holds the commit, so that collecting it again is a
	// no-op even after the user has committed on top of that branch.
	deliveredRef := jobRef(jobID, "delivered")
	delivered, err := gitCommit(ctx, root, deliveredRef)
	if err != nil {
		return "", err
	}
	// A branch named supervisor, or one below a wanted name, keeps git from creating that name.
	prefix := "supervisor/"
	if blocking, err := gitCommit(ctx, root, "refs/heads/supervisor"); err != nil {
		return "", err
	} else if blocking != "" {
		prefix = "supervisor-"
	}
	for i := 1; i <= maxSyncBranches; i++ {
		branch := prefix + jobID
		if i > 1 {
			branch = fmt.Sprintf("%s-%d", branch, i)
		}
		ref := "refs/heads/" + branch
		old, err := gitCommit(ctx, root, ref)
		if err != nil {
			return "", err
		}
		below, err := gitOutput(ctx, root, nil, "for-each-ref", "--count=1", "--format=x", ref+"/")
		if err != nil {
			return "", err
		}
		if below != "" {
			continue
		}
		if old != commit {
			if old != "" && delivered == commit {
				if ok, err := isAncestor(ctx, root, commit, old); err != nil {
					return "", err
				} else if ok {
					return branch, nil
				}
			}
			if checkedOut[ref] {
				continue
			}
			if old != "" {
				if ok, err := isAncestor(ctx, root, old, commit); err != nil {
					return "", err
				} else if !ok {
					continue
				}
			}
			// The old value makes git refuse if the branch moved meanwhile.
			if _, err := gitOutput(ctx, root, nil, "update-ref", ref, commit, old); err != nil {
				return "", err
			}
		}
		if _, err := gitOutput(ctx, root, nil, "update-ref", deliveredRef, commit); err != nil {
			return "", err
		}
		return branch, nil
	}
	return "", fmt.Errorf("%s%s and %d numbered branches are taken; delete some and collect again", prefix, jobID, maxSyncBranches-1)
}

func isAncestor(ctx context.Context, root, ancestor, commit string) (bool, error) {
	_, err := gitOutput(ctx, root, nil, "merge-base", "--is-ancestor", ancestor, commit)
	if gitExitCode(err) == 1 {
		return false, nil
	}
	return err == nil, err
}

// hasAncestor reports whether the repository has ancestor and commit descends from it.
func hasAncestor(ctx context.Context, root, ancestor, commit string) (bool, error) {
	have, err := gitCommit(ctx, root, ancestor)
	if err != nil || have == "" {
		return false, err
	}
	return isAncestor(ctx, root, ancestor, commit)
}

func dropSnapshot(ctx context.Context, root, jobID string) error {
	refs, err := gitOutput(ctx, root, nil, "for-each-ref", "--format=delete %(refname)", jobRef(jobID, ""))
	if err != nil || refs == "" {
		return err
	}
	return runGit(ctx, root, nil, strings.NewReader(refs+"\n"), nil, "update-ref", "--stdin")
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

func namedPaths(paths []string) string {
	named := paths[:min(len(paths), maxNamedWarnings)]
	text := strings.Join(named, ", ")
	if more := len(paths) - len(named); more > 0 {
		text += fmt.Sprintf(" and %d more", more)
	}
	return text
}
