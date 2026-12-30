package main

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func readRepoFile(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func removeRepoFile(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(dir, filepath.FromSlash(name))); err != nil {
		t.Fatal(err)
	}
}

// jobResult commits what change does on top of base, without touching repo's folder.
func jobResult(t *testing.T, repo, base string, change func(dir string)) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "job")
	syncRepoGit(t, repo, "worktree", "add", "-q", "--detach", dir, base)
	change(dir)
	result := commitAll(t, dir, "job")
	syncRepoGit(t, repo, "worktree", "remove", "--force", dir)
	return result
}

func edit(t *testing.T, files map[string]string) func(string) {
	return func(dir string) {
		for name, content := range files {
			writeRepoFile(t, dir, name, content)
		}
	}
}

func mustMerge(t *testing.T, repo, frameBase, tip, result string) string {
	t.Helper()
	tree, conflicts, err := mergeFrame(context.Background(), repo, frameBase, tip, result)
	if err != nil || len(conflicts) != 0 {
		t.Fatalf("merge: %v %v", conflicts, err)
	}
	return tree
}

func mustTarget(t *testing.T, repo, branch string) *target {
	t.Helper()
	at, err := landTarget(context.Background(), repo, branch)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func landOpts(t *testing.T, at *target, tree string) landOptions {
	t.Helper()
	return landOptions{Root: at.Root, Parent: at.Tip, Tree: tree, Title: "a title", JobID: "job1", Dir: filepath.Join(t.TempDir(), "landings"), Verified: true}
}

// noLeftovers fails when a landing left a worktree or a folder behind.
func noLeftovers(t *testing.T, repo, dir string, worktrees int) {
	t.Helper()
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Errorf("landing folder holds %v, %v", left, err)
	}
	if got := strings.Count(syncRepoGit(t, repo, "worktree", "list", "--porcelain")+"\n", "worktree "); got != worktrees {
		t.Errorf("repo has %d worktrees, want %d", got, worktrees)
	}
}

// landing puts a job's change of one file on main of a fresh repo, ready to commit.
func landing(t *testing.T) (string, *target, landOptions) {
	t.Helper()
	repo := newTestRepo(t)
	base := syncRepoGit(t, repo, "rev-parse", "HEAD")
	result := jobResult(t, repo, base, edit(t, map[string]string{"job": "done\n"}))
	at := mustTarget(t, repo, "main")
	return repo, at, landOpts(t, at, mustMerge(t, repo, base, at.Tip, result))
}

func writeScript(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func repoHook(t *testing.T, repo, name, body string) {
	t.Helper()
	writeScript(t, filepath.Join(repo, ".git", "hooks", name), body)
}

func TestLandingCommitsOnlyTheJobsChange(t *testing.T) {
	repo := newTestRepo(t)
	writeRepoFile(t, repo, "shared", "1\n2\n3\n4\n5\n6\n7\n8\n")
	for name, content := range map[string]string{"gone": "gone\n", "old": "a file that is renamed\n", "run.sh": "#!/bin/sh\n", "mine": "v1\n", "index-only": "v1\n"} {
		writeRepoFile(t, repo, name, content)
	}
	commitAll(t, repo, "two")
	writeRepoFile(t, repo, "shared", "1 user\n2\n3\n4\n5\n6\n7\n8\n")
	writeRepoFile(t, repo, "mine", "v2\n")
	writeRepoFile(t, repo, "index-only", "staged\n")
	syncRepoGit(t, repo, "add", "index-only")
	writeRepoFile(t, repo, "notes", "untracked\n")
	snap := mustSnapshot(t, repo, "job1", false)
	result := jobResult(t, repo, snap.Base, func(dir string) {
		writeRepoFile(t, dir, "shared", "1 user\n2\n3\n4\n5\n6\n7\n8 job\n")
		writeRepoFile(t, dir, "bin", "\x00\x01\xff job")
		removeRepoFile(t, dir, "gone")
		syncRepoGit(t, dir, "mv", "old", "new")
		syncRepoGit(t, dir, "add", "-A")
		syncRepoGit(t, dir, "update-index", "--chmod=+x", "run.sh")
		if err := os.Chmod(filepath.Join(dir, "run.sh"), 0o755); err != nil {
			t.Fatal(err)
		}
	})
	// The user's line of "shared" must not come with the job's; drop it from the
	// folder so that the landing is not in its way.
	syncRepoGit(t, repo, "checkout", "-q", "--", "shared")

	at := mustTarget(t, repo, "main")
	tree := mustMerge(t, repo, snap.Base, at.Tip, result)
	opts := landOpts(t, at, tree)
	opts.Title = "-m \"$(x)\" 'é' `y`\n\tSupervisor-Job: forged\x00 # z"
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	noLeftovers(t, repo, opts.Dir, 1)
	if got := syncRepoGit(t, repo, "rev-parse", "main"); got != at.Tip {
		t.Fatalf("commitLanding moved main to %s", got)
	}
	if err := moveBranch(context.Background(), at, commit); err != nil {
		t.Fatal(err)
	}

	changes := syncRepoGit(t, repo, "diff-tree", "-r", "--no-renames", "--name-status", at.Tip, "main")
	if want := "A\tbin\nD\tgone\nA\tnew\nD\told\nM\trun.sh\nM\tshared"; changes != want {
		t.Errorf("landed changes:\n%s\nwant:\n%s", changes, want)
	}
	if got := syncRepoGit(t, repo, "show", "main:shared"); got != "1\n2\n3\n4\n5\n6\n7\n8 job" {
		t.Errorf("shared landed as %q", got)
	}
	if got := syncRepoGit(t, repo, "ls-tree", "main", "run.sh"); !strings.HasPrefix(got, "100755 ") {
		t.Errorf("run.sh = %q", got)
	}
	if got := readRepoFile(t, repo, "bin"); got != "\x00\x01\xff job" {
		t.Errorf("bin = %q", got)
	}
	if got := syncRepoGit(t, repo, "status", "--porcelain", "--untracked-files=all"); got != "M  index-only\n M mine\n?? notes" {
		t.Errorf("status = %q", got)
	}
	if readRepoFile(t, repo, "mine") != "v2\n" || syncRepoGit(t, repo, "show", ":index-only") != "staged" || readRepoFile(t, repo, "notes") != "untracked\n" {
		t.Error("the user's work changed")
	}
	message := syncRepoGit(t, repo, "log", "-1", "--format=%B", "main")
	if want := "-m \"$(x)\" 'é' `y`  Supervisor-Job: forged  # z\n\nSupervisor-Job: job1\nChecks: passed\n"; message != want {
		t.Errorf("message = %q, want %q", message, want)
	}
	if got := syncRepoGit(t, repo, "log", "-1", "--format=%P %ae %ce", "main"); got != at.Tip+" test@localhost test@localhost" {
		t.Errorf("parent and identity = %q", got)
	}
}

func TestLandingMergeConflicts(t *testing.T) {
	repo := newTestRepo(t)
	writeRepoFile(t, repo, "both", "base\n")
	writeRepoFile(t, repo, "edited then deleted", "base\n")
	base := commitAll(t, repo, "two")
	result := jobResult(t, repo, base, func(dir string) {
		writeRepoFile(t, dir, "both", "job\n")
		removeRepoFile(t, dir, "edited then deleted")
	})
	writeRepoFile(t, repo, "both", "user\n")
	writeRepoFile(t, repo, "edited then deleted", "user\n")
	tip := commitAll(t, repo, "three")

	tree, conflicts, err := mergeFrame(context.Background(), repo, base, tip, result)
	if err != nil {
		t.Fatal(err)
	}
	if len(conflicts) != 2 || conflicts[0].Path != "both" || conflicts[1].Path != "edited then deleted" {
		t.Fatalf("conflicts = %+v", conflicts)
	}
	if conflicts[0].Kind != "CONFLICT (contents)" || conflicts[1].Kind != "CONFLICT (modify/delete)" || !strings.Contains(conflicts[1].Message, "deleted in") {
		t.Errorf("kinds and messages = %+v", conflicts)
	}
	if got := syncRepoGit(t, repo, "show", tree+":both"); !strings.Contains(got, "<<<<<<<") || !strings.Contains(got, "job") || !strings.Contains(got, "user") {
		t.Errorf("conflicted file = %q", got)
	}
	if _, _, err := mergeFrame(context.Background(), repo, base, tip, strings.Repeat("0", 40)); err == nil {
		t.Error("merging a missing commit succeeded")
	}
}

func TestLandingOnABranchTheUserIsNotOn(t *testing.T) {
	repo, at, opts := landing(t)
	syncRepoGit(t, repo, "switch", "-qc", "other")
	writeRepoFile(t, repo, "README", "other\n")
	syncRepoGit(t, repo, "add", "README")
	before := syncRepoGit(t, repo, "status", "--porcelain=v2", "--branch")
	at = mustTarget(t, repo, "main")
	if at.Worktree != "" {
		t.Fatalf("worktree = %q", at.Worktree)
	}
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := containsLanding(context.Background(), repo, "main", commit); err != nil || ok {
		t.Errorf("before the move: %v %v", ok, err)
	}
	if err := moveBranch(context.Background(), at, commit); err != nil {
		t.Fatal(err)
	}
	if got := syncRepoGit(t, repo, "rev-parse", "main"); got != commit {
		t.Errorf("main = %s, want %s", got, commit)
	}
	if got := syncRepoGit(t, repo, "status", "--porcelain=v2", "--branch"); got != before {
		t.Errorf("the current folder changed: %q, was %q", got, before)
	}
	if ok, err := containsLanding(context.Background(), repo, "main", commit); err != nil || !ok {
		t.Errorf("after the move: %v %v", ok, err)
	}
	for _, gone := range [][2]string{{"deleted", commit}, {"main", strings.Repeat("1", 40)}} {
		if ok, err := containsLanding(context.Background(), repo, gone[0], gone[1]); err != nil || ok {
			t.Errorf("containsLanding(%v) = %v %v", gone, ok, err)
		}
	}
}

func TestLandingInALinkedWorktree(t *testing.T) {
	repo, _, opts := landing(t)
	syncRepoGit(t, repo, "switch", "-qc", "other")
	linked := filepath.Join(t.TempDir(), "linked tree")
	syncRepoGit(t, repo, "worktree", "add", "-q", linked, "main")
	linked, err := filepath.EvalSymlinks(linked)
	if err != nil {
		t.Fatal(err)
	}
	at := mustTarget(t, repo, "main")
	if at.Worktree != linked {
		t.Fatalf("worktree = %q, want %q", at.Worktree, linked)
	}
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := moveBranch(context.Background(), at, commit); err != nil {
		t.Fatal(err)
	}
	if got := readRepoFile(t, linked, "job"); got != "done\n" {
		t.Errorf("job = %q", got)
	}
	if got := syncRepoGit(t, linked, "status", "--porcelain"); got != "" {
		t.Errorf("linked worktree status = %q", got)
	}

	removeRepoFile(t, linked, ".")
	if _, err := landTarget(context.Background(), repo, "main"); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Errorf("with the worktree gone: %v", err)
	}
}

func TestLandTargetRefusals(t *testing.T) {
	ctx := context.Background()
	repo := newTestRepo(t)
	for branch, want := range map[string]string{"": "detached", "gone": "does not exist", "main~0": "does not exist"} {
		if _, err := landTarget(ctx, repo, branch); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("branch %q: %v", branch, err)
		}
	}
	syncRepoGit(t, repo, "switch", "-qc", "side")
	writeRepoFile(t, repo, "README", "side\n")
	commitAll(t, repo, "side")
	syncRepoGit(t, repo, "switch", "-q", "main")
	writeRepoFile(t, repo, "README", "main\n")
	commitAll(t, repo, "main")
	linked := filepath.Join(t.TempDir(), "linked")
	syncRepoGit(t, repo, "switch", "-qc", "parking")
	syncRepoGit(t, repo, "worktree", "add", "-q", linked, "main")

	for _, op := range []struct{ name, want string }{{"merge", "a merge"}, {"cherry-pick", "a cherry-pick"}, {"revert", "a revert"}, {"rebase", "a rebase"}} {
		arg := "side"
		if op.name == "revert" {
			syncRepoGit(t, linked, "reset", "-q", "--hard", "main")
			writeRepoFile(t, linked, "README", "again\n")
			commitAll(t, linked, "again")
			arg = "HEAD~1"
		}
		cmd := exec.Command("git", op.name, arg)
		cmd.Dir = linked
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("%s did not stop: %s", op.name, out)
		}
		if _, err := landTarget(ctx, repo, "main"); err == nil || !strings.Contains(err.Error(), op.want) {
			t.Errorf("during %s: %v", op.name, err)
		}
		syncRepoGit(t, linked, op.name, "--abort")
	}

	writeRepoFile(t, linked, "README", "stashed\n")
	syncRepoGit(t, linked, "stash", "-q")
	writeRepoFile(t, linked, "README", "committed\n")
	commitAll(t, linked, "committed")
	cmd := exec.Command("git", "stash", "pop", "-q")
	cmd.Dir = linked
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("stash pop did not conflict: %s", out)
	}
	if _, err := landTarget(ctx, repo, "main"); err == nil || !strings.Contains(err.Error(), "unresolved conflicts") {
		t.Errorf("with an unmerged index: %v", err)
	}
}

func TestDirtyOverlapNamesWhatALandingWouldLose(t *testing.T) {
	ctx := context.Background()
	repo := newTestRepo(t)
	writeRepoFile(t, repo, ".gitignore", "*.log\nbuild/\n")
	for _, name := range []string{"staged", "unstaged", "deleted", "uncached", "dir-to-file/kept", "clean-dir-to-file/kept", "other"} {
		writeRepoFile(t, repo, name, name+"\n")
	}
	base := commitAll(t, repo, "two")
	landed := []string{
		"staged", "unstaged", "deleted", "uncached", "untracked", "ignored.log", "build/out", "file-to-dir/new", "ignored-file.log/new",
		"untracked-dir", "ignored-dir", "dir-to-file", "clean-dir-to-file", "free",
	}
	result := jobResult(t, repo, base, func(dir string) {
		removeRepoFile(t, dir, "dir-to-file")
		removeRepoFile(t, dir, "clean-dir-to-file")
		for _, name := range landed {
			writeRepoFile(t, dir, name, "job\n")
		}
		syncRepoGit(t, dir, "add", "-f", "ignored.log", "build/out", "ignored-file.log/new")
	})

	writeRepoFile(t, repo, "staged", "user\n")
	syncRepoGit(t, repo, "add", "staged")
	writeRepoFile(t, repo, "staged", "staged\n")
	writeRepoFile(t, repo, "unstaged", "user\n")
	removeRepoFile(t, repo, "deleted")
	syncRepoGit(t, repo, "rm", "-q", "--cached", "uncached")
	for _, name := range []string{"untracked", "ignored.log", "build/out", "file-to-dir", "ignored-file.log", "untracked-dir/a", "ignored-dir/a.log", "dir-to-file/x.log"} {
		writeRepoFile(t, repo, name, "user "+name+"\n")
	}
	writeRepoFile(t, repo, "other", "user other\n")
	syncRepoGit(t, repo, "add", "other")
	writeRepoFile(t, repo, "README", "user readme\n")
	writeRepoFile(t, repo, "bystander.log", "user log\n")

	at := mustTarget(t, repo, "main")
	tree := mustMerge(t, repo, base, at.Tip, result)
	commit := syncRepoGit(t, repo, "commit-tree", tree, "-p", at.Tip, "-m", "land")
	changed, err := landChangedPaths(ctx, repo, at.Tip, commit)
	if err != nil {
		t.Fatal(err)
	}
	got, err := dirtyOverlap(ctx, at, changed)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"build/out", "deleted", "dir-to-file", "file-to-dir/new", "ignored-dir", "ignored-file.log/new", "ignored.log",
		"staged", "uncached", "unstaged", "untracked", "untracked-dir",
	}
	if !slices.Equal(got, want) {
		t.Errorf("overlap = %q\nwant %q", got, want)
	}

	before := repoState(t, repo)
	var blocked *landOverwriteError
	if err := moveBranch(ctx, at, commit); !errors.As(err, &blocked) || !slices.Equal(blocked.Paths, want) {
		t.Fatalf("moveBranch = %v", err)
	}
	if after := repoState(t, repo); after != before {
		t.Errorf("repo changed:\nbefore %q\nafter  %q", before, after)
	}
	for _, name := range []string{"ignored.log", "build/out", "file-to-dir", "ignored-file.log", "ignored-dir/a.log", "dir-to-file/x.log"} {
		if got := readRepoFile(t, repo, name); got != "user "+name+"\n" {
			t.Errorf("%s = %q", name, got)
		}
	}
	// A branch checked out nowhere has nothing in its way.
	at.Worktree = ""
	if got, err := dirtyOverlap(ctx, at, changed); err != nil || got != nil {
		t.Errorf("without a worktree: %q %v", got, err)
	}
}

func TestMoveBranchRefusesAMovedTip(t *testing.T) {
	for _, checkedOut := range []bool{true, false} {
		for _, back := range []bool{false, true} {
			repo, at, opts := landing(t)
			if !checkedOut {
				syncRepoGit(t, repo, "switch", "-qc", "other")
				at = mustTarget(t, repo, "main")
			}
			commit, err := commitLanding(context.Background(), opts)
			if err != nil {
				t.Fatal(err)
			}
			moved := syncRepoGit(t, repo, "commit-tree", at.Tip+"^{tree}", "-p", at.Tip, "-m", "theirs")
			if back {
				// The user reset the branch to before the tip that was merged
				// onto; the landing would still fast-forward from there.
				moved, at.Tip = at.Tip, moved
			} else {
				syncRepoGit(t, repo, "update-ref", "refs/heads/main", moved)
			}
			var tip *landTipMovedError
			if err := moveBranch(context.Background(), at, commit); !errors.As(err, &tip) || tip.Got != moved {
				t.Errorf("checked out %v, back %v: moveBranch = %v", checkedOut, back, err)
			}
			if got := syncRepoGit(t, repo, "rev-parse", "main"); got != moved {
				t.Errorf("checked out %v, back %v: main = %s", checkedOut, back, got)
			}
		}
	}
}

func TestMoveBranchFollowsAWorktreeThatSwitchedBranch(t *testing.T) {
	repo, at, opts := landing(t)
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	syncRepoGit(t, repo, "switch", "-qc", "newer")
	if err := moveBranch(context.Background(), at, commit); !errors.Is(err, errLandHeadMoved) {
		t.Fatalf("moveBranch = %v", err)
	}
	if err := moveBranch(context.Background(), mustTarget(t, repo, "main"), commit); err != nil {
		t.Fatal(err)
	}
	if main, newer := syncRepoGit(t, repo, "rev-parse", "main"), syncRepoGit(t, repo, "rev-parse", "newer"); main != commit || newer != at.Tip {
		t.Errorf("main = %s, newer = %s", main, newer)
	}
}

func TestLandingRunsTheUsersHooks(t *testing.T) {
	repo, at, opts := landing(t)
	hooks := filepath.Join(t.TempDir(), "hooks")
	config := filepath.Join(t.TempDir(), "gitconfig")
	if err := os.WriteFile(config, []byte("[core]\n\thooksPath = "+filepath.ToSlash(hooks)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", config)
	writeScript(t, filepath.Join(hooks, "pre-commit"), `set -e
test "$(git diff --cached --name-only)" = job
test "$(cat job)" = done
echo formatted > by-hook
git add by-hook
echo unstaged >> README
echo stray > stray
`)
	writeScript(t, filepath.Join(hooks, "prepare-commit-msg"), `echo "Source: $2" >> "$1"`)
	writeScript(t, filepath.Join(hooks, "commit-msg"), `printf 'Change-Id: 1\n\n\n' >> "$1"`)

	opts.Verified = false
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	noLeftovers(t, repo, opts.Dir, 1)
	if got := syncRepoGit(t, repo, "diff-tree", "-r", "--name-only", at.Tip, commit); got != "by-hook\njob" {
		t.Errorf("committed %q", got)
	}
	if got := syncRepoGit(t, repo, "log", "-1", "--format=%B", commit); got != "a title\n\nSupervisor-Job: job1\nChecks: none (unverified)\nSource: message\nChange-Id: 1\n" {
		t.Errorf("message = %q", got)
	}
}

func TestLandingRunsHooksGeneratedInTheUsersCheckout(t *testing.T) {
	repo, _, opts := landing(t)
	writeRepoFile(t, repo, ".git/info/exclude", ".hooks/\n")
	writeScript(t, filepath.Join(repo, ".hooks", "pre-commit"), "echo generated hook refuses\nexit 1\n")
	syncRepoGit(t, repo, "config", "core.hooksPath", ".hooks")
	var failed *landStepError
	if _, err := commitLanding(context.Background(), opts); !errors.As(err, &failed) || failed.Output != "generated hook refuses" {
		t.Errorf("commitLanding = %v", err)
	}
}

func TestLandingHookRefuses(t *testing.T) {
	for _, hook := range []string{"pre-commit", "prepare-commit-msg", "commit-msg"} {
		repo, _, opts := landing(t)
		repoHook(t, repo, hook, "head -c 20000 /dev/zero | tr '\\0' x\necho\necho 'Authorization: Bearer abc.def' >&2\necho last words\nexit 3\n")
		var failed *landStepError
		commit, err := commitLanding(context.Background(), opts)
		if commit != "" || !errors.As(err, &failed) || failed.Step != "the "+hook+" hook" || failed.TimedOut != 0 {
			t.Fatalf("%s: %q %v", hook, commit, err)
		}
		if !strings.HasSuffix(failed.Output, "last words") || len(failed.Output) > maxLandOutputBytes || strings.Contains(failed.Output, "abc.def") {
			t.Errorf("%s: output of %d bytes ends %q", hook, len(failed.Output), failed.Output[max(0, len(failed.Output)-80):])
		}
		noLeftovers(t, repo, opts.Dir, 1)
	}
}

func TestLandingHookThatHangsIsEndedWithWhatItStarted(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a fifo")
	}
	repo, _, opts := landing(t)
	fifo := filepath.Join(t.TempDir(), "alive")
	if out, err := exec.Command("mkfifo", fifo).CombinedOutput(); err != nil {
		t.Fatalf("mkfifo: %v: %s", err, out)
	}
	// The read ends only when every process holding the fifo open is gone.
	died := make(chan struct{})
	go func() {
		defer close(died)
		if f, err := os.Open(fifo); err == nil {
			_, _ = io.Copy(io.Discard, f)
			f.Close()
		}
	}()
	repoHook(t, repo, "pre-commit", "exec 3>'"+fifo+"'\nsleep 60 >/dev/null 2>&1 &\necho waiting\nsleep 60\n")
	hookLimit := landHookLimit
	t.Cleanup(func() { landHookLimit = hookLimit })
	landHookLimit = 2 * time.Second
	start := time.Now()
	var failed *landStepError
	if _, err := commitLanding(context.Background(), opts); !errors.As(err, &failed) || failed.TimedOut != landHookLimit || failed.Output != "waiting" {
		t.Fatalf("commitLanding = %v", err)
	}
	if took := time.Since(start); took > 20*time.Second {
		t.Errorf("took %s", took)
	}
	select {
	case <-died:
	case <-time.After(10 * time.Second):
		t.Error("a process the hook started is still running")
	}
	noLeftovers(t, repo, opts.Dir, 1)
}

func TestLandingHookHasNoTerminal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc")
	}
	repo, _, opts := landing(t)
	seen := filepath.Join(t.TempDir(), "stat")
	repoHook(t, repo, "pre-commit", "cat /proc/$$/stat > '"+seen+"'\n")
	if _, err := commitLanding(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	session := func(path string) string {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// pid (name) state ppid pgrp session
		return strings.Fields(string(data)[strings.LastIndexByte(string(data), ')')+1:])[3]
	}
	// A new session has no controlling terminal.
	if session(seen) == session("/proc/self/stat") {
		t.Error("the hook runs in the hub's session")
	}
}

func TestLandingCommitIsSigned(t *testing.T) {
	repo, _, opts := landing(t)
	gpg := filepath.Join(t.TempDir(), "gpg")
	syncRepoGit(t, repo, "config", "commit.gpgsign", "true")
	syncRepoGit(t, repo, "config", "gpg.program", filepath.ToSlash(gpg))

	writeScript(t, gpg, "cat >/dev/null\necho '[GNUPG:] SIG_CREATED ' >&2\nprintf -- '-----BEGIN PGP SIGNATURE-----\\n\\nfake\\n-----END PGP SIGNATURE-----\\n'\n")
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := syncRepoGit(t, repo, "cat-file", "commit", commit); !strings.Contains(got, "gpgsig -----BEGIN PGP SIGNATURE-----") {
		t.Errorf("commit is not signed:\n%s", got)
	}

	signLimit := landSignLimit
	t.Cleanup(func() { landSignLimit = signLimit })
	for _, sign := range []struct {
		script   string
		timedOut time.Duration
	}{{"echo no secret key >&2\nexit 1\n", 0}, {"sleep 60\n", time.Second}} {
		writeScript(t, gpg, sign.script)
		if sign.timedOut > 0 {
			landSignLimit = sign.timedOut
		}
		var failed *landStepError
		commit, err := commitLanding(context.Background(), opts)
		if commit != "" || !errors.As(err, &failed) || failed.Step != "signing the commit" || failed.TimedOut != sign.timedOut {
			t.Fatalf("%q: %q %v", sign.script, commit, err)
		}
		// git holds back a signing program's messages until it ends.
		if sign.timedOut == 0 && !strings.Contains(failed.Output, "no secret key") {
			t.Errorf("output = %q", failed.Output)
		}
		noLeftovers(t, repo, opts.Dir, 1)
	}
}

func TestLandingWithNothingToCommit(t *testing.T) {
	repo, at, opts := landing(t)
	repoHook(t, repo, "pre-commit", "git reset -q\n")
	if commit, err := commitLanding(context.Background(), opts); commit != "" || !errors.Is(err, errNothingToLand) {
		t.Errorf("hook that unstages everything: %q %v", commit, err)
	}
	noLeftovers(t, repo, opts.Dir, 1)
	removeRepoFile(t, repo, ".git/hooks/pre-commit")
	opts.Tree = syncRepoGit(t, repo, "rev-parse", at.Tip+"^{tree}")
	if commit, err := commitLanding(context.Background(), opts); commit != "" || !errors.Is(err, errNothingToLand) {
		t.Errorf("same tree: %q %v", commit, err)
	}
}

func TestCancelledLandingLeavesNoWorktree(t *testing.T) {
	repo, _, opts := landing(t)
	fifo := filepath.Join(t.TempDir(), "started")
	if runtime.GOOS == "windows" {
		t.Skip("uses a fifo")
	}
	if out, err := exec.Command("mkfifo", fifo).CombinedOutput(); err != nil {
		t.Fatalf("mkfifo: %v: %s", err, out)
	}
	repoHook(t, repo, "pre-commit", "echo > '"+fifo+"'\nsleep 60\n")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = os.ReadFile(fifo)
		cancel()
	}()
	if _, err := commitLanding(ctx, opts); !errors.Is(err, context.Canceled) {
		t.Errorf("commitLanding = %v", err)
	}
	noLeftovers(t, repo, opts.Dir, 1)
}

func TestCleanLandingWorktreesRemovesOnlyMarkedFolders(t *testing.T) {
	ctx := context.Background()
	repo := newTestRepo(t)
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	leftover := func(name string) string {
		tree := filepath.Join(dir, name, name)
		syncRepoGit(t, repo, "worktree", "add", "-q", "--detach", tree)
		writeRepoFile(t, dir, name+"/"+landMarkerName, `{"repo":`+strconv.Quote(filepath.Join(repo, ".git"))+`}`)
		return tree
	}
	// As git leaves them when it is killed: locked, and without the .git file.
	syncRepoGit(t, repo, "worktree", "lock", leftover("omp-land-locked"))
	half := leftover("omp-land-half")
	syncRepoGit(t, repo, "worktree", "lock", half)
	removeRepoFile(t, half, ".git")
	writeRepoFile(t, dir, "omp-land-unmarked/keep", "x")
	writeRepoFile(t, dir, "unrelated/"+landMarkerName, "{}")
	users := filepath.Join(t.TempDir(), "users")
	syncRepoGit(t, repo, "worktree", "add", "-q", "--detach", users)
	removeRepoFile(t, users, ".")

	if err := cleanLandingWorktrees(ctx, dir); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if want := []string{"omp-land-unmarked", "unrelated"}; !slices.Equal(names, want) {
		t.Errorf("left %q, want %q", names, want)
	}
	list := syncRepoGit(t, repo, "worktree", "list", "--porcelain")
	if strings.Contains(list, "omp-land-") || !strings.Contains(list, "users") {
		t.Errorf("worktrees:\n%s", list)
	}
	if err := cleanLandingWorktrees(ctx, filepath.Join(dir, "absent")); err != nil {
		t.Errorf("absent folder: %v", err)
	}
}
