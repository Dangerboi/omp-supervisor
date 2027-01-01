package main

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func syncRepoGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("git %q in %s: %v: %s", args, dir, err, stderr.String())
	}
	return strings.TrimSuffix(stdout.String(), "\n")
}

func writeRepoFile(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func commitAll(t *testing.T, dir, message string) string {
	t.Helper()
	syncRepoGit(t, dir, "add", "-A")
	syncRepoGit(t, dir, "commit", "-qm", message)
	return syncRepoGit(t, dir, "rev-parse", "HEAD")
}

func initTestRepo(t *testing.T, args ...string) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	syncRepoGit(t, dir, append([]string{"init", "-q", "-b", "main"}, args...)...)
	return dir
}

func newTestRepo(t *testing.T) string {
	t.Helper()
	// Under a git hook these point at the repository being pushed.
	for _, name := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY"} {
		t.Setenv(name, "")
		os.Unsetenv(name)
	}
	for name, value := range map[string]string{
		"GIT_CONFIG_GLOBAL": os.DevNull, "GIT_CONFIG_NOSYSTEM": "1", "GIT_OPTIONAL_LOCKS": "0",
		"GIT_AUTHOR_NAME": "test", "GIT_AUTHOR_EMAIL": "test@localhost",
		"GIT_COMMITTER_NAME": "test", "GIT_COMMITTER_EMAIL": "test@localhost",
	} {
		t.Setenv(name, value)
	}
	dir := initTestRepo(t)
	writeRepoFile(t, dir, "README", "one\n")
	commitAll(t, dir, "one")
	return dir
}

func repoState(t *testing.T, dir string) string {
	t.Helper()
	index, err := os.ReadFile(syncRepoGit(t, dir, "rev-parse", "--path-format=absolute", "--git-path", "index"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return string(index) + "\x00" +
		syncRepoGit(t, dir, "status", "--porcelain=v2", "--branch", "-z", "--untracked-files=all") + "\x00" +
		syncRepoGit(t, dir, "for-each-ref", "--exclude=refs/heads/supervisor/", "refs/heads")
}

func snapshotTree(t *testing.T, dir, commit string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	for _, entry := range strings.Split(syncRepoGit(t, dir, "ls-tree", "-r", "-z", commit), "\x00") {
		if meta, path, ok := strings.Cut(entry, "\t"); ok {
			mode, _, _ := strings.Cut(meta, " ")
			tree[path] = mode + " " + syncRepoGit(t, dir, "cat-file", "blob", commit+":"+path)
		}
	}
	return tree
}

func mustSnapshot(t *testing.T, cwd, jobID string, fromCommit bool) *repoSnapshot {
	t.Helper()
	snap, err := takeSnapshot(context.Background(), cwd, jobID, fromCommit)
	if err == nil {
		err = snap.keep(context.Background())
	}
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func wantTree(t *testing.T, got, want map[string]string) {
	t.Helper()
	for path, entry := range want {
		if got[path] != entry {
			t.Errorf("snapshot %q = %q, want %q", path, got[path], entry)
		}
	}
	for path := range got {
		if _, ok := want[path]; !ok {
			t.Errorf("snapshot holds unexpected %q", path)
		}
	}
}

func TestSnapshotHoldsTheWorkingTreeAndLeavesTheRepoAlone(t *testing.T) {
	repo := newTestRepo(t)
	for name, content := range map[string]string{
		".gitignore": "*.log\n", "gone": "gone", "old-name": "renamed content", "staged": "v1", "unstaged": "v1", "kept.log": "tracked",
	} {
		writeRepoFile(t, repo, name, content)
	}
	syncRepoGit(t, repo, "add", "-f", "kept.log")
	head := commitAll(t, repo, "two")

	writeRepoFile(t, repo, "staged", "v2")
	syncRepoGit(t, repo, "add", "staged")
	writeRepoFile(t, repo, "staged", "v3")
	writeRepoFile(t, repo, "unstaged", "v2")
	writeRepoFile(t, repo, "kept.log", "tracked v2")
	writeRepoFile(t, repo, "dropped.log", "ignored")
	writeRepoFile(t, repo, "new/untracked", "new")
	writeRepoFile(t, repo, "binary", "a\x00\xff\x01b")
	writeRepoFile(t, repo, "run.sh", "#!/bin/sh")
	if err := os.Remove(filepath.Join(repo, "gone")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(repo, "old-name"), filepath.Join(repo, "new-name")); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"README": "100644 one", ".gitignore": "100644 *.log", "staged": "100644 v3", "unstaged": "100644 v2",
		"kept.log": "100644 tracked v2", "new/untracked": "100644 new", "binary": "100644 a\x00\xff\x01b",
		"new-name": "100644 renamed content", "run.sh": "100644 #!/bin/sh",
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(filepath.Join(repo, "run.sh"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("unstaged", filepath.Join(repo, "link")); err != nil {
			t.Fatal(err)
		}
		want["run.sh"], want["link"] = "100755 #!/bin/sh", "120000 unstaged"
	}
	before := repoState(t, repo)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("GIT_DIR", filepath.Join(tmp, "not-a-repo"))
	t.Setenv("GIT_INDEX_FILE", filepath.Join(tmp, "not-an-index"))

	snap := mustSnapshot(t, repo, "job1", false)

	os.Unsetenv("GIT_DIR")
	os.Unsetenv("GIT_INDEX_FILE")
	if after := repoState(t, repo); after != before {
		t.Errorf("repo changed:\nbefore %q\nafter  %q", before, after)
	}
	if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
		t.Errorf("temp files left: %v %v", left, err)
	}
	wantTree(t, snapshotTree(t, repo, snap.Base), want)
	if snap.Head != head || snap.Base == snap.Head || snap.Branch != "main" || snap.Root != repo || snap.Subdir != "" || len(snap.Warnings) != 0 {
		t.Errorf("snapshot = %+v", snap)
	}
	if got := syncRepoGit(t, repo, "rev-parse", "refs/omp-supervisor/job1/base"); got != snap.Base {
		t.Errorf("base ref = %s, want %s", got, snap.Base)
	}
	if got := syncRepoGit(t, repo, "log", "-1", "--format=%P %ce", snap.Base); got != head+" omp-supervisor@localhost" {
		t.Errorf("parent and committer = %q", got)
	}

	committed := mustSnapshot(t, repo, "job2", true)
	if committed.Base != head || committed.Base != committed.Head {
		t.Errorf("from commit = %+v, want HEAD %s", committed, head)
	}
}

func TestSnapshotOfACleanTreeIsHead(t *testing.T) {
	repo := newTestRepo(t)
	snap := mustSnapshot(t, repo, "job1", false)
	if snap.Base != snap.Head {
		t.Errorf("snapshot = %+v", snap)
	}
}

func TestSnapshotFailureLeavesNothingBehind(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a file that cannot be read")
	}
	repo := newTestRepo(t)
	writeRepoFile(t, repo, "README", "changed")
	writeRepoFile(t, repo, "secret", "unreadable")
	if err := os.Chmod(filepath.Join(repo, "secret"), 0); err != nil {
		t.Fatal(err)
	}
	index := filepath.Join(repo, ".git", "index")
	before, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	_, err = takeSnapshot(context.Background(), repo, "job1", false)

	if err == nil || !strings.Contains(err.Error(), "secret") {
		t.Fatalf("error = %v, want one naming the unreadable file", err)
	}
	if after, _ := os.ReadFile(index); !bytes.Equal(before, after) {
		t.Error("index changed")
	}
	if got, _ := os.ReadFile(filepath.Join(repo, "README")); string(got) != "changed" {
		t.Errorf("README = %q", got)
	}
	if refs := syncRepoGit(t, repo, "for-each-ref", "refs/omp-supervisor"); refs != "" {
		t.Errorf("refs left: %s", refs)
	}
	if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
		t.Errorf("temp files left: %v %v", left, err)
	}
}

func TestSnapshotRefusals(t *testing.T) {
	newTestRepo(t)
	bare := initTestRepo(t, "--bare")
	empty := initTestRepo(t)
	for _, tc := range []struct {
		name, cwd  string
		fromCommit bool
		want       string
		is         error
	}{
		{"missing", filepath.Join(t.TempDir(), "nope"), false, "cannot sync from", fs.ErrNotExist},
		{"not a repo", t.TempDir(), false, "git repository", nil},
		{"bare", bare, false, "bare repository", nil},
		{"no commit", empty, true, "none yet", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := takeSnapshot(context.Background(), tc.cwd, "job1", tc.fromCommit)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want %q", err, tc.want)
			}
			if tc.is != nil && !errors.Is(err, tc.is) {
				t.Errorf("error = %v, want one wrapping %v", err, tc.is)
			}
		})
	}
}

func TestSnapshotRefusesAShallowClone(t *testing.T) {
	repo := newTestRepo(t)
	writeRepoFile(t, repo, "README", "two")
	commitAll(t, repo, "two")
	source := filepath.ToSlash(repo)
	if !strings.HasPrefix(source, "/") {
		source = "/" + source
	}
	shallow := filepath.Join(t.TempDir(), "shallow")
	// A plain path would ignore --depth.
	syncRepoGit(t, repo, "clone", "-q", "--depth", "1", "file://"+source, shallow)

	for _, fromCommit := range []bool{false, true} {
		_, err := takeSnapshot(context.Background(), shallow, "job1", fromCommit)
		if err == nil || !strings.Contains(err.Error(), "git fetch --unshallow") {
			t.Errorf("from commit %v: error = %v", fromCommit, err)
		}
	}
	if refs := syncRepoGit(t, shallow, "for-each-ref", "refs/omp-supervisor"); refs != "" {
		t.Errorf("refs left: %s", refs)
	}
}

// shallowSideBranch gives repo a branch of another history, fetched without what lies behind its last commit.
func shallowSideBranch(t *testing.T, repo string) {
	t.Helper()
	source := initTestRepo(t)
	writeRepoFile(t, source, "image.txt", "one")
	commitAll(t, source, "images one")
	writeRepoFile(t, source, "image.txt", "two")
	commitAll(t, source, "images two")
	url := filepath.ToSlash(source)
	if !strings.HasPrefix(url, "/") {
		url = "/" + url
	}
	syncRepoGit(t, repo, "fetch", "-q", "--depth=1", "file://"+url, "+HEAD:refs/remotes/upstream/docs-assets")
	if got := syncRepoGit(t, repo, "rev-parse", "--is-shallow-repository"); got != "true" {
		t.Fatalf("not shallow: %q", got)
	}
}

func TestSnapshotOfARepoWithAShallowSideBranch(t *testing.T) {
	repo := newTestRepo(t)
	shallowSideBranch(t, repo)
	linked := filepath.Join(t.TempDir(), "linked")
	syncRepoGit(t, repo, "worktree", "add", "-q", "-b", "linked", linked)
	for _, dir := range []string{repo, linked} {
		for _, fromCommit := range []bool{false, true} {
			snap, err := takeSnapshot(context.Background(), dir, "job1", fromCommit)
			if err != nil {
				t.Fatalf("%s, from commit %v: %v", dir, fromCommit, err)
			}
			snap.discard()
		}
	}

	// With the branch merged, what the host would get has a gap.
	syncRepoGit(t, repo, "merge", "-q", "--allow-unrelated-histories", "-m", "take the images", "refs/remotes/upstream/docs-assets")
	if _, err := takeSnapshot(context.Background(), repo, "job2", false); err == nil || !strings.Contains(err.Error(), "git fetch --unshallow") {
		t.Fatalf("with the shallow branch merged: %v", err)
	}
	if snap, err := takeSnapshot(context.Background(), linked, "job3", false); err != nil {
		t.Fatalf("a worktree of the whole branch: %v", err)
	} else {
		snap.discard()
	}

	unborn := initTestRepo(t)
	shallowSideBranch(t, unborn)
	if snap, err := takeSnapshot(context.Background(), unborn, "job4", false); err != nil {
		t.Fatalf("no commit yet: %v", err)
	} else {
		snap.discard()
	}
}

func TestAReplaceRefDoesNotHideACutHistory(t *testing.T) {
	source := newTestRepo(t)
	for _, text := range []string{"two", "three", "four"} {
		writeRepoFile(t, source, "README", text)
		commitAll(t, source, text)
	}
	url := filepath.ToSlash(source)
	if !strings.HasPrefix(url, "/") {
		url = "/" + url
	}
	repo := filepath.Join(t.TempDir(), "shallow")
	syncRepoGit(t, source, "clone", "-q", "--depth", "2", "file://"+url, repo)
	syncRepoGit(t, repo, "replace", "--graft", "HEAD")
	if _, err := takeSnapshot(context.Background(), repo, "job1", true); err == nil || !strings.Contains(err.Error(), "git fetch --unshallow") {
		t.Fatalf("error = %v", err)
	}
}

func TestSnapshotRefusesUnfinishedOperations(t *testing.T) {
	// main and side change README differently, so applying side's commits stops.
	conflicting := func(t *testing.T, repo string) {
		syncRepoGit(t, repo, "checkout", "-q", "-b", "side")
		writeRepoFile(t, repo, "README", "side\n")
		commitAll(t, repo, "side")
		writeRepoFile(t, repo, "second", "second\n")
		commitAll(t, repo, "second")
		syncRepoGit(t, repo, "checkout", "-q", "main")
		writeRepoFile(t, repo, "README", "main\n")
		commitAll(t, repo, "main")
	}
	separate := func(t *testing.T, repo string) {
		syncRepoGit(t, repo, "checkout", "-q", "-b", "side")
		writeRepoFile(t, repo, "side-file", "side\n")
		commitAll(t, repo, "side")
		syncRepoGit(t, repo, "checkout", "-q", "main")
		writeRepoFile(t, repo, "main-file", "main\n")
		commitAll(t, repo, "main")
	}
	// stops runs a git command that may exit non-zero where it halts.
	stops := func(repo string, args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		cmd.Run()
	}
	resolve := func(t *testing.T, repo string) {
		writeRepoFile(t, repo, "README", "resolved\n")
		syncRepoGit(t, repo, "add", "README")
	}
	for _, tc := range []struct {
		name, want string
		start      func(t *testing.T, repo string)
	}{
		{"merge", "unresolved conflicts", func(t *testing.T, repo string) {
			conflicting(t, repo)
			stops(repo, "merge", "side")
		}},
		{"resolved merge", "a merge is in progress", func(t *testing.T, repo string) {
			separate(t, repo)
			syncRepoGit(t, repo, "merge", "-q", "--no-commit", "--no-ff", "side")
		}},
		{"rebase", "a rebase is in progress", func(t *testing.T, repo string) {
			separate(t, repo)
			stops(repo, "rebase", "-x", "false", "side")
		}},
		{"am", "a rebase or am is in progress", func(t *testing.T, repo string) {
			conflicting(t, repo)
			patch := filepath.Join(t.TempDir(), "side.patch")
			writeRepoFile(t, filepath.Dir(patch), "side.patch", syncRepoGit(t, repo, "format-patch", "--stdout", "-1", "side~1")+"\n")
			stops(repo, "am", patch)
		}},
		{"cherry-pick", "a cherry-pick is in progress", func(t *testing.T, repo string) {
			conflicting(t, repo)
			stops(repo, "cherry-pick", "side~1")
			resolve(t, repo)
		}},
		{"revert", "a revert is in progress", func(t *testing.T, repo string) {
			separate(t, repo)
			syncRepoGit(t, repo, "revert", "--no-commit", "HEAD")
		}},
		{"cherry-pick between picks", "of several commits is in progress", func(t *testing.T, repo string) {
			conflicting(t, repo)
			stops(repo, "cherry-pick", "side~1", "side")
			resolve(t, repo)
			syncRepoGit(t, repo, "commit", "-qm", "resolved")
		}},
		{"revert between reverts", "of several commits is in progress", func(t *testing.T, repo string) {
			writeRepoFile(t, repo, "other", "other\n")
			first := commitAll(t, repo, "other")
			writeRepoFile(t, repo, "README", "two\n")
			second := commitAll(t, repo, "two")
			writeRepoFile(t, repo, "README", "three\n")
			commitAll(t, repo, "three")
			stops(repo, "revert", "--no-edit", second, first)
			resolve(t, repo)
			syncRepoGit(t, repo, "commit", "-qm", "resolved")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newTestRepo(t)
			tc.start(t, repo)

			_, err := takeSnapshot(context.Background(), repo, "job1", false)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want %q", err, tc.want)
			}
			if snap := mustSnapshot(t, repo, "job2", true); snap.Base != snap.Head {
				t.Errorf("from commit = %+v", snap)
			}
		})
	}
}

func TestSnapshotBeforeTheFirstCommitHasNoParent(t *testing.T) {
	newTestRepo(t)
	repo := initTestRepo(t)
	writeRepoFile(t, repo, "first", "content")

	snap := mustSnapshot(t, repo, "job1", false)

	if snap.Head != "" || snap.Branch != "main" {
		t.Errorf("snapshot = %+v", snap)
	}
	if parents := syncRepoGit(t, repo, "log", "-1", "--format=%P", snap.Base); parents != "" {
		t.Errorf("parents = %q", parents)
	}
	wantTree(t, snapshotTree(t, repo, snap.Base), map[string]string{"first": "100644 content"})
}

func TestSnapshotOfDetachedHeadRecordsNoBranch(t *testing.T) {
	repo := newTestRepo(t)
	syncRepoGit(t, repo, "checkout", "-q", "--detach")
	if snap := mustSnapshot(t, repo, "job1", false); snap.Branch != "" || snap.Head == "" {
		t.Errorf("snapshot = %+v", snap)
	}
}

func TestSnapshotReadsTheLinkedWorktreeItStartsIn(t *testing.T) {
	repo := newTestRepo(t)
	worktree := filepath.Join(filepath.Dir(initTestRepo(t)), "linked")
	syncRepoGit(t, repo, "worktree", "add", "-q", "-b", "other", worktree)
	writeRepoFile(t, worktree, "sub/dir/file", "linked")
	head := commitAll(t, worktree, "linked")
	writeRepoFile(t, worktree, "sub/dir/file", "linked, edited")
	writeRepoFile(t, repo, "only-in-main", "main")
	syncRepoGit(t, repo, "add", "only-in-main")
	writeRepoFile(t, worktree, ".git-ignored.log", "forced")
	writeRepoFile(t, worktree, ".gitignore", "*.log")
	syncRepoGit(t, worktree, "add", "-f", ".git-ignored.log")

	snap := mustSnapshot(t, filepath.Join(worktree, "sub", "dir"), "job1", false)

	if snap.Root != worktree || snap.Subdir != "sub/dir" || snap.Branch != "other" || snap.Head != head || snap.CommonDir != filepath.Join(repo, ".git") {
		t.Errorf("snapshot = %+v", snap)
	}
	wantTree(t, snapshotTree(t, repo, snap.Base), map[string]string{
		"README": "100644 one", "sub/dir/file": "100644 linked, edited",
		".gitignore": "100644 *.log", ".git-ignored.log": "100644 forced",
	})
}

func TestSnapshotKeepsUnusualNames(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows file names cannot hold a newline")
	}
	newTestRepo(t)
	repo := initTestRepo(t)
	dir := " spaced dir\nsecond line – ü "
	writeRepoFile(t, repo, dir+"/fïle\nname ", "content")

	snap := mustSnapshot(t, filepath.Join(repo, dir), "job1", false)

	if snap.Subdir != dir || snap.Root != repo {
		t.Errorf("root %q subdir %q", snap.Root, snap.Subdir)
	}
	wantTree(t, snapshotTree(t, repo, snap.Base), map[string]string{dir + "/fïle\nname ": "100644 content"})
}

func TestSnapshotWarnsAboutContentItCannotCarry(t *testing.T) {
	repo := newTestRepo(t)
	library := initTestRepo(t)
	writeRepoFile(t, library, "lib", "v1")
	commitAll(t, library, "lib")
	for _, name := range []string{"clean-sub", "dirty-sub"} {
		syncRepoGit(t, repo, "-c", "protocol.file.allow=always", "submodule", "add", "-q", library, name)
	}
	writeRepoFile(t, repo, ".gitattributes", "*.bin filter=lfs\n")
	commitAll(t, repo, "submodules")
	if warnings := mustSnapshot(t, repo, "job1", false).Warnings; len(warnings) != 0 {
		t.Errorf("warnings without such content = %q", warnings)
	}

	writeRepoFile(t, repo, "dirty-sub/lib", "v2")
	writeRepoFile(t, repo, "big.bin", "large")
	nested := filepath.Join(repo, "nested")
	syncRepoGit(t, repo, "init", "-q", nested)
	writeRepoFile(t, nested, "inner", "inner")
	commitAll(t, nested, "inner")

	warnings := strings.Join(mustSnapshot(t, repo, "job2", false).Warnings, "\n")

	for _, want := range []string{`submodule "dirty-sub"`, `nested repository "nested"`, "Git LFS", `"big.bin"`} {
		if !strings.Contains(warnings, want) {
			t.Errorf("warnings %q lack %q", warnings, want)
		}
	}
	if strings.Contains(warnings, "clean-sub") {
		t.Errorf("warnings name a clean submodule: %q", warnings)
	}
}

func bundleOf(t *testing.T, repo, jobID, base string, have []string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "snapshot.bundle")
	var bundle bytes.Buffer
	if err := writeBundle(context.Background(), repo, jobID, base, have, &bundle); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bundle.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSnapshotBundleLeavesOutWhatTheHostHas(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()
	writeRepoFile(t, repo, "work", "first")
	first := mustSnapshot(t, repo, "job1", false)
	host := initTestRepo(t, "--bare")
	syncRepoGit(t, host, "fetch", "-q", bundleOf(t, repo, "job1", first.Base, nil), "refs/omp-supervisor/job1/base:refs/heads/job1")
	if got, want := syncRepoGit(t, host, "rev-parse", "job1^{tree}"), syncRepoGit(t, repo, "rev-parse", first.Base+"^{tree}"); got != want {
		t.Errorf("tree = %s, want %s", got, want)
	}

	commitAll(t, repo, "work")
	writeRepoFile(t, repo, "work", "second")
	second := mustSnapshot(t, repo, "job2", false)
	unknown := strings.Repeat("1", 40)
	have := []string{first.Head, unknown}
	if needed, err := bundleNeeded(ctx, repo, second.Base, have); err != nil || !needed {
		t.Fatalf("bundle needed = %v %v", needed, err)
	}
	thin := bundleOf(t, repo, "job2", second.Base, have)
	cmd := exec.Command("git", "fetch", "-q", thin, "refs/omp-supervisor/job2/base")
	cmd.Dir = initTestRepo(t, "--bare")
	if err := cmd.Run(); err == nil {
		t.Error("the bundle holds the history the host already has")
	}
	syncRepoGit(t, host, "fetch", "-q", thin, "refs/omp-supervisor/job2/base:refs/heads/job2")
	if got := syncRepoGit(t, host, "cat-file", "blob", "job2:work"); got != "second" {
		t.Errorf("work = %q", got)
	}

	for _, have := range [][]string{{second.Base}, {unknown, second.Base}} {
		if needed, err := bundleNeeded(ctx, repo, second.Head, have); err != nil || needed {
			t.Errorf("bundle needed with %v = %v %v", have, needed, err)
		}
	}
}

// hostResult commits content on top of parent in a repository of its own and
// returns the commit and a bundle of base..commit.
func hostResult(t *testing.T, repo, base, parent, content string) (string, []byte) {
	t.Helper()
	host := initTestRepo(t)
	syncRepoGit(t, host, "fetch", "-q", repo, parent)
	syncRepoGit(t, host, "checkout", "-q", "--detach", "FETCH_HEAD")
	writeRepoFile(t, host, "answer", content)
	commit := commitAll(t, host, content)
	path := filepath.Join(t.TempDir(), "result.bundle")
	syncRepoGit(t, host, "bundle", "create", "-q", path, base+"..HEAD")
	bundle, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return commit, bundle
}

func TestExtrasOfALaterCollectionReplaceTheEarlierOnes(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()
	snap := mustSnapshot(t, repo, "job1", false)
	host := initTestRepo(t)
	syncRepoGit(t, host, "fetch", "-q", repo, snap.Base)
	tree := syncRepoGit(t, host, "rev-parse", "FETCH_HEAD^{tree}")
	extra := func(name string) string {
		id := syncRepoGit(t, host, "commit-tree", "-p", snap.Base, "-m", name, tree)
		syncRepoGit(t, host, "update-ref", "refs/supervisor-extra/"+name, id)
		return id
	}
	one, two := extra("one"), extra("two")
	path := filepath.Join(t.TempDir(), "extras.bundle")
	syncRepoGit(t, host, "bundle", "create", "-q", path, "refs/supervisor-extra/one", "refs/supervisor-extra/two", "^"+snap.Base)
	bundle, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	collect := func(want string, extras ...string) {
		t.Helper()
		branch, err := fetchResult(ctx, repo, "job1", "", extras, bytes.NewReader(bundle))
		if err != nil || branch != "" {
			t.Fatalf("branch = %q %v", branch, err)
		}
		if got := syncRepoGit(t, repo, "for-each-ref", "--format=%(refname) %(objectname)", "refs/omp-supervisor/job1/extra/", "refs/heads/supervisor"); got != want {
			t.Fatalf("refs = %q, want %q", got, want)
		}
	}

	collect("refs/omp-supervisor/job1/extra/1 "+one+"\nrefs/omp-supervisor/job1/extra/2 "+two, one, two)
	collect("refs/omp-supervisor/job1/extra/1 "+two, two)
}

func TestResultArrivesOnABranchWithoutMovingOtherWork(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()
	writeRepoFile(t, repo, "README", "uncommitted")
	snap := mustSnapshot(t, repo, "job1", false)
	commit, bundle := hostResult(t, repo, snap.Head, snap.Base, "done")
	before := syncRepoGit(t, repo, "status", "--porcelain=v2", "--branch")
	collect := func(commit string, bundle []byte, want string) {
		t.Helper()
		branch, err := fetchResult(ctx, repo, "job1", commit, nil, bytes.NewReader(bundle))
		if err != nil {
			t.Fatal(err)
		}
		if branch != want {
			t.Fatalf("branch = %q, want %q", branch, want)
		}
		if got := syncRepoGit(t, repo, "rev-parse", "refs/omp-supervisor/job1/result"); got != commit {
			t.Fatalf("result ref = %s, want %s", got, commit)
		}
	}

	collect(commit, bundle, "supervisor/job1")
	collect(commit, bundle, "supervisor/job1")
	if got := syncRepoGit(t, repo, "rev-parse", "supervisor/job1"); got != commit {
		t.Errorf("branch = %s, want %s", got, commit)
	}
	if got := syncRepoGit(t, repo, "status", "--porcelain=v2", "--branch"); got != before {
		t.Errorf("worktree state changed: %q", got)
	}
	if _, err := os.Stat(filepath.Join(repo, ".git", "FETCH_HEAD")); !os.IsNotExist(err) {
		t.Errorf("FETCH_HEAD was written: %v", err)
	}

	worktree := filepath.Join(filepath.Dir(initTestRepo(t)), "review")
	syncRepoGit(t, repo, "worktree", "add", "-q", worktree, "supervisor/job1")
	writeRepoFile(t, worktree, "review", "notes")
	reviewed := commitAll(t, worktree, "review")
	collect(commit, bundle, "supervisor/job1")

	later, laterBundle := hostResult(t, repo, snap.Head, commit, "done later")
	collect(later, laterBundle, "supervisor/job1-2")
	if got := syncRepoGit(t, repo, "rev-parse", "supervisor/job1"); got != reviewed {
		t.Errorf("checked out branch moved to %s", got)
	}
	latest, latestBundle := hostResult(t, repo, snap.Head, later, "done at last")
	collect(latest, latestBundle, "supervisor/job1-2")
	if got := syncRepoGit(t, repo, "rev-parse", "supervisor/job1-2"); got != latest {
		t.Errorf("numbered branch = %s, want fast-forward to %s", got, latest)
	}
}

func TestResultDoesNotMoveACheckedOutBranch(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()
	snap := mustSnapshot(t, repo, "job1", false)
	commit, bundle := hostResult(t, repo, snap.Base, snap.Base, "done")
	if _, err := fetchResult(ctx, repo, "job1", commit, nil, bytes.NewReader(bundle)); err != nil {
		t.Fatal(err)
	}
	worktree := filepath.Join(filepath.Dir(initTestRepo(t)), "review")
	syncRepoGit(t, repo, "worktree", "add", "-q", worktree, "supervisor/job1")
	later, laterBundle := hostResult(t, repo, snap.Head, commit, "done later")

	branch, err := fetchResult(ctx, repo, "job1", later, nil, bytes.NewReader(laterBundle))

	if err != nil || branch != "supervisor/job1-2" {
		t.Fatalf("branch = %q %v", branch, err)
	}
	if got := syncRepoGit(t, repo, "rev-parse", "supervisor/job1"); got != commit {
		t.Errorf("checked out branch moved to %s", got)
	}
}

func TestResultDoesNotReplaceAnUnrelatedBranch(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()
	snap := mustSnapshot(t, repo, "job1", false)
	writeRepoFile(t, repo, "mine", "mine")
	mine := commitAll(t, repo, "mine")
	syncRepoGit(t, repo, "branch", "supervisor/job1", mine)
	commit, _ := hostResult(t, repo, snap.Base, snap.Base, "theirs")
	tree := syncRepoGit(t, repo, "rev-parse", "HEAD^{tree}")
	local := syncRepoGit(t, repo, "commit-tree", "-p", snap.Base, "-m", "result", tree)

	branch, err := setResult(ctx, repo, "job1", local)

	if err != nil || branch != "supervisor/job1-2" {
		t.Fatalf("branch = %q %v", branch, err)
	}
	if got := syncRepoGit(t, repo, "rev-parse", "supervisor/job1"); got != mine {
		t.Errorf("unrelated branch moved to %s", got)
	}
	if _, err := setResult(ctx, repo, "job1", commit); err == nil {
		t.Error("a commit this repository lacks was accepted")
	}

	if err := dropSnapshot(ctx, repo, "job1"); err != nil {
		t.Fatal(err)
	}
	if refs := syncRepoGit(t, repo, "for-each-ref", "refs/omp-supervisor"); refs != "" {
		t.Errorf("refs left: %s", refs)
	}
	if got := syncRepoGit(t, repo, "rev-parse", "supervisor/job1-2"); got != local {
		t.Errorf("result branch = %s, want %s", got, local)
	}
}

func TestResultMustMatchTheReportedCommit(t *testing.T) {
	repo := newTestRepo(t)
	snap := mustSnapshot(t, repo, "job1", false)
	_, bundle := hostResult(t, repo, snap.Base, snap.Base, "done")

	_, err := fetchResult(context.Background(), repo, "job1", snap.Base, nil, bytes.NewReader(bundle))

	if err == nil {
		t.Fatal("accepted a bundle that does not hold the reported commit")
	}
	if refs := syncRepoGit(t, repo, "for-each-ref", "refs/heads/supervisor", "refs/omp-supervisor/job1/result"); refs != "" {
		t.Errorf("refs written: %s", refs)
	}
}

func TestSnapshotObjectsReachTheRepositoryOnlyWhenKept(t *testing.T) {
	ctx := context.Background()
	origin := newTestRepo(t)
	shared := filepath.Join(filepath.Dir(initTestRepo(t)), "shared clone")
	syncRepoGit(t, origin, "clone", "-q", "--shared", origin, shared)
	linked := filepath.Join(filepath.Dir(initTestRepo(t)), "linked")
	syncRepoGit(t, shared, "worktree", "add", "-q", linked)
	writeRepoFile(t, linked, "new", "only in the worktree\n")

	var snaps [2]*repoSnapshot
	for i, job := range []string{"job1", "job2"} {
		snap, err := takeSnapshot(ctx, linked, job, false)
		if err != nil {
			t.Fatal(err)
		}
		snaps[i] = snap
	}
	blob := syncRepoGit(t, linked, "hash-object", "new")
	if err := exec.Command("git", "-C", shared, "cat-file", "-e", blob).Run(); err == nil {
		t.Fatal("the repository holds the new file before keep")
	}

	for _, snap := range snaps {
		if err := snap.keep(ctx); err != nil {
			t.Fatal(err)
		}
	}

	for i, job := range []string{"job1", "job2"} {
		if got := syncRepoGit(t, shared, "cat-file", "blob", syncRefPrefix+job+"/base:new"); got != "only in the worktree" {
			t.Errorf("snapshot %d holds %q", i, got)
		}
	}
	syncRepoGit(t, shared, "fsck", "--connectivity-only")
	if left, _ := filepath.Glob(filepath.Join(shared, ".git", "objects", snapshotObjectsPrefix+"*")); len(left) > 0 {
		t.Errorf("temporary folders left: %v", left)
	}
}

func TestSnapshotRemovesWhatAKilledHubLeft(t *testing.T) {
	repo := newTestRepo(t)
	gone := exec.Command("git", "version")
	if err := gone.Run(); err != nil {
		t.Fatal(err)
	}
	leftover := func(name string, pid int) string {
		dir := filepath.Join(repo, ".git", "objects", snapshotObjectsPrefix+name)
		writeRepoFile(t, dir, snapshotOwnerFile, strconv.Itoa(pid))
		return dir
	}
	dead, alive := leftover("dead", gone.Process.Pid), leftover("alive", os.Getpid())

	mustSnapshot(t, repo, "job1", false)

	if _, err := os.Stat(dead); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder of a dead hub stayed: %v", err)
	}
	if _, err := os.Stat(alive); err != nil {
		t.Errorf("the folder of a running hub went: %v", err)
	}
}

func TestResultBranchGoesAroundABranchThatBlocksItsName(t *testing.T) {
	for taken, want := range map[string]string{
		"supervisor":           "supervisor-job1",
		"supervisor/job1/mine": "supervisor/job1-2",
	} {
		repo := newTestRepo(t)
		syncRepoGit(t, repo, "branch", taken)

		branch, err := setResult(context.Background(), repo, "job1", syncRepoGit(t, repo, "rev-parse", "HEAD"))

		if err != nil || branch != want {
			t.Errorf("with a branch %s: branch = %q %v, want %s", taken, branch, err, want)
		}
	}
}
