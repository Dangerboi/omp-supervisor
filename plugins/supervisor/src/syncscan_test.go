package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// scanSecret is put together here so that this file holds nothing a scanner reports.
func scanSecret() string {
	return "ghp_" + "a1B2c3D4e5F6g7H8i9" + "J0k1L2m3N4o5P6q7R8"
}

func secretLine() string { return "value = \"" + scanSecret() + "\"\n" }

// scanEnv turns the repo on with these extra keys in the private config.
func scanEnv(t *testing.T, keys map[string]any) *syncEnv {
	t.Helper()
	e := newSyncEnv(t)
	entry := map[string]any{"enabled": true}
	for key, value := range keys {
		entry[key] = value
	}
	data, err := json.Marshal(map[string]any{e.repo: entry})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "repos.json")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_REPOS_FILE", file)
	return e
}

func fakeGitleaks(t *testing.T, script string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gitleaks")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_GITLEAKS", path)
}

func realGitleaks(t *testing.T) {
	t.Helper()
	path, err := exec.LookPath("gitleaks")
	if err != nil {
		t.Skip("gitleaks is not installed")
	}
	t.Setenv("SUPERVISOR_GITLEAKS", path)
}

// refused launches, expects the launch to be refused before a job, a ref or a transfer exists, and
// returns the reason.
func (e *syncEnv) refused(args map[string]any) string {
	e.t.Helper()
	res, receipt := callTool(e.t, handleRun, args)
	if !res.IsError {
		e.t.Fatalf("launch was accepted: %v", receipt)
	}
	text, _ := receipt["__error_text"].(string)
	if strings.Contains(text, scanSecret()) {
		e.t.Errorf("the refusal shows the secret: %s", text)
	}
	if refs := syncRepoGit(e.t, e.repo, "for-each-ref", "refs/omp-supervisor"); refs != "" {
		e.t.Errorf("refs left behind: %s", refs)
	}
	globalStore.mu.RLock()
	jobs := len(globalStore.jobs)
	globalStore.mu.RUnlock()
	if jobs != 0 || e.ops("sync_have") != 0 || e.ops("sync_receive") != 0 {
		e.t.Errorf("jobs = %d, sync_have = %d, sync_receive = %d, want none", jobs, e.ops("sync_have"), e.ops("sync_receive"))
	}
	return text
}

func wantText(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Errorf("message lacks %q:\n%s", part, text)
		}
	}
}

func TestRealScannerStopsASecretBeforeItIsSent(t *testing.T) {
	for _, test := range []struct {
		name  string
		file  string
		setup func(t *testing.T, repo string)
	}{
		{"staged", "staged.env", func(t *testing.T, repo string) {
			writeRepoFile(t, repo, "staged.env", secretLine())
			syncRepoGit(t, repo, "add", "staged.env")
		}},
		{"untracked in a folder with spaces", "new dir/é.env", func(t *testing.T, repo string) {
			writeRepoFile(t, repo, "new dir/é.env", secretLine())
		}},
		{"unpushed commit, since removed", "old.env", func(t *testing.T, repo string) {
			syncRepoGit(t, repo, "update-ref", "refs/remotes/origin/main", "HEAD")
			writeRepoFile(t, repo, "old.env", secretLine())
			commitAll(t, repo, "add")
			syncRepoGit(t, repo, "rm", "-q", "old.env")
			commitAll(t, repo, "remove")
		}},
		{"added by a merge commit", "merged.env", func(t *testing.T, repo string) {
			syncRepoGit(t, repo, "checkout", "-qb", "side")
			writeRepoFile(t, repo, "side", "side\n")
			commitAll(t, repo, "side")
			syncRepoGit(t, repo, "checkout", "-q", "main")
			writeRepoFile(t, repo, "main", "main\n")
			commitAll(t, repo, "main")
			syncRepoGit(t, repo, "merge", "-q", "--no-ff", "--no-commit", "side")
			writeRepoFile(t, repo, "merged.env", secretLine())
			commitAll(t, repo, "merge")
			writeRepoFile(t, repo, "merged.env", "gone\n")
		}},
		{"hidden from diffs by an attribute", "quiet.env", func(t *testing.T, repo string) {
			writeRepoFile(t, repo, ".gitattributes", "*.env -diff\n")
			writeRepoFile(t, repo, "quiet.env", secretLine())
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			realGitleaks(t)
			e := scanEnv(t, nil)
			test.setup(t, e.repo)
			wantText(t, e.refused(e.args("go")), test.file+":1 (github-pat)", ".gitleaksignore")
		})
	}
}

// diverge leaves main and a side branch that both changed the file "shared".
func diverge(t *testing.T, repo string) {
	t.Helper()
	writeRepoFile(t, repo, "shared", "1\n2\n3\n")
	commitAll(t, repo, "shared")
	syncRepoGit(t, repo, "checkout", "-qb", "side")
	writeRepoFile(t, repo, "shared", "1\nside\n3\n")
	commitAll(t, repo, "side")
	syncRepoGit(t, repo, "checkout", "-q", "main")
	writeRepoFile(t, repo, "shared", "1\nmain\n3\n")
	commitAll(t, repo, "main")
}

func TestRealScannerFindsASecretAddedByResolvingAConflict(t *testing.T) {
	realGitleaks(t)
	e := scanEnv(t, nil)
	diverge(t, e.repo)
	// The merge stops at the conflict and reports it by failing.
	merge := exec.Command("git", "merge", "-q", "side")
	merge.Dir = e.repo
	if out, err := merge.CombinedOutput(); err == nil {
		t.Fatalf("merge did not conflict: %s", out)
	}
	writeRepoFile(t, e.repo, "shared", "1\n"+secretLine()+"3\n")
	commitAll(t, e.repo, "resolved")
	writeRepoFile(t, e.repo, "shared", "gone\n")

	text := e.refused(e.args("go"))
	wantText(t, text, "  shared:2 (github-pat) in commit ", "./shared:github-pat:2")

	writeRepoFile(t, e.repo, ".gitleaksignore", "./shared:github-pat:2\n")
	e.run("go")
}

func TestRealScannerFindsASecretAddedByAnOctopusMerge(t *testing.T) {
	realGitleaks(t)
	e := scanEnv(t, nil)
	for _, branch := range []string{"one", "two"} {
		syncRepoGit(t, e.repo, "checkout", "-qb", branch, "main")
		writeRepoFile(t, e.repo, branch, branch+"\n")
		commitAll(t, e.repo, branch)
	}
	syncRepoGit(t, e.repo, "checkout", "-q", "main")
	writeRepoFile(t, e.repo, "main", "main\n")
	commitAll(t, e.repo, "main")
	syncRepoGit(t, e.repo, "merge", "-q", "--no-commit", "one", "two")
	writeRepoFile(t, e.repo, "merged.env", secretLine())
	commitAll(t, e.repo, "octopus")
	writeRepoFile(t, e.repo, "merged.env", "gone\n")
	wantText(t, e.refused(e.args("go")), "merged.env:1 (github-pat) in commit ")
}

func TestRealScannerLeavesWhatAMergeBroughtFromARemote(t *testing.T) {
	realGitleaks(t)
	e := scanEnv(t, nil)
	syncRepoGit(t, e.repo, "checkout", "-qb", "upstream")
	writeRepoFile(t, e.repo, "remote.env", secretLine())
	commitAll(t, e.repo, "remote")
	syncRepoGit(t, e.repo, "update-ref", "refs/remotes/origin/main", "HEAD")
	syncRepoGit(t, e.repo, "checkout", "-q", "main")
	writeRepoFile(t, e.repo, "local", "local\n")
	commitAll(t, e.repo, "local")
	syncRepoGit(t, e.repo, "merge", "-q", "--no-ff", "-m", "merge", "refs/remotes/origin/main")
	e.run("go")
}

func TestRealScannerLeavesPushedCommitsAlone(t *testing.T) {
	realGitleaks(t)
	e := scanEnv(t, nil)
	writeRepoFile(t, e.repo, "pushed.env", secretLine())
	commitAll(t, e.repo, "pushed")
	syncRepoGit(t, e.repo, "update-ref", "refs/remotes/origin/main", "HEAD")
	writeRepoFile(t, e.repo, "local", "local\n")
	commitAll(t, e.repo, "local")
	writeRepoFile(t, e.repo, "untracked", "clean\n")
	e.run("go")
}

func TestRealScannerUsesTheReposRulesAndIgnoreFile(t *testing.T) {
	realGitleaks(t)
	e := scanEnv(t, nil)
	writeRepoFile(t, e.repo, ".gitleaks.toml", "[[rules]]\nid = \"house-rule\"\nregex = '''HOUSE-[0-9]{8}'''\n")
	writeRepoFile(t, e.repo, "sub/house", "HOUSE-"+"12345678\n")
	args := e.args("go")
	args["cwd"] = filepath.Join(e.repo, "sub")
	wantText(t, e.refused(args), "sub/house:1 (house-rule)")

	writeRepoFile(t, e.repo, ".gitleaksignore", "sub/house:house-rule:1\n")
	if res, receipt := callTool(t, handleRun, args); res.IsError {
		t.Fatalf("ignored finding still refused: %v", receipt)
	}
}

func TestScannerThatCannotAnswerStopsTheLaunch(t *testing.T) {
	leak := "echo '" + scanSecret() + "'; echo '" + scanSecret() + "' >&2; "
	for _, test := range []struct{ name, script, why string }{
		{"missing", "", "could not be run"},
		{"panic", leak + "exit 2", "exit status 2"},
		{"fatal", leak + "exit 1", "exit status 1"},
		{"unknown flag", "exit 126", "exit status 126"},
		{"killed", "kill -9 $$", "signal: killed"},
		{"git failed but exit is clean", leak + "exit 0", "reported an error"},
		{"findings without a report", leak + "exit 42", "no readable report"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := scanEnv(t, nil)
			if test.script == "" {
				t.Setenv("SUPERVISOR_GITLEAKS", filepath.Join(t.TempDir(), "absent"))
			} else {
				fakeGitleaks(t, test.script)
			}
			wantText(t, e.refused(e.args("go")), test.why, "SUPERVISOR_GITLEAKS", `"secret_scan": false`)
		})
	}
}

func TestScanTimeLimitEndsTheScannerAndWhatItStarted(t *testing.T) {
	e := scanEnv(t, nil)
	pidFile := filepath.Join(t.TempDir(), "child")
	fakeGitleaks(t, "sleep 60 &\necho $! > "+shellQuote(pidFile)+"\nwait")
	// Long enough for the script to record its child first.
	keepHubGlobals(t)
	syncScanLimit = 2 * time.Second

	wantText(t, e.refused(e.args("go")), "did not finish", "SUPERVISOR_GITLEAKS", `"secret_scan": false`)

	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if isProcessAlive(pid) {
			if child, err := os.FindProcess(pid); err == nil {
				_ = child.Kill()
			}
		}
	})
	e.until("the scanner's child to end", func() bool { return !isProcessAlive(pid) })
}

func TestRealScannerReadsTheCommitsThatWillBeSent(t *testing.T) {
	for _, test := range []struct {
		name  string
		file  string
		setup func(t *testing.T, repo string)
	}{
		{"despite a replace ref", "old.env", func(t *testing.T, repo string) {
			parent := syncRepoGit(t, repo, "rev-parse", "HEAD")
			writeRepoFile(t, repo, "old.env", secretLine())
			secret := commitAll(t, repo, "add")
			syncRepoGit(t, repo, "rm", "-q", "old.env")
			commitAll(t, repo, "remove")
			clean := syncRepoGit(t, repo, "commit-tree", "-p", parent, "-m", "clean", parent+"^{tree}")
			syncRepoGit(t, repo, "replace", secret, clean)
		}},
		{"despite a textconv filter", "quiet.env", func(t *testing.T, repo string) {
			syncRepoGit(t, repo, "config", "diff.hide.textconv", "true")
			writeRepoFile(t, repo, ".gitattributes", "*.env diff=hide\n")
			writeRepoFile(t, repo, "quiet.env", secretLine())
		}},
		{"despite GIT_DIR naming another repository", "new.env", func(t *testing.T, repo string) {
			other := initTestRepo(t)
			writeRepoFile(t, repo, "new.env", secretLine())
			t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			realGitleaks(t)
			e := scanEnv(t, nil)
			test.setup(t, e.repo)
			wantText(t, e.refused(e.args("go")), test.file+":1 (github-pat)")
		})
	}
}

func TestScannerNotOnThePathStopsTheLaunch(t *testing.T) {
	e := scanEnv(t, nil)
	// git and node stay reachable; gitleaks does not.
	bin := t.TempDir()
	for _, name := range []string{"git", "node", "env"} {
		path, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(path, filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", e.host.Dir+string(os.PathListSeparator)+bin)
	t.Setenv("SUPERVISOR_GITLEAKS", "")
	wantText(t, e.refused(e.args("go")), "not installed", "https://github.com/gitleaks/gitleaks", `"secret_scan": false`)
}

func TestScanTurnedOffNeedsNoScanner(t *testing.T) {
	e := scanEnv(t, map[string]any{"secret_scan": false})
	t.Setenv("SUPERVISOR_GITLEAKS", filepath.Join(t.TempDir(), "absent"))
	writeRepoFile(t, e.repo, "new.env", secretLine())
	e.run("go")
}

func TestFindingsAreNamedWithoutWhatMatched(t *testing.T) {
	e := scanEnv(t, nil)
	writeRepoFile(t, e.repo, "dirty", "dirty\n")
	other := strings.Repeat("ab12", 10)
	findings := `{"RuleID":"r0","File":"f0","StartLine":7,"Commit":"'"$base"'","Match":"` + scanSecret() + `","Secret":"` + scanSecret() + `","Message":"` + scanSecret() + `"}` +
		`,{"RuleID":"r1","File":"f1","StartLine":8,"Commit":"` + other + `"}`
	for i := 2; i < 13; i++ {
		findings += fmt.Sprintf(`,{"RuleID":"r%d","File":"f%d","StartLine":1,"Commit":"%s"}`, i, i, other)
	}
	// The snapshot commit's id is only known to the scanner from the range it is given.
	fakeGitleaks(t, `base=$(printf '%s\n' "$@" | grep -oE '[0-9a-f]{40}' | head -n1); echo '[`+findings+`]'; exit 42`)

	text := e.refused(e.args("go"))
	wantText(t, text, "f0:7 (r0)", "f1:8 (r1) in commit ab12ab12", "f9:1 (r9)", "and 3 more", ".gitleaksignore")
	if strings.Contains(text, "f10:1") {
		t.Errorf("more than 10 findings named:\n%s", text)
	}
	if strings.Contains(text, "f0:7 (r0) in commit") {
		t.Errorf("the snapshot commit is named by id:\n%s", text)
	}
}

func TestBigNewFilesStopTheLaunchUntilAllowed(t *testing.T) {
	e := scanEnv(t, map[string]any{"max_new_mb": 1})
	fakeGitleaks(t, "exit 0")
	// Sizes in KiB; every file differs, so each is a blob of its own.
	for i, kib := range []int{100, 600, 200, 500, 300, 400} {
		name := fmt.Sprintf("big dir/file%d", i)
		writeRepoFile(t, e.repo, name, strings.Repeat(string(rune('a'+i)), kib<<10))
	}

	text := e.refused(e.args("go"))
	biggestFirst := "\n  big dir/file1 (0.6 MB)\n  big dir/file3 (0.5 MB)\n  big dir/file5 (0.4 MB)\n  big dir/file4 (0.3 MB)\n  big dir/file2 (0.2 MB)\n"
	wantText(t, text, "2.1 MB", "limit of 1 MB", biggestFirst, "Ask the user", "sync.allow_large: true")
	if strings.Contains(text, "big dir/file0") {
		t.Errorf("a sixth file is named:\n%s", text)
	}

	args := e.args("go")
	args["sync"] = map[string]any{"allow_large": "yes"}
	wantText(t, e.refused(args), "allow_large must be true or false")

	args["sync"] = map[string]any{"allow_large": true}
	if res, receipt := callTool(t, handleRun, args); res.IsError {
		t.Fatalf("allowed launch refused: %v", receipt)
	}
}

func TestAPathWithSeveralNewVersionsIsNamedOnce(t *testing.T) {
	e := scanEnv(t, map[string]any{"max_new_mb": 1})
	fakeGitleaks(t, "exit 0")
	syncRepoGit(t, e.repo, "update-ref", "refs/remotes/origin/main", "HEAD")
	// One path grows and one shrinks, so the larger version is met both first and last.
	writeRepoFile(t, e.repo, "grew", strings.Repeat("a", 1<<20))
	writeRepoFile(t, e.repo, "shrank", strings.Repeat("b", 2<<20))
	commitAll(t, e.repo, "first")
	writeRepoFile(t, e.repo, "grew", strings.Repeat("c", 2<<20))
	writeRepoFile(t, e.repo, "shrank", strings.Repeat("d", 1<<20))
	commitAll(t, e.repo, "second")

	text := e.refused(e.args("go"))
	wantText(t, text, "6.0 MB", "grew (2.0 MB)", "shrank (2.0 MB)")
	if strings.Count(text, "grew (") != 1 || strings.Count(text, "shrank (") != 1 {
		t.Errorf("a path is named more than once:\n%s", text)
	}
}

func TestSizeCountsOnlyWhatIsNew(t *testing.T) {
	big := strings.Repeat("x", 2<<20)
	t.Run("without a remote, not the history", func(t *testing.T) {
		e := scanEnv(t, map[string]any{"max_new_mb": 1})
		fakeGitleaks(t, "exit 0")
		writeRepoFile(t, e.repo, "history", big)
		commitAll(t, e.repo, "history")
		writeRepoFile(t, e.repo, "small", "small\n")
		e.run("go")
	})
	t.Run("an unpushed commit counts", func(t *testing.T) {
		e := scanEnv(t, map[string]any{"max_new_mb": 1})
		fakeGitleaks(t, "exit 0")
		syncRepoGit(t, e.repo, "update-ref", "refs/remotes/origin/main", "HEAD")
		writeRepoFile(t, e.repo, "committed", big)
		commitAll(t, e.repo, "big")
		wantText(t, e.refused(e.args("go")), "committed (2.0 MB)")
	})
	t.Run("a pushed commit does not", func(t *testing.T) {
		e := scanEnv(t, map[string]any{"max_new_mb": 1})
		fakeGitleaks(t, "exit 0")
		writeRepoFile(t, e.repo, "pushed", big)
		commitAll(t, e.repo, "big")
		syncRepoGit(t, e.repo, "update-ref", "refs/remotes/origin/main", "HEAD")
		e.run("go")
	})
}

func repoObjects(t *testing.T, repo string) []string {
	t.Helper()
	var found []string
	root := filepath.Join(repo, ".git", "objects")
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			found = append(found, strings.TrimPrefix(path, root))
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

func TestRefusedLaunchWritesNothingIntoTheRepository(t *testing.T) {
	for name, c := range map[string]struct {
		keys            map[string]any
		scanner, reason string
	}{
		"not turned on":  {map[string]any{"enabled": false}, "exit 0", "sync is not turned on"},
		"over the limit": {map[string]any{"enabled": true, "secret_scan": false, "max_new_mb": 1}, "exit 0", "(max_new_mb)"},
		"scanner fails":  {map[string]any{"enabled": true}, "exit 3", "the secret scan failed"},
	} {
		t.Run(name, func(t *testing.T) {
			e := scanEnv(t, c.keys)
			fakeGitleaks(t, c.scanner)
			writeRepoFile(t, e.repo, "big", strings.Repeat("0123456789abcdef", 1<<17))
			before := repoObjects(t, e.repo)

			res, receipt := callTool(t, handleRun, e.args("hello"))

			if reason, _ := receipt["__error_text"].(string); !res.IsError || !strings.Contains(reason, c.reason) {
				t.Fatalf("receipt: %v", receipt)
			}
			if after := repoObjects(t, e.repo); !slices.Equal(after, before) {
				t.Errorf("objects before %v, after %v", before, after)
			}
			if refs := e.refs("refs/omp-supervisor"); refs != "" {
				t.Errorf("refs left: %s", refs)
			}
		})
	}
}
