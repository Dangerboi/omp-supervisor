package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// leakingGitleaks reports a finding when the commits it is asked to scan hold a key.
const leakingGitleaks = `while [ $# -gt 1 ]; do [ "$1" = --log-opts ] && opts=$2; shift; done
if git log -p $opts | grep -q ghp_; then echo '[{"RuleID":"github-pat","File":"./key","StartLine":1}]'; exit 42; fi`

func TestLandingSendsNothingItDidNotScanAndMeasure(t *testing.T) {
	for name, c := range map[string]struct {
		keys    map[string]any
		content string
		reason  string
	}{
		"secret": {map[string]any{"secret_scan": true}, secretLine(), "gitleaks found secrets"},
		"size":   {map[string]any{"secret_scan": false, "max_new_mb": 1}, strings.Repeat("big\n", 1<<19), "over the limit"},
	} {
		t.Run(name, func(t *testing.T) {
			fakeGitleaks(t, leakingGitleaks)
			e := newLandEnv(t)
			c.keys["enabled"], c.keys["check"] = true, "true"
			writePrivateRepos(t, map[string]any{e.repo: c.keys})
			job := e.heldJob("[write new.txt]")
			writeRepoFile(t, e.repo, "key", c.content)
			tip := commitAll(t, e.repo, "the user's")
			e.release(job)
			result := e.waits(job, c.reason)
			reason, _ := landView(t, result)["reason"].(string)
			if strings.Contains(reason, "allow_large") || strings.Contains(reason, scanSecret()) {
				t.Errorf("reason %q", reason)
			}
			if e.ops("sync_receive") != 1 || e.ops("exec") != 0 || e.git("rev-parse", "main") != tip {
				t.Fatalf("%d transfers, %d commands", e.ops("sync_receive"), e.ops("exec"))
			}
		})
	}
}

func TestLandingRunsNoHookTheJobChanged(t *testing.T) {
	for name, c := range map[string]struct{ link, target, changed string }{
		"file":        {"", "", ".githooks/pre-commit"},
		"linked hook": {".githooks/pre-commit", "../scripts/hook", "scripts/hook"},
		"linked dir":  {".githooks", "scripts", "scripts/pre-commit"},
	} {
		t.Run(name, func(t *testing.T) {
			repo := newTestRepo(t)
			ran := filepath.Join(t.TempDir(), "ran")
			real := c.changed
			writeScript(t, filepath.Join(repo, real), "exit 0\n")
			if c.link != "" {
				if err := os.MkdirAll(filepath.Join(repo, filepath.Dir(c.link)), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(c.target, filepath.Join(repo, c.link)); err != nil {
					t.Fatal(err)
				}
			}
			base := commitAll(t, repo, "hooks")
			result := jobResult(t, repo, base, func(dir string) {
				writeScript(t, filepath.Join(dir, real), ": > "+shellQuote(ran)+"\n")
			})
			// Only now, so that the commits made here run no hook.
			syncRepoGit(t, repo, "config", "core.hooksPath", ".githooks")
			at := mustTarget(t, repo, "main")
			_, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, repo, base, at.Tip, result)))
			if _, statErr := os.Stat(ran); statErr == nil {
				t.Fatal("the hook the job wrote ran here")
			}
			if err == nil || !strings.Contains(err.Error(), "hooks") {
				t.Fatalf("err %v", err)
			}
		})
	}
}

func TestSwitchDuringTheMoveDoesNotMoveTheNewBranch(t *testing.T) {
	repo, at, opts := landing(t)
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	flag := filepath.Join(bin, "once")
	writeRepoFile(t, bin, "once", "")
	writeScript(t, filepath.Join(bin, "git"), `case "$*" in *"ls-files -s"*) if [ -e `+shellQuote(flag)+` ]; then rm `+shellQuote(flag)+
		`; `+shellQuote(real)+` -C `+shellQuote(repo)+` switch -qc feature >/dev/null 2>&1; fi;; esac
exec `+shellQuote(real)+` "$@"
`)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	moveErr := moveBranch(context.Background(), at, commit)
	if _, err := os.Stat(flag); err == nil {
		t.Fatal("the switch never ran")
	}
	if got := syncRepoGit(t, repo, "for-each-ref", "--format=%(objectname)", "refs/heads/feature"); got == commit {
		t.Fatal("the branch the user switched to moved")
	}
	if got := syncRepoGit(t, repo, "rev-parse", "main"); moveErr == nil && got != commit {
		t.Fatalf("reported a move, but main is at %s", got)
	}
}

func TestSwitchUnderWayHoldsBackABranchNobodyHasYet(t *testing.T) {
	repo, _, _ := landing(t)
	syncRepoGit(t, repo, "switch", "-qc", "other")
	at := mustTarget(t, repo, "main")
	commit := syncRepoGit(t, repo, "commit-tree", "-m", "landing", "-p", at.Tip, at.Tip+"^{tree}")
	// `git switch main` holds this while it writes the files, before HEAD says main.
	writeRepoFile(t, repo, ".git/index.lock", "")
	if err := moveBranch(context.Background(), at, commit); err == nil {
		t.Fatal("main moved under a switch")
	}
	if got := syncRepoGit(t, repo, "rev-parse", "main"); got != at.Tip {
		t.Fatalf("main at %s", got)
	}
}

func TestKilledMoveLeavesNothingHalfDone(t *testing.T) {
	repo := newTestRepo(t)
	writeRepoFile(t, repo, ".gitattributes", "*.slow filter=slow\n")
	writeRepoFile(t, repo, "a.txt", "old\n")
	writeRepoFile(t, repo, "z.slow", "old\n")
	base := commitAll(t, repo, "two")
	result := jobResult(t, repo, base, edit(t, map[string]string{"a.txt": "new\n", "z.slow": "new\n"}))
	at := mustTarget(t, repo, "main")
	commit, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, repo, base, at.Tip, result)))
	if err != nil {
		t.Fatal(err)
	}
	syncRepoGit(t, repo, "config", "filter.slow.smudge", "sleep 3; cat")
	syncRepoGit(t, repo, "config", "filter.slow.clean", "cat")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := moveBranch(ctx, at, commit); err == nil {
		t.Fatal("the move did not fail")
	}
	if _, err := os.Stat(filepath.Join(repo, ".git", "index.lock")); err == nil {
		t.Error("an index.lock is left")
		_ = os.Remove(filepath.Join(repo, ".git", "index.lock"))
	}
	if got := syncRepoGit(t, repo, "status", "--porcelain"); got != "" || syncRepoGit(t, repo, "rev-parse", "main") != at.Tip {
		t.Fatalf("half moved: %q", got)
	}
}

func TestLandingWaitsForALockThatPasses(t *testing.T) {
	e := newLandEnv(t)
	lock := shellQuote(filepath.Join(e.repo, ".git", "index.lock"))
	repoHook(t, e.repo, "pre-commit", ": > "+lock+"\n(sleep 2; rm -f "+lock+") </dev/null >/dev/null 2>&1 &\n")
	e.lands(e.run("[write new.txt]"))
}

func TestLandingReasonKeepsTheHooksLastWords(t *testing.T) {
	e := newLandEnv(t)
	repoHook(t, e.repo, "pre-commit", "i=0; while [ $i -lt 100 ]; do echo \"file $i is not formatted as it should be\"; i=$((i+1)); done\necho last words\nexit 1\n")
	e.waits(e.run("[write new.txt]"), "pre-commit", "last words")
}

func TestLandingFindsTheHooksOfARemovedWorktree(t *testing.T) {
	repo, _, opts := landing(t)
	opts.Root = filepath.Join(repo, ".git")
	writeScript(t, filepath.Join(repo, ".hooks", "pre-commit"), "echo from the main worktree\nexit 1\n")
	syncRepoGit(t, repo, "config", "core.hooksPath", ".hooks")
	if _, err := commitLanding(context.Background(), opts); err == nil || !strings.Contains(err.Error(), "from the main worktree") {
		t.Fatalf("the hook did not run: %v", err)
	}
	syncRepoGit(t, repo, "config", "core.hooksPath", ".nowhere")
	if _, err := commitLanding(context.Background(), opts); err == nil || !strings.Contains(err.Error(), ".nowhere") {
		t.Fatalf("landed without its hooks: %v", err)
	}
}

func TestChecksTrailerSaysWhenHooksChangedFiles(t *testing.T) {
	repo, _, opts := landing(t)
	repoHook(t, repo, "pre-commit", "echo formatted > job && git add job\n")
	commit, err := commitLanding(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if message := syncRepoGit(t, repo, "log", "-1", "--format=%B", commit); !strings.Contains(message, "Checks: passed, before the hooks changed files") {
		t.Fatalf("message %q", message)
	}
}

func TestLandingCheckEndsAtARefusalThatStays(t *testing.T) {
	e := newLandEnv(t)
	env := e.hostFile("app.env", "A=1\n")
	e.configure(map[string]any{"check": "true", "env_file": "~/app.env"})
	job := e.heldJob("[write new.txt]")
	if err := os.Remove(env); err != nil {
		t.Fatal(err)
	}
	e.release(job)
	e.waits(job, "env file")
}

func TestPrivateLandBranchIsReadWhenALandingStarts(t *testing.T) {
	e := newLandEnv(t)
	first := e.run("[write new.txt]")
	e.lands(first)
	tip := e.git("rev-parse", "main")
	e.configure(map[string]any{"land": "branch"})
	res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write second.txt]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	e.waits(next, `"branch"`)
	if e.git("rev-parse", "main") != tip {
		t.Fatal("main moved")
	}
}
