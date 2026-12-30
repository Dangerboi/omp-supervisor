package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

// moveOfEveryKind prepares a landing that changes, adds, removes and turns a file into a folder.
func moveOfEveryKind(t *testing.T) (repo string, at *target, commit string) {
	t.Helper()
	repo = newTestRepo(t)
	for _, name := range []string{"a", "gone", "d", "mode"} {
		writeRepoFile(t, repo, name, "old "+name+"\n")
	}
	base := commitAll(t, repo, "two")
	result := jobResult(t, repo, base, func(dir string) {
		removeRepoFile(t, dir, "gone")
		removeRepoFile(t, dir, "d")
		if err := os.Chmod(filepath.Join(dir, "mode"), 0o755); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"a", "d/x", "new/file"} {
			writeRepoFile(t, dir, name, "new "+name+"\n")
		}
	})
	at = mustTarget(t, repo, "main")
	commit, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, repo, base, at.Tip, result)))
	if err != nil {
		t.Fatal(err)
	}
	return repo, at, commit
}

// dieAt stops a move at a step as a killed hub would, leaving everything as it is there.
func dieAt(t *testing.T, step string, before func(), move func()) {
	t.Helper()
	old := landStep
	defer func() { landStep = old }()
	landStep = func(at string) {
		if at != step {
			return
		}
		if before != nil {
			before()
		}
		panic(step)
	}
	defer func() {
		if recover() != step {
			t.Fatalf("the move never reached %q", step)
		}
	}()
	move()
}

func untracked(t *testing.T, repo string) string {
	t.Helper()
	return syncRepoGit(t, repo, "status", "--porcelain", "--untracked-files=all")
}

func noMoveLeftovers(t *testing.T, repo string) {
	t.Helper()
	for _, name := range []string{"index.lock", landMarkName, landIndexName} {
		if _, err := os.Lstat(filepath.Join(repo, ".git", name)); err == nil {
			t.Errorf("%s is left", name)
		}
	}
}

func TestInterruptedMoveIsUndoneOrFinished(t *testing.T) {
	for name, c := range map[string]struct {
		step   string
		before func(t *testing.T, repo string)
		landed bool
		status string
		left   []string
	}{
		"lock only": {step: "locked"},
		"some files": {step: "locked", landed: true, before: func(t *testing.T, repo string) {
			writeRepoFile(t, repo, "a", "new a\n")
			removeRepoFile(t, repo, "gone")
			removeRepoFile(t, repo, "d")
		}},
		"all files": {step: "files", landed: true},
		"the ref":   {step: "ref", landed: true},
		"the index": {step: "index", landed: true},
		"then the user edited": {step: "files", landed: true, status: " M a\n?? mine", left: []string{"a"},
			before: func(t *testing.T, repo string) {
				writeRepoFile(t, repo, "a", "the user's\n")
				writeRepoFile(t, repo, "mine", "the user's\n")
			}},
	} {
		t.Run(name, func(t *testing.T) {
			repo, at, commit := moveOfEveryKind(t)
			var before func()
			if c.before != nil {
				before = func() { c.before(t, repo) }
			}
			dieAt(t, c.step, before, func() { _ = moveBranch(context.Background(), at, commit) })
			found, err := recoverMove(context.Background(), repo, filepath.Join(repo, ".git"), "main", commit)
			if err != nil {
				t.Fatal(err)
			}
			want := at.Tip
			if c.landed {
				want = commit
			}
			if got := syncRepoGit(t, repo, "rev-parse", "main"); got != want {
				t.Errorf("main at %s, want %s", got, want)
			}
			// syncRepoGit trims the leading blank of an unstaged change.
			if got := untracked(t, repo); got != c.status {
				t.Errorf("status %q, want %q", got, c.status)
			}
			if !slices.Equal(found.left, c.left) {
				t.Errorf("left %q", found.left)
			}
			if len(c.left) > 0 && readRepoFile(t, repo, "a") != "the user's\n" {
				t.Error("the user's file changed")
			}
			noMoveLeftovers(t, repo)
		})
	}
}

func TestInterruptedMoveOfABranchNobodyHasGivesTheLockBack(t *testing.T) {
	for step, moved := range map[string]bool{"locked": false, "ref": true} {
		repo, _, commit := moveOfEveryKind(t)
		syncRepoGit(t, repo, "switch", "-qc", "other")
		at := mustTarget(t, repo, "main")
		dieAt(t, step, nil, func() { _ = moveBranch(context.Background(), at, commit) })
		if _, err := recoverMove(context.Background(), repo, filepath.Join(repo, ".git"), "main", commit); err != nil {
			t.Fatal(err)
		}
		if on, err := containsLanding(context.Background(), repo, "main", commit); err != nil || on != moved {
			t.Fatalf("%s: on main %v, %v", step, on, err)
		}
		noMoveLeftovers(t, repo)
	}
}

func TestMoveWhoseRefCannotMoveTakesTheFilesBack(t *testing.T) {
	repo, at, commit := moveOfEveryKind(t)
	old := landStep
	defer func() { landStep = old }()
	landStep = func(step string) {
		if step == "files" {
			writeRepoFile(t, repo, ".git/refs/heads/main.lock", "")
		}
	}
	if err := moveBranch(context.Background(), at, commit); err == nil {
		t.Fatal("the move did not fail")
	}
	removeRepoFile(t, repo, ".git/refs/heads/main.lock")
	if got := untracked(t, repo); got != "" || syncRepoGit(t, repo, "rev-parse", "main") != at.Tip || readRepoFile(t, repo, "d") != "old d\n" {
		t.Fatalf("status %q", got)
	}
	noMoveLeftovers(t, repo)
}

func TestHubRestartWhileTheBranchMoves(t *testing.T) {
	e := newLandEnv(t)
	reached, release := make(chan struct{}), make(chan struct{})
	old := landStep
	t.Cleanup(func() { landStep = old })
	landStep = func(step string) {
		if step == "files" {
			close(reached)
			<-release
		}
	}
	job := e.run("[write new.txt]")
	await(t, "the files to be written", reached)
	landStep = func(string) {}
	reloaded := e.restart(job)
	e.lands(reloaded)
	close(release)
	if e.git("status", "--porcelain") != "" || e.git("show", "HEAD:new.txt") != "new.txt" {
		t.Fatalf("status %q", e.git("status", "--porcelain"))
	}
}

func TestHubRestartWhileMerging(t *testing.T) {
	e := newLandEnv(t)
	flag := shellQuote(filepath.Join(e.host.Home, "go"))
	reached := filepath.Join(e.host.Home, "committing")
	repoHook(t, e.repo, "pre-commit", "echo x >> "+shellQuote(reached)+"\nwhile [ ! -e "+flag+" ]; do sleep 0.02; done\n")
	job := e.run("[write new.txt]")
	e.until("the hook", func() bool { return e.lines("committing") == 1 })
	reloaded := e.restart(job)
	e.until("the landing to start again", func() bool { return e.lines("committing") == 2 })
	e.hostFile("go", "")
	e.lands(reloaded)
}

func TestHubRestartWhileWaitingInLine(t *testing.T) {
	e := newLandEnv(t)
	e.configure(map[string]any{"check": landBlocked})
	e.run("[write first.txt]")
	e.until("the first check", func() bool { return e.lines("checks") == 1 })
	second := e.run("[write second.txt]")
	e.until("the second landing to wait", func() bool { return e.inLine() == 1 })
	reloaded := e.restart(second)
	e.until("it to wait again", func() bool { return e.inLine() == 1 })
	if e.lines("checks") != 1 {
		t.Fatalf("%d checks", e.lines("checks"))
	}
	e.hostFile("go", "")
	e.lands(reloaded)
	if e.git("show", "main:first.txt") != "first.txt" || e.git("show", "main:second.txt") != "second.txt" {
		t.Fatal("main lacks a change")
	}
}

func TestJobPastItsDeadlineNeverLands(t *testing.T) {
	e := newLandEnv(t)
	tip := e.git("rev-parse", "main")
	args := e.args("[write new.txt] [hold]")
	args["max_time"] = "4s"
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	result := e.final(job)
	view := syncOf(t, result)
	if result["status"] != "error" || view["landed"] != false || view["landing"] != nil || e.git("rev-parse", "main") != tip || e.branchFile(job, "new.txt") != "new.txt" {
		t.Fatalf("result: %v", result)
	}
}

func TestLandingWaitsForTheStateOfTheStartBranch(t *testing.T) {
	for name, c := range map[string]struct {
		change func(e *syncEnv)
		reason string
	}{
		"staged file": {func(e *syncEnv) {
			writeRepoFile(e.t, e.repo, "new.txt", "the user's\n")
			e.git("add", "new.txt")
		}, "uncommitted"},
		"deleted branch": {func(e *syncEnv) {
			e.git("switch", "-qc", "other")
			e.git("branch", "-qD", "main")
		}, "does not exist"},
		"merge in progress": {func(e *syncEnv) {
			e.git("switch", "-qc", "side")
			e.git("commit", "-q", "--allow-empty", "-m", "side")
			e.git("switch", "-q", "main")
			e.git("merge", "-q", "--no-ff", "--no-commit", "side")
		}, "a merge is in progress"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			job := e.heldJob("[write new.txt]")
			c.change(e)
			index := e.git("ls-files", "-s")
			e.release(job)
			e.waits(job, c.reason)
			if got := e.git("ls-files", "-s"); got != index {
				t.Fatalf("index %q", got)
			}
		})
	}
}

func TestLandingSaysWhenTheMoveCannotBeRead(t *testing.T) {
	old := landStep
	// Registered first, so it runs after every task that reads it is gone.
	t.Cleanup(func() { landStep = old })
	e := newLandEnv(t)
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	broken := filepath.Join(bin, "broken")
	writeScript(t, filepath.Join(bin, "git"), `case "$*" in *"merge-base --is-ancestor"*) if [ -e `+shellQuote(broken)+` ]; then exit 128; fi;; esac
exec `+shellQuote(real)+` "$@"
`)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	landStep = func(step string) {
		if step == "index" {
			writeRepoFile(t, bin, "broken", "")
		}
	}
	job := e.run("[write new.txt]")
	e.waits(job, "could not be read")
	job.mu.RLock()
	defer job.mu.RUnlock()
	// The commit stays on record: the branch may well hold it.
	if job.Sync.Landing.Commit != e.git("rev-parse", "main") {
		t.Fatalf("kept %q", job.Sync.Landing.Commit)
	}
}
