package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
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

func onStep(t *testing.T, step string, do func()) {
	t.Helper()
	old := landStep
	t.Cleanup(func() { landStep = old })
	landStep = func(at string) {
		if at == step {
			do()
		}
	}
}

// writePart leaves the worktree as a read-tree that was cut off would.
func writePart(t *testing.T, repo string) {
	writeRepoFile(t, repo, "a", "new a\n")
	removeRepoFile(t, repo, "gone")
}

// byHand runs the commands a text about a half-done move names: to finish, or to undo.
func byHand(t *testing.T, text string, finish bool) {
	t.Helper()
	commands := regexp.MustCompile("`([^`]*)`").FindAllStringSubmatch(text, -1)
	if len(commands) != 3 {
		t.Fatalf("commands in %q", text)
	}
	run := []string{commands[0][1], commands[1][1]}
	if !finish {
		run[1] = commands[2][1]
	}
	for _, command := range run {
		if out, err := exec.Command("sh", "-c", command).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", command, err, out)
		}
	}
}

func checkMoved(t *testing.T, repo, want, status string) {
	t.Helper()
	if got := syncRepoGit(t, repo, "rev-parse", "main"); got != want {
		t.Errorf("main at %s, want %s", got, want)
	}
	// syncRepoGit trims the leading blank of an unstaged change.
	if got := untracked(t, repo); got != status {
		t.Errorf("status %q, want %q", got, status)
	}
	if _, err := os.Lstat(filepath.Join(repo, ".git", "index.lock")); err == nil {
		t.Error("index.lock is left")
	}
}

func TestInterruptedMoveIsFinishedOrLeftAlone(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		step   string
		before func(t *testing.T, repo string)
		moved  bool
		status string
	}{
		"nothing written": {step: "head"},
		"files written":   {step: "files", moved: true},
		"ref moved":       {step: "ref", moved: true},
		"then the user edited": {step: "files", moved: true, status: " M a\n?? mine", before: func(t *testing.T, repo string) {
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
			dieAt(t, c.step, before, func() { _ = moveBranch(ctx, at, commit) })
			moved, err := finishMove(ctx, repo, "main", commit, at.Worktree)
			if err != nil || moved != c.moved {
				t.Fatalf("moved %v, %v", moved, err)
			}
			want := at.Tip
			if c.moved {
				want = commit
			}
			checkMoved(t, repo, want, c.status)
		})
	}
}

func TestHalfWrittenMoveIsLeftWithItsCommands(t *testing.T) {
	ctx := context.Background()
	for name, finish := range map[string]bool{"finish": true, "undo": false} {
		t.Run(name, func(t *testing.T) {
			repo, at, commit := moveOfEveryKind(t)
			dieAt(t, "head", func() { writePart(t, repo) }, func() { _ = moveBranch(ctx, at, commit) })
			before := untracked(t, repo)
			_, err := finishMove(ctx, repo, "main", commit, at.Worktree)
			var partial *landPartialError
			if !errors.As(err, &partial) || !strings.Contains(err.Error(), "a, gone") || untracked(t, repo) != before {
				t.Fatalf("%v, status %q", err, untracked(t, repo))
			}
			byHand(t, err.Error(), finish)
			want := at.Tip
			if finish {
				want = commit
			}
			checkMoved(t, repo, want, "")
		})
	}
}

func TestInterruptedMoveOfABranchNobodyHas(t *testing.T) {
	ctx := context.Background()
	for step, moved := range map[string]bool{"nowhere": false, "ref": true} {
		repo, _, commit := moveOfEveryKind(t)
		syncRepoGit(t, repo, "switch", "-qc", "other")
		at := mustTarget(t, repo, "main")
		dieAt(t, step, nil, func() { _ = moveBranch(ctx, at, commit) })
		got, err := finishMove(ctx, repo, "main", commit, at.Worktree)
		if err != nil || got != moved {
			t.Fatalf("%s: moved %v, %v", step, got, err)
		}
	}
}

func TestMoveWhoseRefCannotMoveTakesTheFilesBack(t *testing.T) {
	repo, at, commit := moveOfEveryKind(t)
	onStep(t, "files", func() { writeRepoFile(t, repo, ".git/refs/heads/main.lock", "") })
	if err := moveBranch(context.Background(), at, commit); err == nil {
		t.Fatal("the move did not fail")
	}
	removeRepoFile(t, repo, ".git/refs/heads/main.lock")
	checkMoved(t, repo, at.Tip, "")
}

// The other branch is at the tip when the user switches to it.
func TestSwitchDuringTheMove(t *testing.T) {
	for step, landed := range map[string]bool{"head": false, "files": false, "ref": true} {
		t.Run(step, func(t *testing.T) {
			repo, at, commit := moveOfEveryKind(t)
			syncRepoGit(t, repo, "branch", "feature")
			onStep(t, step, func() { syncRepoGit(t, repo, "switch", "-q", "feature") })
			err := moveBranch(context.Background(), at, commit)
			if landed != (err == nil) || !landed && !errors.Is(err, errLandHeadMoved) {
				t.Fatalf("moveBranch = %v", err)
			}
			want := at.Tip
			if landed {
				want = commit
			}
			checkMoved(t, repo, want, "")
			if got := syncRepoGit(t, repo, "rev-parse", "feature"); got != at.Tip {
				t.Errorf("feature at %s", got)
			}
		})
	}
}

func TestSwitchToABranchNobodyHadGetsItsFiles(t *testing.T) {
	repo, _, commit := moveOfEveryKind(t)
	syncRepoGit(t, repo, "switch", "-qc", "other")
	at := mustTarget(t, repo, "main")
	onStep(t, "nowhere", func() { syncRepoGit(t, repo, "switch", "-q", "main") })
	if err := moveBranch(context.Background(), at, commit); err != nil {
		t.Fatal(err)
	}
	checkMoved(t, repo, commit, "")
}

// killGit is a smudge filter that, once, sends a signal to the git that runs it.
func killGit(t *testing.T, repo, signal string) {
	t.Helper()
	dir := t.TempDir()
	writeRepoFile(t, dir, "once", "")
	script := filepath.Join(dir, "filter")
	writeScript(t, script, "if [ -e "+shellQuote(filepath.Join(dir, "once"))+" ]; then rm "+shellQuote(filepath.Join(dir, "once"))+`
p=$PPID; while [ "$(cat /proc/$p/comm)" != git ]; do p=$(sed -n 's/^PPid:[[:space:]]*//p' /proc/$p/status); done
kill -`+signal+` $p; sleep 1; fi
exec cat
`)
	syncRepoGit(t, repo, "config", "filter.slow.smudge", script)
	syncRepoGit(t, repo, "config", "filter.slow.clean", "cat")
}

// slowMove prepares a landing of a file that is written plainly and one that goes through a filter.
func slowMove(t *testing.T) (repo string, at *target, commit string) {
	t.Helper()
	repo = newTestRepo(t)
	writeRepoFile(t, repo, ".gitattributes", "*.slow filter=slow\n")
	writeRepoFile(t, repo, "a.txt", "old\n")
	writeRepoFile(t, repo, "z.slow", "old\n")
	base := commitAll(t, repo, "two")
	result := jobResult(t, repo, base, edit(t, map[string]string{"a.txt": "new\n", "z.slow": "new\n"}))
	at = mustTarget(t, repo, "main")
	commit, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, repo, base, at.Tip, result)))
	if err != nil {
		t.Fatal(err)
	}
	return repo, at, commit
}

func TestKilledGitLeavesItsCommands(t *testing.T) {
	for _, signal := range []string{"TERM", "KILL"} {
		t.Run(signal, func(t *testing.T) {
			repo, at, commit := slowMove(t)
			killGit(t, repo, signal)
			err := moveBranch(context.Background(), at, commit)
			var partial *landPartialError
			if !errors.As(err, &partial) || syncRepoGit(t, repo, "rev-parse", "main") != at.Tip {
				t.Fatalf("moveBranch = %v", err)
			}
			lock := filepath.Join(repo, ".git", "index.lock")
			_, statErr := os.Lstat(lock)
			// git removes its lock on TERM; after KILL it stays, is named and is not touched.
			if signal == "KILL" {
				if statErr != nil || !strings.Contains(err.Error(), "Remove "+lock) {
					t.Fatalf("lock: %v, %v", statErr, err)
				}
				removeRepoFile(t, repo, ".git/index.lock")
			} else if statErr == nil {
				t.Fatal("index.lock is left")
			}
			byHand(t, err.Error(), true)
			checkMoved(t, repo, commit, "")
		})
	}
}

// TestMoveHelper is the hub that TestGitOfAMoveOutlivesAKilledHub kills.
func TestMoveHelper(t *testing.T) {
	repo, commit := os.Getenv("MOVE_REPO"), os.Getenv("MOVE_COMMIT")
	if repo == "" {
		t.Skip("run by another test")
	}
	_ = moveBranch(context.Background(), mustTarget(t, repo, "main"), commit)
}

func TestGitOfAMoveOutlivesAKilledHub(t *testing.T) {
	repo, at, commit := slowMove(t)
	started := filepath.Join(t.TempDir(), "started")
	syncRepoGit(t, repo, "config", "filter.slow.smudge", ": > "+shellQuote(started)+"; sleep 2; cat")
	syncRepoGit(t, repo, "config", "filter.slow.clean", "cat")
	hub := exec.Command(os.Args[0], "-test.run=^TestMoveHelper$")
	hub.Env = append(os.Environ(), "MOVE_REPO="+repo, "MOVE_COMMIT="+commit)
	configureChildProcess(hub)
	if err := hub.Start(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the filter never ran")
		}
	}
	killProcessGroup(hub.Process.Pid)
	_ = hub.Wait()
	moved, err := finishMove(context.Background(), repo, "main", commit, at.Worktree)
	if err != nil || !moved {
		t.Fatalf("moved %v, %v", moved, err)
	}
	checkMoved(t, repo, commit, "")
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
	dropLandLines()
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
		if step == "ref" {
			writeRepoFile(t, bin, "broken", "")
		}
	}
	job := e.run("[write new.txt]")
	e.waits(job, "could not be read")
	job.mu.RLock()
	defer job.mu.RUnlock()
	// The commit stays on record: the branch may well hold it.
	if job.Sync.Landing.Unknown != e.git("rev-parse", "main") {
		t.Fatalf("kept %q", job.Sync.Landing.Unknown)
	}
}

// recoverCut does what a restart does with a move to commit that was cut off.
func recoverCut(t *testing.T, repo string, at *target, commit string) {
	t.Helper()
	if _, err := finishMove(context.Background(), repo, "main", commit, at.Worktree); err != nil {
		t.Fatal(err)
	}
}

func tryRecover(repo string, at *target, commit string) error {
	_, err := finishMove(context.Background(), repo, "main", commit, at.Worktree)
	return err
}
