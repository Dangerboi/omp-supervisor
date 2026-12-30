package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const landChecks = `echo run >> "$HOME/checks"; `

// newLandEnv is the sync environment with landing left at its default.
func newLandEnv(t *testing.T) *syncEnv {
	t.Helper()
	e := newSyncEnv(t)
	e.configure(map[string]any{})
	return e
}

func landView(t *testing.T, result map[string]any) map[string]any {
	t.Helper()
	view, ok := syncOf(t, result)["landing"].(map[string]any)
	if !ok {
		t.Fatalf("no landing in %v", result)
	}
	return view
}

// waits checks a job that ended well and whose work stayed on its branch for a reason.
func (e *syncEnv) waits(job *Job, reason ...string) map[string]any {
	e.t.Helper()
	result := e.final(job)
	view := landView(e.t, result)
	text, _ := view["reason"].(string)
	if result["status"] != "done" || syncOf(e.t, result)["landed"] != false || view["state"] != "waiting" {
		e.t.Fatalf("result: %v", result)
	}
	for _, want := range reason {
		if !strings.Contains(text, want) {
			e.t.Fatalf("reason %q lacks %q", text, want)
		}
	}
	return result
}

func (e *syncEnv) lands(job *Job) map[string]any {
	e.t.Helper()
	result := e.final(job)
	if result["status"] != "done" || syncOf(e.t, result)["landed"] != true || landView(e.t, result)["state"] != "landed" {
		e.t.Fatalf("result: %v", result)
	}
	return result
}

func (e *syncEnv) git(args ...string) string {
	e.t.Helper()
	return syncRepoGit(e.t, e.repo, args...)
}

func (e *syncEnv) lines(name string) int {
	data, _ := os.ReadFile(filepath.Join(e.host.Home, name))
	return strings.Count(string(data), "\n")
}

func (e *syncEnv) hostCheckout(id string) string {
	return filepath.Join(e.host.Home, ".omp", "supervisor-host", "checkouts", id)
}

func (e *syncEnv) checkCheckoutGone(job *Job) {
	e.t.Helper()
	e.until("the check checkout to be removed", func() bool {
		_, err := os.Stat(e.hostCheckout("land-" + job.ID))
		return os.IsNotExist(err)
	})
}

// release lets a [hold] turn end.
func (e *syncEnv) release(job *Job) {
	e.t.Helper()
	res, out := callTool(e.t, handleSteer, map[string]any{"job_id": job.ID, "text": "finish"})
	if res.IsError {
		e.t.Fatalf("steer: %v", out)
	}
}

func (e *syncEnv) heldJob(prompt string) *Job {
	e.t.Helper()
	job := e.run(prompt + " [hold]")
	e.held(job, 1)
	return job
}

func TestSyncedJobLandsItsChangeAsOneCommit(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "mine.txt", "one\n")
	commitAll(t, e.repo, "mine")
	before := e.git("rev-parse", "HEAD")
	e.configure(map[string]any{
		"setup": `echo built > setup.txt`,
		"check": landChecks + `test -e new.txt && test -e setup.txt && pwd > "$HOME/checked-at"`,
	})
	writeRepoFile(t, e.repo, "mine.txt", "two\n")
	e.git("add", "mine.txt")
	writeRepoFile(t, e.repo, "mine.txt", "three\n")
	writeRepoFile(t, e.repo, "untracked.txt", "kept\n")
	status := e.git("status", "--porcelain")

	job := e.run("[write new.txt]")
	result := e.lands(job)
	view := landView(t, result)
	tip := e.git("rev-parse", "main")
	if view["commit"] != tip || view["verified"] != true || view["branch"] != "main" {
		t.Fatalf("landing %v, main is %s", view, tip)
	}
	if parent := e.git("rev-parse", tip+"^"); parent != before {
		t.Fatalf("parent %s, want %s", parent, before)
	}
	if files := e.git("diff-tree", "-r", "--name-only", "--no-commit-id", tip); files != "new.txt" {
		t.Fatalf("committed %q", files)
	}
	message := e.git("log", "-1", "--format=%B", tip)
	if !strings.Contains(message, "Supervisor-Job: "+job.ID) || !strings.Contains(message, "Checks: passed") {
		t.Fatalf("message %q", message)
	}
	if got := e.git("status", "--porcelain"); got != status {
		t.Fatalf("status %q, was %q", got, status)
	}
	if got := e.git("show", ":mine.txt"); got != "two" {
		t.Fatalf("index holds %q", got)
	}
	at, _ := os.ReadFile(filepath.Join(e.host.Home, "checked-at"))
	if !strings.HasSuffix(strings.TrimSpace(string(at)), "land-"+job.ID) {
		t.Fatalf("checked in %q", at)
	}
	e.checkCheckoutGone(job)
	if refs := e.refs("refs/omp-supervisor/land-" + job.ID); refs != "" {
		t.Fatalf("refs left: %s", refs)
	}
}

func TestLandingWithoutACheckIsMarkedUnverified(t *testing.T) {
	e := newLandEnv(t)
	job := e.run("[write new.txt] [side]")
	result := e.lands(job)
	if view := landView(t, result); view["verified"] != false {
		t.Fatalf("landing %v", view)
	}
	if message := e.git("log", "-1", "--format=%B", "main"); !strings.Contains(message, "Checks: none (unverified)") {
		t.Fatalf("message %q", message)
	}
	if e.ops("exec") != 0 || e.ops("sync_receive") != 1 {
		t.Fatalf("%d commands, %d transfers", e.ops("exec"), e.ops("sync_receive"))
	}
	if e.refs("refs/omp-supervisor/"+job.ID+"/extra") == "" {
		t.Fatal("the extra commit is gone")
	}
}

func TestLandingGoesToTheStartBranchNotTheCurrentOne(t *testing.T) {
	e := newLandEnv(t)
	job := e.heldJob("[write new.txt]")
	e.git("checkout", "-q", "-b", "other")
	head := e.git("rev-parse", "HEAD")
	e.release(job)
	e.lands(job)
	if got := e.git("rev-parse", "HEAD"); got != head || e.git("status", "--porcelain") != "" {
		t.Fatalf("the current branch moved to %s", got)
	}
	if e.git("show", "main:new.txt") != "new.txt" {
		t.Fatal("main lacks the change")
	}
}

func TestLandingWaitsRatherThanOverwriteUncommittedWork(t *testing.T) {
	for name, c := range map[string]struct{ file, committed string }{
		"edited":    {"mine.txt", "one\n"},
		"untracked": {"new.txt", ""},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			if c.committed != "" {
				writeRepoFile(t, e.repo, c.file, c.committed)
				commitAll(t, e.repo, "mine")
			}
			e.configure(map[string]any{"check": landChecks})
			tip := e.git("rev-parse", "main")
			job := e.heldJob("[write " + c.file + "]")
			writeRepoFile(t, e.repo, c.file, "the user's\n")
			e.release(job)
			e.waits(job, "uncommitted", c.file)
			data, _ := os.ReadFile(filepath.Join(e.repo, c.file))
			if string(data) != "the user's\n" || e.git("rev-parse", "main") != tip || e.lines("checks") != 0 {
				t.Fatalf("file %q, %d checks", data, e.lines("checks"))
			}
		})
	}
}

func TestLandingConflictSaysWhetherUncommittedEditsAreTheCause(t *testing.T) {
	t.Run("uncommitted at the start", func(t *testing.T) {
		e := newLandEnv(t)
		writeRepoFile(t, e.repo, "shared.txt", "one\n")
		commitAll(t, e.repo, "shared")
		writeRepoFile(t, e.repo, "shared.txt", "edited\n")
		e.waits(e.run("[write shared.txt]"), "uncommitted edits", "shared.txt")
	})
	t.Run("committed meanwhile", func(t *testing.T) {
		e := newLandEnv(t)
		job := e.heldJob("[write shared.txt]")
		writeRepoFile(t, e.repo, "shared.txt", "theirs\n")
		tip := commitAll(t, e.repo, "theirs")
		e.release(job)
		result := e.waits(job, "conflict", "shared.txt")
		if reason, _ := landView(t, result)["reason"].(string); strings.Contains(reason, "uncommitted") || e.git("rev-parse", "main") != tip {
			t.Fatalf("reason %q", reason)
		}
	})
}

func TestLandingChecksAgainWhenTheBranchMoves(t *testing.T) {
	commit := func(e *syncEnv) string {
		return `git -C ` + shellQuote(e.repo) + ` -c user.name=u -c user.email=u@localhost commit -q --allow-empty -m theirs`
	}
	t.Run("once", func(t *testing.T) {
		e := newLandEnv(t)
		e.configure(map[string]any{"check": landChecks + `if [ ! -e "$HOME/moved" ]; then : > "$HOME/moved"; ` + commit(e) + `; fi`})
		e.lands(e.run("[write new.txt]"))
		if e.lines("checks") != 2 || e.git("log", "-1", "--format=%s", "main^") != "theirs" {
			t.Fatalf("%d checks, parent %q", e.lines("checks"), e.git("log", "-1", "--format=%s", "main^"))
		}
	})
	t.Run("every time", func(t *testing.T) {
		e := newLandEnv(t)
		e.configure(map[string]any{"check": landChecks + commit(e)})
		job := e.run("[write new.txt]")
		e.waits(job, "moving")
		if e.lines("checks") != maxLandMoves+1 {
			t.Fatalf("%d checks", e.lines("checks"))
		}
		e.checkCheckoutGone(job)
	})
}

func TestFailedCheckKeepsTheWorkOnItsBranch(t *testing.T) {
	for name, keys := range map[string]map[string]any{
		"check": {"check": `echo broken-build; exit 4`},
		"setup": {"check": "true", "setup": `case "$PWD" in *land-*) echo broken-build; exit 4;; esac`},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			e.configure(keys)
			tip := e.git("rev-parse", "main")
			job := e.run("[write new.txt]")
			result := e.waits(job, "exit code 4", "broken-build")
			if e.git("rev-parse", "main") != tip || e.branchFile(job, "new.txt") != "new.txt" || landView(t, result)["commit"] != nil {
				t.Fatalf("result: %v", result)
			}
			if !strings.Contains(setupLog(job), "broken-build") {
				t.Fatalf("log: %q", setupLog(job))
			}
			e.checkCheckoutGone(job)
		})
	}
}

func TestLandingWaitsForAHookThatRefuses(t *testing.T) {
	e := newLandEnv(t)
	hook := filepath.Join(e.repo, ".git", "hooks", "pre-commit")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho not-like-that >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	tip := e.git("rev-parse", "main")
	e.waits(e.run("[write new.txt]"), "pre-commit", "not-like-that")
	if e.git("rev-parse", "main") != tip {
		t.Fatal("main moved")
	}
}

func TestJobsThatNeverLand(t *testing.T) {
	for name, c := range map[string]struct {
		prompt string
		setup  func(*syncEnv, map[string]any)
	}{
		"failed": {prompt: "[write new.txt] [fail]"},
		"asked for on the call": {prompt: "[write new.txt]", setup: func(_ *syncEnv, args map[string]any) {
			args["sync"] = map[string]any{"land": "branch"}
		}},
		"set for the repository": {prompt: "[write new.txt]", setup: func(e *syncEnv, _ map[string]any) {
			e.configure(map[string]any{"land": "branch"})
		}},
		"set by the committed file": {prompt: "[write new.txt]", setup: func(e *syncEnv, _ map[string]any) {
			writeRepoFile(e.t, e.repo, ".omp-supervisor.json", `{"land": "branch"}`)
			commitAll(e.t, e.repo, "config")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			args := e.args(c.prompt)
			if c.setup != nil {
				c.setup(e, args)
			}
			tip := e.git("rev-parse", "main")
			res, receipt := callTool(t, handleRun, args)
			if res.IsError {
				t.Fatalf("run: %v", receipt)
			}
			job := e.job(receipt)
			result := e.final(job)
			view := syncOf(t, result)
			if view["landed"] != false || view["landing"] != nil || e.git("rev-parse", "main") != tip || e.branchFile(job, "new.txt") != "new.txt" {
				t.Fatalf("result: %v", result)
			}
		})
	}
}

func TestLandSettingIsChecked(t *testing.T) {
	e := newLandEnv(t)
	args := e.args("x")
	args["sync"] = map[string]any{"land": "merge"}
	if res, out := callTool(t, handleRun, args); !res.IsError || !strings.Contains(out["__error_text"].(string), "sync.land") {
		t.Fatalf("run: %v", out)
	}
	writeRepoFile(t, e.repo, ".omp-supervisor.json", `{"land": "auto"}`)
	commitAll(t, e.repo, "config")
	if res, out := callTool(t, handleRun, e.args("x")); !res.IsError || !strings.Contains(out["__error_text"].(string), `"land"`) {
		t.Fatalf("run: %v", out)
	}
}

func TestDetachedStartNeverLands(t *testing.T) {
	e := newLandEnv(t)
	e.git("checkout", "-q", "--detach")
	e.waits(e.run("[write new.txt]"), "detached HEAD")
}

func TestSetupAloneLeavesNoBranchToLand(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "tracked.txt", "as committed\n")
	commitAll(t, e.repo, "tracked")
	e.configure(map[string]any{"setup": `echo changed >> tracked.txt; echo built > built.txt`})
	tip := e.git("rev-parse", "main")
	job := e.run("x")
	result := e.waits(job, "changed nothing")
	view := syncOf(t, result)
	if view["changed"] != false || view["branch"] != nil || e.git("rev-parse", "main") != tip {
		t.Fatalf("result: %v", result)
	}
	// The setup commit is only in the checkout; that must not keep the checkout for good.
	job.mu.Lock()
	job.Sync.Landed = true
	job.mu.Unlock()
	globalStore.cleanCheckouts()
	if _, err := os.Stat(e.hostCheckout(job.ID)); !os.IsNotExist(err) {
		job.mu.RLock()
		defer job.mu.RUnlock()
		t.Fatalf("the checkout stays: %s", job.Sync.Kept.Text)
	}
}

func TestUnfinishedResultNeverLands(t *testing.T) {
	for name, c := range map[string]struct {
		file, content, reason string
	}{
		"rebase":  {".git/rebase-merge/done", "", "unfinished"},
		"markers": {"conflicted.txt", "<<<<<<< HEAD\nours\n=======\ntheirs\n>>>>>>> other\n", "conflict markers"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			tip := e.git("rev-parse", "main")
			job := e.heldJob("[write new.txt]")
			job.mu.RLock()
			checkout := job.Sync.Checkout
			job.mu.RUnlock()
			writeRepoFile(t, checkout, c.file, c.content)
			e.release(job)
			e.waits(job, c.reason)
			if e.git("rev-parse", "main") != tip {
				t.Fatal("main moved")
			}
		})
	}
}

func TestContinuationAfterALandingLandsOnlyWhatIsNew(t *testing.T) {
	e := newLandEnv(t)
	first := e.run("[write new.txt]")
	e.lands(first)
	// The landed file is changed on the branch since: landing it again would conflict.
	writeRepoFile(t, e.repo, "new.txt", "edited after the landing\n")
	edited := commitAll(t, e.repo, "edit")
	res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write second.txt]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	e.lands(next)
	if e.git("rev-parse", "main^") != edited || e.git("diff-tree", "-r", "--name-only", "--no-commit-id", "main") != "second.txt" {
		t.Fatalf("committed %q", e.git("diff-tree", "-r", "--name-only", "--no-commit-id", "main"))
	}
	res, out = callTool(t, handleSteer, map[string]any{"job_id": next.ID, "text": "nothing more"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	e.waits(e.job(out), "already")
}

// inLine reports how many landings of the repository wait behind the one that runs.
func (e *syncEnv) inLine() int {
	commandQueues.Lock()
	defer commandQueues.Unlock()
	waiting := 0
	for key, q := range commandQueues.hosts {
		if strings.HasPrefix(key, landLine) {
			waiting += len(q.waiting)
		}
	}
	return waiting
}

const landBlocked = landChecks + `while [ ! -e "$HOME/go" ]; do sleep 0.02; done`

func TestLandingsOfOneRepositoryAreOneAtATime(t *testing.T) {
	e := newLandEnv(t)
	e.configure(map[string]any{"check": landBlocked})
	first := e.run("[write first.txt]")
	e.until("the first check", func() bool { return e.lines("checks") == 1 })
	second := e.run("[write second.txt]")
	e.until("the second landing to wait", func() bool { return e.inLine() == 1 })
	third := e.run("[write third.txt]")
	e.until("the third landing to wait", func() bool { return e.inLine() == 2 })
	if status, phase := syncState(second); status != "running" || phase != "landing" || e.lines("checks") != 1 {
		t.Fatalf("status %s, phase %q, %d checks", status, phase, e.lines("checks"))
	}
	callTool(t, handleCancel, map[string]any{"job_id": second.ID})
	result := e.final(second)
	if result["status"] != "canceled" || landView(t, result)["state"] != "waiting" || e.branchFile(second, "second.txt") != "second.txt" {
		t.Fatalf("result: %v", result)
	}
	e.until("the line to shorten", func() bool { return e.inLine() == 1 })
	e.hostFile("go", "")
	e.lands(first)
	e.lands(third)
	if e.lines("checks") != 2 || e.git("log", "--format=%H", "-1", "main^") != landView(t, e.final(first))["commit"] {
		t.Fatalf("%d checks, log %s", e.lines("checks"), e.git("log", "--oneline", "main"))
	}
}

func TestCancelDuringALandingStopsTheCheck(t *testing.T) {
	for name, times := range map[string]int{"once": 1, "twice": 2} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			e.configure(map[string]any{"check": `echo $$ > "$HOME/check.pid"; sleep 100`})
			tip := e.git("rev-parse", "main")
			job := e.run("[write new.txt]")
			pid := e.hostPID("check.pid")
			for range times {
				_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
				if out["canceled"] != true {
					t.Fatalf("cancel: %v", out)
				}
			}
			result := e.final(job)
			view := landView(t, result)
			reason, _ := view["reason"].(string)
			if result["status"] != "canceled" || view["state"] != "waiting" || !strings.Contains(reason, "cancel") || syncOf(t, result)["error"] != nil {
				t.Fatalf("result: %v", result)
			}
			e.until("the check to end", func() bool { return !isProcessAlive(pid) })
			e.checkCheckoutGone(job)
			if e.git("rev-parse", "main") != tip {
				t.Fatal("main moved")
			}
		})
	}
}

// holdAfterTheMove stops a landing right after it moved the branch.
func holdAfterTheMove(t *testing.T) (reached, release chan struct{}) {
	t.Helper()
	reached, release = make(chan struct{}), make(chan struct{})
	old := landMoved
	landMoved = func() {
		close(reached)
		<-release
	}
	t.Cleanup(func() { landMoved = old })
	return reached, release
}

func await(t *testing.T, what string, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestCancelAfterTheBranchMovedIsTooLate(t *testing.T) {
	e := newLandEnv(t)
	reached, release := holdAfterTheMove(t)
	job := e.run("[write new.txt]")
	await(t, "the branch to move", reached)
	for range 2 {
		_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
		why, _ := out["reason"].(string)
		if out["canceled"] != false || !strings.Contains(why, "too late") {
			t.Errorf("cancel: %v", out)
		}
	}
	close(release)
	e.lands(job)
}

func TestHubRestartDuringALanding(t *testing.T) {
	t.Run("checking", func(t *testing.T) {
		e := newLandEnv(t)
		e.configure(map[string]any{"check": landBlocked})
		tip := e.git("rev-parse", "main")
		job := e.run("[write new.txt]")
		e.until("the check", func() bool { return e.lines("checks") == 1 })
		// The hub dies with the check's checkout still on the host.
		e.cut("sync_remove", "connection reset")
		record := e.stop(job)
		e.uncut("sync_remove")
		if _, err := os.Stat(e.hostCheckout("land-" + job.ID)); err != nil {
			t.Fatalf("the check's checkout: %v", err)
		}
		reloaded := e.restart(record)
		e.until("the check to run again", func() bool { return e.lines("checks") == 2 })
		e.hostFile("go", "")
		e.lands(reloaded)
		if e.git("rev-parse", "main^") != tip {
			t.Fatalf("log %s", e.git("log", "--oneline", "main"))
		}
		e.checkCheckoutGone(reloaded)
	})
	t.Run("after the branch moved", func(t *testing.T) {
		e := newLandEnv(t)
		e.configure(map[string]any{"check": landChecks})
		reached, release := holdAfterTheMove(t)
		job := e.run("[write new.txt]")
		await(t, "the branch to move", reached)
		tip := e.git("rev-parse", "main")
		landMoved = func() {}
		reloaded := e.restart(job)
		close(release)
		result := e.lands(reloaded)
		if landView(t, result)["commit"] != tip || landView(t, result)["verified"] != true || e.git("rev-parse", "main") != tip || e.lines("checks") != 1 {
			t.Fatalf("result: %v, %d checks", result, e.lines("checks"))
		}
	})
}

// stop ends a job's tasks as a killed hub would, and leaves its record as it was before.
func (e *syncEnv) stop(job *Job) *Job {
	e.t.Helper()
	path := filepath.Join(globalStore.dataDir, job.ID+".json")
	record, err := os.ReadFile(path)
	if err != nil {
		e.t.Fatal(err)
	}
	job.mu.Lock()
	job.Status = "canceled"
	cancel := job.Sync.cancel
	job.mu.Unlock()
	cancel()
	e.awaitTasks()
	if err := os.WriteFile(path, record, 0600); err != nil {
		e.t.Fatal(err)
	}
	return job
}

func TestHubStartRemovesTheWorktreesOfKilledLandings(t *testing.T) {
	e := newLandEnv(t)
	leftover := filepath.Join(landDir(), "omp-land-left")
	e.git("worktree", "add", "-q", "--detach", filepath.Join(leftover, "omp-land-left"))
	marker, _ := json.Marshal(landMarker{Repo: filepath.Join(e.repo, ".git")})
	if err := os.WriteFile(filepath.Join(leftover, landMarkerName), marker, 0600); err != nil {
		t.Fatal(err)
	}
	globalStore.resumeSyncJobs()
	if _, err := os.Stat(leftover); !os.IsNotExist(err) || strings.Contains(e.git("worktree", "list"), "omp-land-left") {
		t.Fatalf("the worktree stays: %v", err)
	}
}

func TestCleanerRemovesLandedAndCheckCheckouts(t *testing.T) {
	e := newLandEnv(t)
	e.configure(map[string]any{"check": `: > "$HOME/checked"; while [ ! -e "$HOME/go" ]; do sleep 0.02; done`})
	job := e.run("[write new.txt]")
	e.until("the check", func() bool { _, err := os.Stat(filepath.Join(e.host.Home, "checked")); return err == nil })
	// The host is away when the check's checkout should go.
	e.cut("sync_remove", "connection reset")
	e.hostFile("go", "")
	e.lands(job)
	e.awaitTasks()
	if _, err := os.Stat(e.hostCheckout("land-" + job.ID)); err != nil {
		t.Fatalf("the check's checkout: %v", err)
	}
	e.uncut("sync_remove")
	globalStore.cleanCheckouts()
	for _, id := range []string{job.ID, "land-" + job.ID} {
		if _, err := os.Stat(e.hostCheckout(id)); !os.IsNotExist(err) {
			t.Errorf("checkout %s stays", id)
		}
	}
}
