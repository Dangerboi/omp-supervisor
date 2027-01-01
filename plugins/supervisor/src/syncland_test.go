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
	e.steer(job, "finish")
}

func (e *syncEnv) heldJob(prompt string) *Job {
	e.t.Helper()
	job := e.run(prompt + " [hold]")
	e.holding(job, 1)
	return job
}

func TestAJobLandsInARepoWithAShallowSideBranch(t *testing.T) {
	e := newLandEnv(t)
	shallowSideBranch(t, e.repo)
	e.configure(map[string]any{"check": "test -e new.txt && test -e theirs.txt"})
	job := e.heldJob("[write new.txt]")
	// The branch moves, so the landing merges; and the side branch is cut off again meanwhile.
	writeRepoFile(t, e.repo, "theirs.txt", "theirs\n")
	commitAll(t, e.repo, "theirs")
	shallowSideBranch(t, e.repo)
	before := e.git("rev-parse", "main")
	e.release(job)
	view := landView(t, e.lands(job))
	tip := e.git("rev-parse", "main")
	if view["commit"] != tip || view["verified"] != true || e.git("rev-parse", tip+"^") != before {
		t.Fatalf("landing %v, main is %s on %s", view, tip, before)
	}
	second := e.run("[write second.txt]")
	if view := landView(t, e.lands(second)); view["commit"] != e.git("rev-parse", "main") {
		t.Fatalf("the next job: %v", view)
	}
}

func TestAJobDoesNotSendAHistoryCutOffSinceItsLaunch(t *testing.T) {
	e := newLandEnv(t)
	shallowSideBranch(t, e.repo)
	e.configure(map[string]any{"check": "git log --oneline > /dev/null"})
	job := e.heldJob("[write new.txt]")
	e.git("merge", "-q", "--allow-unrelated-histories", "-m", "take the images", "refs/remotes/upstream/docs-assets")
	before, sent := e.git("rev-parse", "main"), e.ops("sync_receive")
	e.release(job)
	result := e.final(job)
	view := landView(t, result)
	if reason, _ := view["reason"].(string); view["state"] != "waiting" || !strings.Contains(reason, "git fetch --unshallow <remote>") {
		t.Fatalf("landing: %v", view)
	}
	if e.git("rev-parse", "main") != before || e.ops("sync_receive") != sent || e.branchFile(job, "new.txt") != "new.txt" {
		t.Fatalf("main moved, the gap was sent, or the work is not on its branch: %v", result)
	}
}

func TestACutBehindWhatTheHostHasDoesNotStopALanding(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "old.txt", "old\n")
	commitAll(t, e.repo, "an old release")
	// A tag's worth of history, then more on top, all of it on a remote.
	e.git("branch", "old")
	writeRepoFile(t, e.repo, "now.txt", "now\n")
	commitAll(t, e.repo, "now")
	remote := filepath.Join(t.TempDir(), "remote.git")
	syncRepoGit(t, e.repo, "clone", "-q", "--bare", e.repo, remote)
	url := filepath.ToSlash(remote)
	if !strings.HasPrefix(url, "/") {
		url = "/" + url
	}
	e.configure(map[string]any{"check": "test -e new.txt && git log --oneline > /dev/null"})
	job := e.heldJob("[write new.txt]")
	count := e.git("rev-list", "--count", "HEAD")
	e.git("fetch", "-q", "--depth=1", "file://"+url, "+old:refs/remotes/origin/old")
	if after := e.git("rev-list", "--count", "HEAD"); after == count {
		t.Fatalf("the branch's own history was not cut: %s commits", after)
	}
	e.release(job)
	if view := landView(t, e.lands(job)); view["verified"] != true || view["commit"] != e.git("rev-parse", "main") {
		t.Fatalf("landing: %v", view)
	}
	// A new job has to send that history itself, or finds it cut at its launch.
	args := e.args("x")
	if res, out := callTool(t, handleRun, args); !res.IsError || !strings.Contains(out["__error_text"].(string), "git fetch --unshallow <remote>") {
		t.Fatalf("a launch from the cut branch: %v", out)
	}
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

func TestJobsThatNeverLand(t *testing.T) {
	for name, c := range map[string]struct {
		prompt string
		setup  func(*syncEnv, map[string]any)
		status string
	}{
		"failed": {prompt: "[write new.txt] [fail]"},
		"past its deadline": {prompt: "[write new.txt] [hold]", status: "error", setup: func(_ *syncEnv, args map[string]any) {
			args["max_time"] = "4s"
		}},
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
			if c.status != "" && result["status"] != c.status || view["landed"] != false || view["landing"] != nil || e.git("rev-parse", "main") != tip || e.branchFile(job, "new.txt") != "new.txt" {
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
	e.remove(job)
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
	out := e.steer(first, "[write second.txt]")
	next := e.job(out)
	e.lands(next)
	if e.git("rev-parse", "main^") != edited || e.git("diff-tree", "-r", "--name-only", "--no-commit-id", "main") != "second.txt" {
		t.Fatalf("committed %q", e.git("diff-tree", "-r", "--name-only", "--no-commit-id", "main"))
	}
	out = e.steer(next, "nothing more")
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
			for n := range times {
				_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
				// The first cancel may have ended the job by the time of the second.
				if out["canceled"] != true && (n == 0 || out["status"] != "canceled") {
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
	reached, release := holdAt(t, "moved")
	job := e.run("[write new.txt]")
	await(t, "the branch to move", reached)
	for range 2 {
		_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
		why, _ := out["reason"].(string)
		if out["canceled"] != false || !strings.Contains(why, "too late") {
			t.Errorf("cancel: %v", out)
		}
	}
	release()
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
		reached, release := holdAt(t, "moved")
		job := e.run("[write new.txt]")
		await(t, "the branch to move", reached)
		tip := e.git("rev-parse", "main")
		reloaded := e.restart(job)
		release()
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
	other := e.run("x")
	e.final(other)
	reached, goOn := filepath.Join(e.host.Home, "committing"), shellQuote(filepath.Join(e.host.Home, "go"))
	repoHook(t, e.repo, "pre-commit", ": > "+shellQuote(reached)+"\nwhile [ ! -e "+goOn+" ]; do sleep 0.02; done\n")
	job := e.run("[write new.txt]")
	e.until("the hook", func() bool { _, err := os.Stat(reached); return err == nil })
	if list := e.git("worktree", "list"); !strings.Contains(list, "omp-land-") {
		t.Fatalf("no worktree to leave behind: %s", list)
	}
	// The new hub is given the other job only, so the landing stays where a killed hub would leave it.
	e.restart(other)
	if list := e.git("worktree", "list"); strings.Contains(list, "omp-land-") {
		t.Fatalf("the worktree stays: %s", list)
	}
	e.hostFile("go", "")
	e.final(job)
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

func TestWorkOfAProtectedBranchStaysOnItsOwn(t *testing.T) {
	e := newLandEnv(t)
	e.configure(map[string]any{"protected": []string{"main"}})
	tip := e.git("rev-parse", "main")
	job := e.run("[write new.txt]")
	e.waits(job, `"main" is in "protected"`)
	if e.branchFile(job, "new.txt") != "new.txt" || e.git("rev-parse", "main") != tip {
		t.Fatalf("main: %s", e.git("log", "--oneline", "main"))
	}
	if res, run := callTool(t, handleRun, e.applyArgs("never")); !res.IsError || !strings.Contains(run["__error_text"].(string), `"main" is in "protected"`) {
		t.Fatalf("run: %v", run)
	}

	e.git("checkout", "-q", "-b", "topic")
	e.lands(e.run("[write topic.txt]"))
	e.lands(e.applying(e.applyArgs("[write applied.txt]")))
	if e.git("show", "topic:topic.txt") != "topic.txt" || e.read("applied.txt") != "applied.txt\n" || e.git("rev-parse", "main") != tip {
		t.Fatalf("topic %s, main %s", e.git("log", "--oneline", "topic"), e.git("log", "--oneline", "main"))
	}
	// Where the folder is by then does not count, and neither does what was allowed at the launch.
	e.configure(map[string]any{"protected": []string{}})
	e.git("checkout", "-q", "main")
	later := e.run("[write later.txt] [hold]")
	e.holding(later, len(e.prompts()))
	e.git("checkout", "-q", "topic")
	e.configure(map[string]any{"protected": []string{"main"}})
	e.release(later)
	e.waits(later, `"main" is in "protected"`)
	if e.git("rev-parse", "main") != tip {
		t.Fatal("main moved")
	}
	// A follow-up goes by what holds then.
	e.configure(map[string]any{"protected": []string{}})
	e.lands(e.job(e.steer(later, "[write follow.txt]")))
}

func TestABranchProtectedDuringTheCheckDoesNotMove(t *testing.T) {
	for name, check := range map[string]string{"passes": landBlocked, "fails": landBlocked + "; ! test -e new.txt"} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			e.configure(map[string]any{"check": check})
			tip := e.git("rev-parse", "main")
			job := e.run("[write new.txt]")
			e.until("the check", func() bool { return e.lines("checks") == 1 })
			e.configure(map[string]any{"check": check, "protected": []string{"main"}})
			e.hostFile("go", "")
			e.waits(job, `"main" is in "protected"`)
			if e.git("rev-parse", "main") != tip || len(e.repairPrompts()) != 0 {
				t.Fatalf("main %s, %d repairs", e.git("log", "--oneline", "main"), len(e.repairPrompts()))
			}
		})
	}
}

func TestWorkOfAProtectedBranchWaitsForNoOtherLanding(t *testing.T) {
	e := newLandEnv(t)
	settings := map[string]any{"check": landBlocked, "protected": []string{"main"}}
	e.configure(settings)
	e.git("checkout", "-q", "-b", "topic")
	first := e.run("[write topic.txt]")
	e.until("the check", func() bool { return e.lines("checks") == 1 })
	e.git("checkout", "-q", "main")
	e.waits(e.run("[write new.txt]"), `"main" is in "protected"`)
	// The place it had taken is free again.
	e.hostFile("go", "")
	e.lands(first)
	e.git("checkout", "-q", "topic")
	e.lands(e.run("[write more.txt]"))
}

func TestProtectedTakesOnlyNamesABranchCanHave(t *testing.T) {
	for name, good := range map[string]bool{
		"main": true, "release/1.2": true, "feature_x-1": true, "ä": true,
		"": false, "refs/heads/main": false, "main/": false, "/main": false, "main.": false, "main.lock": false, "a..b": false,
		"a//b": false, "-main": false, "main@{0}": false, "@": false, "HEAD": false, "a b": false, "a\tb": false, "release/*": false, "a/.b": false,
	} {
		raw, _ := json.Marshal(map[string]any{"protected": []string{name}})
		if _, err := parseConfigKeys(raw, "here", false); (err == nil) != good {
			t.Errorf("%q: %v", name, err)
		}
	}
}
