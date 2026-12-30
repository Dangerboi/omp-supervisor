package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

// gateSSH holds an op for as long as its gate file is there, before anything reaches the host.
const gateSSH = `#!/usr/bin/env node
const fs = require("fs"), path = require("path"), cp = require("child_process");
const dir = DIR;
let buffered = Buffer.alloc(0);
process.stdin.on("data", function first(chunk) {
  buffered = Buffer.concat([buffered, chunk]);
  const at = buffered.indexOf(10);
  if (at < 0) return;
  process.stdin.off("data", first);
  process.stdin.pause();
  const op = JSON.parse(buffered.subarray(0, at)).op || "launch";
  fs.appendFileSync(path.join(dir, "requests"), buffered.subarray(0, at + 1));
  const gate = path.join(dir, "gate-" + op);
  const pass = () => {
    if (fs.existsSync(gate)) return setTimeout(pass, 10);
    const child = cp.spawn(path.join(dir, "ssh.cut"), [], { stdio: ["pipe", "inherit", "inherit"] });
    child.stdin.on("error", () => {});
    child.stdin.write(buffered);
    process.stdin.pipe(child.stdin);
    child.on("exit", code => process.exit(code ?? 1));
  };
  if (fs.existsSync(gate)) fs.writeFileSync(path.join(dir, "held-" + op), "");
  pass();
});
`

func newCleanupEnv(t *testing.T) *syncEnv {
	t.Helper()
	t.Setenv("SUPERVISOR_CHECKOUT_DAYS", "")
	e := newSyncEnv(t)
	ssh := filepath.Join(e.host.Dir, "ssh")
	if err := os.Rename(ssh, filepath.Join(e.host.Dir, "ssh.cut")); err != nil {
		t.Fatal(err)
	}
	dir, _ := json.Marshal(e.host.Dir)
	writeFake(t, ssh, strings.Replace(gateSSH, "DIR", string(dir), 1))
	return e
}

// gate holds op until the returned func is called.
func (e *syncEnv) gate(op string) (release func()) {
	e.t.Helper()
	file := filepath.Join(e.host.Dir, "gate-"+op)
	if err := os.WriteFile(file, nil, 0600); err != nil {
		e.t.Fatal(err)
	}
	release = func() { _ = os.Remove(file) }
	e.t.Cleanup(release)
	return release
}

func (e *syncEnv) heldAt(op string) {
	e.t.Helper()
	e.until(op+" to be held", func() bool {
		_, err := os.Stat(filepath.Join(e.host.Dir, "held-"+op))
		return err == nil
	})
}

func (e *syncEnv) finished(prompt string) *Job {
	e.t.Helper()
	job := e.run(prompt)
	if result := e.final(job); result["status"] != "done" {
		e.t.Fatalf("job: %v", result)
	}
	return job
}

func ageJob(job *Job, days int) {
	job.mu.Lock()
	defer job.mu.Unlock()
	job.EndTime = time.Now().Add(-time.Duration(days) * 24 * time.Hour)
	job.StartTime = job.StartTime.Add(-time.Duration(days) * 24 * time.Hour)
}

func (e *syncEnv) hostPath(parts ...string) string {
	return filepath.Join(append([]string{e.host.Home, ".omp", "supervisor-host"}, parts...)...)
}

func (e *syncEnv) hasCheckout(job *Job) bool {
	_, err := os.Lstat(e.hostPath("checkouts", job.ID))
	return err == nil
}

func (e *syncEnv) managedCopies() int {
	found, _ := filepath.Glob(e.hostPath("repos", "*.git"))
	return len(found)
}

func keptReason(job *Job) string {
	job.mu.RLock()
	defer job.mu.RUnlock()
	return job.Sync.Kept.Text
}

func (e *syncEnv) checkouts(args map[string]any) []map[string]any {
	e.t.Helper()
	res, out := callTool(e.t, handleCheckouts, args)
	if res.IsError {
		e.t.Fatalf("checkouts: %v", out)
	}
	var rows []map[string]any
	for _, row := range out["checkouts"].([]any) {
		rows = append(rows, row.(map[string]any))
	}
	return rows
}

func (e *syncEnv) row(job *Job) map[string]any {
	e.t.Helper()
	rows := e.checkouts(map[string]any{})
	for _, row := range rows {
		if row["job_id"] == job.ID {
			return row
		}
	}
	e.t.Fatalf("no row for %s in %v", job.ID, rows)
	return nil
}

func steerError(t *testing.T, job *Job) string {
	t.Helper()
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "more"})
	if !res.IsError {
		t.Fatalf("steer was accepted: %v", out)
	}
	return errText(out)
}

func cleanInBackground() <-chan struct{} {
	done := make(chan struct{})
	goSync(func() {
		defer close(done)
		globalStore.cleanCheckouts()
	})
	return done
}

func TestCleanerRemovesOnlyOldAndLandedFinishedCheckouts(t *testing.T) {
	e := newCleanupEnv(t)
	old := e.finished("[write old.txt]")
	fresh := e.finished("[write fresh.txt]")
	landed := e.finished("[write landed.txt]")
	running := e.run("[hold]")
	e.held(running, 4)
	ageJob(old, 8)
	ageJob(fresh, 6)
	ageJob(running, 30)
	landed.mu.Lock()
	landed.Sync.Landed = true
	landed.mu.Unlock()

	globalStore.cleanCheckouts()

	for job, want := range map[*Job]bool{old: false, fresh: true, landed: false, running: true} {
		if e.hasCheckout(job) != want {
			t.Errorf("checkout of %q: exists=%v, want %v (%s)", job.Title, !want, want, keptReason(job))
		}
	}
	if e.branchFile(old, "old.txt") != "old.txt" {
		t.Error("the removed job's branch is gone")
	}
	_, result := callTool(t, handleResult, map[string]any{"job_id": old.ID})
	if syncOf(t, result)["removed"] == nil {
		t.Errorf("status does not say the checkout was removed: %v", result)
	}
	if e.managedCopies() != 1 {
		t.Errorf("managed copies with checkouts left: %d", e.managedCopies())
	}
}

func TestCheckoutAgeIsThatOfItsLatestContinuation(t *testing.T) {
	e := newCleanupEnv(t)
	first := e.finished("[write first.txt]")
	_, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write second.txt]"})
	next := e.job(out)
	e.final(next)
	ageJob(first, 30)

	globalStore.cleanCheckouts()
	if !e.hasCheckout(first) {
		t.Fatal("removed although its continuation was used just now")
	}

	ageJob(next, 8)
	globalStore.cleanCheckouts()
	if e.hasCheckout(first) || e.managedCopies() != 0 {
		t.Fatalf("checkout=%v managed copies=%d (%s)", e.hasCheckout(first), e.managedCopies(), keptReason(next))
	}
	for _, job := range []*Job{first, next} {
		message := steerError(t, job)
		if !strings.Contains(message, "was removed") || !strings.Contains(message, "supervisor/"+next.ID) {
			t.Errorf("steer after removal: %s", message)
		}
	}
	res, out := callTool(t, handleRun, map[string]any{"machine": e.host.Alias, "prompt": "x", "session_id": "fake-session-1", "resume_job_id": next.ID})
	if !res.IsError {
		t.Errorf("resume after removal: %v", out)
	}
}

func TestCheckoutGoesOnlyAfterItsWorkIsInTheSourceRepository(t *testing.T) {
	e := newCleanupEnv(t)
	late := e.finished("[write early.txt]")
	rejected := e.finished("[write rejected.txt]")
	sided := e.finished("[write sided.txt] [side]")
	extra := e.refs("refs/omp-supervisor/" + sided.ID + "/extra/")
	if extra == "" {
		t.Fatal("no extra commit was brought back")
	}
	syncRepoGit(t, e.hostPath("checkouts", sided.ID), "branch", "-qD", "side")
	ageJob(sided, 8)
	checkout := e.hostPath("checkouts", late.ID)
	writeRepoFile(t, checkout, "late.txt", "after the collection\n")
	syncRepoGit(t, e.repo, "update-ref", "-d", "refs/heads/supervisor/"+rejected.ID)
	ageJob(late, 8)
	ageJob(rejected, 8)

	globalStore.cleanCheckouts()

	if e.hasCheckout(late) || e.hasCheckout(rejected) {
		t.Fatalf("not removed: %s / %s", keptReason(late), keptReason(rejected))
	}
	if e.hasCheckout(sided) || e.refs("refs/omp-supervisor/"+sided.ID+"/extra/") != extra {
		t.Errorf("checkout=%v, extras %q, want %q to stay", e.hasCheckout(sided), e.refs("refs/omp-supervisor/"+sided.ID+"/extra/"), extra)
	}
	if got := e.branchFile(late, "late.txt"); got != "after the collection" {
		t.Errorf("late work: %q", got)
	}
	if got := e.refs("refs/heads/supervisor/" + rejected.ID); got != "" {
		t.Errorf("the branch the user deleted is back: %s", got)
	}
}

func TestCheckoutThatCannotBeEmptiedStays(t *testing.T) {
	for _, tc := range []struct {
		name   string
		spoil  func(e *syncEnv, job *Job)
		reason string
	}{
		{"source repository gone", func(e *syncEnv, _ *Job) {
			if err := os.Rename(e.repo, e.repo+"-moved"); err != nil {
				t.Fatal(err)
			}
		}, "source repository"},
		{"collection fails", func(e *syncEnv, _ *Job) { e.cut("sync_collect", "connection reset") }, "connection reset"},
		{"work only in the checkout", func(e *syncEnv, job *Job) {
			checkout := e.hostPath("checkouts", job.ID)
			tree := filepath.Join(e.t.TempDir(), "tree")
			syncRepoGit(e.t, checkout, "worktree", "add", "-q", "--detach", tree)
			writeRepoFile(e.t, tree, "only-here.txt", "x\n")
		}, "cannot be brought back"},
		{"a repository of its own", func(e *syncEnv, job *Job) {
			inner := filepath.Join(e.hostPath("checkouts", job.ID), "inner")
			syncRepoGit(e.t, e.host.Home, "init", "-q", inner)
			writeRepoFile(e.t, inner, "a.txt", "x\n")
			syncRepoGit(e.t, inner, "add", "a.txt")
			syncRepoGit(e.t, inner, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "inner")
		}, "cannot be brought back"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newCleanupEnv(t)
			job := e.finished("[write kept.txt]")
			tc.spoil(e, job)
			ageJob(job, 8)

			// The second run meets what the first one's collection left behind.
			globalStore.cleanCheckouts()
			globalStore.cleanCheckouts()

			if !e.hasCheckout(job) {
				t.Fatal("the checkout was removed")
			}
			if stays, _ := e.row(job)["stays"].(string); !strings.Contains(stays, tc.reason) {
				t.Errorf("listed reason %q, want %q in it", stays, tc.reason)
			}
		})
	}
}

func TestCheckoutOnAnAbsentHostIsListedAndTriedAgain(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write kept.txt]")
	ageJob(job, 8)
	e.cut("sync_list", "no route to host")

	globalStore.cleanCheckouts()
	rows := e.checkouts(map[string]any{})
	if len(rows) != 1 || rows[0]["host"] != e.host.Alias || !strings.Contains(rows[0]["error"].(string), "no route to host") {
		t.Fatalf("rows: %v", rows)
	}
	if !e.hasCheckout(job) {
		t.Fatal("removed while the host was away")
	}

	e.uncut("sync_list")
	globalStore.cleanCheckouts()
	if e.hasCheckout(job) {
		t.Fatalf("not tried again: %s", keptReason(job))
	}
}

func TestCheckoutCleanerRunsByItself(t *testing.T) {
	e := newCleanupEnv(t)
	oldDelay, oldInterval := hourlyDelay, hourlyInterval
	t.Cleanup(func() { hourlyDelay, hourlyInterval = oldDelay, oldInterval })
	hourlyDelay, hourlyInterval = 10*time.Millisecond, 10*time.Millisecond
	job := e.finished("[write kept.txt]")
	e.cut("sync_list", "no route to host")
	ageJob(job, 8)

	t.Cleanup(startHourly())
	e.until("a run against the absent host", func() bool { return e.ops("sync_list") >= 1 })
	e.uncut("sync_list")
	e.until("a later run to remove the checkout", func() bool { return !e.hasCheckout(job) })
}

func TestCleanerTouchesNothingThatIsNotItsOwnCheckout(t *testing.T) {
	e := newCleanupEnv(t)
	swapped := e.finished("[write a.txt]")
	linked := e.finished("[write b.txt]")
	foreign := e.finished("[write c.txt]")
	victim := t.TempDir()
	writeRepoFile(t, victim, "precious", "precious\n")
	stranger := e.hostPath("checkouts", "stranger")
	if err := os.MkdirAll(stranger, 0700); err != nil {
		t.Fatal(err)
	}
	writeRepoFile(t, stranger, "mine", "x\n")
	replace := func(job *Job) {
		path := e.hostPath("checkouts", job.ID)
		if err := os.Rename(path, path+"-aside"); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(victim, path); err != nil {
			t.Fatal(err)
		}
	}
	replace(linked)
	marker := e.hostPath("jobs", foreign.ID+".json")
	writeRepoFile(t, e.hostPath("jobs"), foreign.ID+".json", `{"hub_id":"another-hub","job_id":"`+foreign.ID+`","repo_key":"k"}`)
	ageJob(linked, 8)
	ageJob(foreign, 8)

	globalStore.cleanCheckouts()

	// Only the swapped one is due now, so it is its removal that gets held.
	ageJob(linked, -30)
	ageJob(foreign, -30)
	ageJob(swapped, 8)
	release := e.gate("sync_remove")
	done := cleanInBackground()
	e.heldAt("sync_remove")
	replace(swapped)
	release()
	<-done
	if kept := keptReason(swapped); !strings.Contains(kept, "not a folder") {
		t.Errorf("the swapped path was not refused by the removal: %q", kept)
	}

	for name, path := range map[string]string{
		"the target of a symlink":        filepath.Join(victim, "precious"),
		"a folder without a marker":      filepath.Join(stranger, "mine"),
		"a symlink in place of checkout": e.hostPath("checkouts", linked.ID),
		"a path swapped after listing":   e.hostPath("checkouts", swapped.ID),
		"another hub's checkout":         filepath.Join(e.hostPath("checkouts", foreign.ID), "c.txt"),
		"another hub's marker":           marker,
	} {
		if _, err := os.Lstat(path); err != nil {
			t.Errorf("%s did not survive: %v", name, err)
		}
	}
	for _, job := range []*Job{swapped, linked, foreign} {
		job.mu.RLock()
		if !job.Sync.Removed.IsZero() {
			t.Errorf("job %s is recorded as removed", job.Title)
		}
		job.mu.RUnlock()
	}
}

func TestJobContinuedBetweenListingAndDeleteKeepsItsCheckout(t *testing.T) {
	e := newCleanupEnv(t)
	first := e.finished("[write first.txt]")
	ageJob(first, 8)
	release := e.gate("sync_list")
	done := cleanInBackground()
	e.heldAt("sync_list")

	res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write second.txt]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	e.final(e.job(out))
	release()
	<-done

	if !e.hasCheckout(first) {
		t.Fatal("the continued job's checkout was removed")
	}
}

func TestJobCannotBeContinuedWhileItsCheckoutIsRemoved(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write first.txt]")
	ageJob(job, 8)
	release := e.gate("sync_collect")
	done := cleanInBackground()
	e.heldAt("sync_collect")

	if message := steerError(t, job); !strings.Contains(message, "being removed") {
		t.Errorf("steer during removal: %s", message)
	}
	res, out := callTool(t, handleCheckouts, map[string]any{"remove": job.ID})
	if !res.IsError || !strings.Contains(errText(out), "already being removed") {
		t.Errorf("a second removal: %v", out)
	}
	release()
	<-done
	if e.hasCheckout(job) {
		t.Fatalf("not removed: %s", keptReason(job))
	}
}

func TestRemovingTheLastCheckoutDoesNotBreakAnArrivingJob(t *testing.T) {
	t.Run("already transferring", func(t *testing.T) {
		e := newCleanupEnv(t)
		old := e.finished("[write old.txt]")
		release := e.gate("sync_receive")
		writeRepoFile(t, e.repo, "newer.txt", "x\n")
		arriving := e.run("[write arriving.txt]")
		e.heldAt("sync_receive")

		if res, out := callTool(t, handleCheckouts, map[string]any{"remove": old.ID}); res.IsError {
			t.Fatalf("remove: %v", out)
		}
		release()
		if result := e.final(arriving); result["status"] != "done" {
			t.Fatalf("arriving job: %v", result)
		}
	})
	t.Run("starting during the removal", func(t *testing.T) {
		e := newCleanupEnv(t)
		old := e.finished("[write old.txt]")
		release := e.gate("sync_remove")
		removed := make(chan *mcp.CallToolResult, 1)
		goSync(func() {
			req := mcp.CallToolRequest{}
			req.Params.Arguments = map[string]any{"remove": old.ID}
			res, _ := handleCheckouts(context.Background(), req)
			removed <- res
		})
		e.heldAt("sync_remove")
		writeRepoFile(t, e.repo, "newer.txt", "x\n")
		arriving := e.run("[write arriving.txt]")
		time.Sleep(500 * time.Millisecond)
		if asked := e.ops("sync_have"); asked != 1 {
			t.Errorf("the arriving job asked the host what it holds during the removal: %d", asked)
		}
		release()
		if res := <-removed; res.IsError {
			t.Fatalf("remove: %v", res.Content)
		}
		if result := e.final(arriving); result["status"] != "done" {
			t.Fatalf("arriving job: %v", result)
		}
	})
}

func TestCheckoutsToolListsAndRemovesByTheRules(t *testing.T) {
	e := newCleanupEnv(t)
	args := e.args("[write mine.txt]")
	args["root_session_id"] = "root-a"
	_, receipt := callTool(t, handleRun, args)
	mine := e.job(receipt)
	e.final(mine)
	running := e.run("[hold]")
	e.held(running, 2)

	row := e.row(mine)
	removes, err := time.Parse(time.RFC3339, row["removes_at"].(string))
	if err != nil || time.Until(removes) < 6*24*time.Hour || time.Until(removes) > 7*24*time.Hour {
		t.Errorf("removes_at %v", row["removes_at"])
	}
	if row["host"] != e.host.Alias || row["repo"] != e.repo || row["bytes"].(float64) <= 0 || row["age"] == nil {
		t.Errorf("row: %v", row)
	}
	if stays, _ := e.row(running)["stays"].(string); !strings.Contains(stays, "running") {
		t.Errorf("running job: %v", e.row(running))
	}

	refused := func(args map[string]any, want string) {
		t.Helper()
		res, out := callTool(t, handleCheckouts, args)
		if !res.IsError || !strings.Contains(errText(out), want) {
			t.Errorf("%v: %v, want %q", args, out, want)
		}
	}
	refused(map[string]any{"remove": running.ID}, "still running")
	refused(map[string]any{"remove": "sub_none"}, "not found")
	refused(map[string]any{"remove": mine.ID, "caller_root_session_id": "root-b", "caller_session_id": "root-b"}, "not a parent")
	if !e.hasCheckout(mine) || !e.hasCheckout(running) {
		t.Fatal("a refused removal removed something")
	}

	policy := filepath.Join(t.TempDir(), "policy.json")
	writeRepoFile(t, filepath.Dir(policy), "policy.json", `{"callers":{"narrow":{"token_sha256":["`+tokenDigest("tok-narrow")+`"],"ops":["checkouts"],"machines":["other-*"]}}}`)
	t.Setenv("SUPERVISOR_POLICY_FILE", policy)
	ts := policyServer(t)
	listed := callAs(t, ts, "tok-narrow", "checkouts", map[string]any{})
	if listed["count"] != float64(0) {
		t.Errorf("a host the policy refuses is listed: %v", listed)
	}
	if denied := callAs(t, ts, "tok-narrow", "checkouts", map[string]any{"remove": mine.ID}); !strings.Contains(errText(denied), "may not launch on machine") {
		t.Errorf("remove on a refused host: %v", denied)
	}
	t.Setenv("SUPERVISOR_POLICY_FILE", "")

	res, out := callTool(t, handleCheckouts, map[string]any{"remove": mine.ID, "caller_root_session_id": "root-a"})
	if res.IsError || out["removed"] != true || e.hasCheckout(mine) {
		t.Fatalf("remove by its parent: %v", out)
	}
	if rows := e.checkouts(map[string]any{}); len(rows) != 1 {
		t.Errorf("rows after the removal: %v", rows)
	}
}

func TestCheckoutTheHubDoesNotKnowIsListedAndKept(t *testing.T) {
	e := newCleanupEnv(t)
	forgotten := e.finished("[write a.txt]")
	known := e.finished("[write b.txt]")
	ageJob(forgotten, 8)
	ageJob(known, 8)
	globalStore.mu.Lock()
	delete(globalStore.jobs, forgotten.ID)
	globalStore.mu.Unlock()

	if row := e.row(forgotten); !strings.Contains(row["stays"].(string), "no record") {
		t.Errorf("row: %v", row)
	}
	globalStore.cleanCheckouts()
	if !e.hasCheckout(forgotten) || e.hasCheckout(known) {
		t.Fatalf("forgotten=%v known=%v", e.hasCheckout(forgotten), e.hasCheckout(known))
	}
}

// uncollected runs a job whose work could not be collected within the limit.
func (e *syncEnv) uncollected(prompt string) *Job {
	e.t.Helper()
	syncCollectLimit = 500 * time.Millisecond
	e.cut("sync_collect", "connection reset")
	job := e.run(prompt)
	view := syncOf(e.t, e.final(job))
	if view["error"] == nil || view["branch"] != nil {
		e.t.Fatalf("the work was collected: %v", view)
	}
	e.uncut("sync_collect")
	syncCollectLimit = time.Minute
	return job
}

func (e *syncEnv) view(job *Job) map[string]any {
	e.t.Helper()
	_, result := callTool(e.t, handleResult, map[string]any{"job_id": job.ID})
	return syncOf(e.t, result)
}

func TestCleanerCollectsAFinishedJobWhoseCollectionFailed(t *testing.T) {
	for name, live := range map[string]bool{"omp ended": false, "omp may still run": true} {
		t.Run(name, func(t *testing.T) {
			e := newCleanupEnv(t)
			job := e.uncollected("[write kept.txt]")
			job.mu.Lock()
			job.Sync.HostLive = live
			job.mu.Unlock()
			stops := e.ops("job_stop")

			globalStore.cleanCheckouts()

			view := e.view(job)
			if view["error"] != nil || view["branch"] != "supervisor/"+job.ID || e.branchFile(job, "kept.txt") == "" {
				t.Fatalf("not collected: %v", view)
			}
			if !e.hasCheckout(job) {
				t.Fatal("a checkout that is not due was removed")
			}
			if got := e.ops("job_stop") - stops; (got > 0) != live {
				t.Errorf("job_stop ran %d times", got)
			}
		})
	}
}

func TestRemovalRecordsWhatItCollected(t *testing.T) {
	for name, tc := range map[string]struct {
		prompt  string
		changed bool
	}{"work": {"[write kept.txt]", true}, "nothing": {"hello", false}} {
		t.Run(name, func(t *testing.T) {
			e := newCleanupEnv(t)
			job := e.uncollected(tc.prompt)
			if tc.changed {
				// As a collection that fetched the result and failed to make the branch leaves it.
				job.mu.RLock()
				st := *job.Sync
				job.mu.RUnlock()
				target, err := syncTarget(job.Machine)
				if err != nil {
					t.Fatal(err)
				}
				collected, err := collectOnce(context.Background(), job, target, &st, false)
				if err != nil {
					t.Fatal(err)
				}
				syncRepoGit(t, e.repo, "update-ref", "-d", "refs/heads/"+collected.branch)
			}
			id := job.ID

			res, out := callTool(t, handleCheckouts, map[string]any{"remove": id})

			if res.IsError {
				t.Fatalf("remove: %v", out)
			}
			view := e.view(job)
			if view["error"] != nil || view["changed"] != tc.changed {
				t.Fatalf("view: %v", view)
			}
			if branch, _ := view["branch"].(string); (branch != "") != tc.changed {
				t.Errorf("branch = %q", branch)
			}
		})
	}
}

func TestCheckoutWhoseRemovalBeganIsRemoved(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write kept.txt]")
	ageJob(job, 8)
	e.cut("sync_collect", `{"type":"error","op":"sync_collect","code":"checkout_removed","message":"its removal has begun","final":true}`)

	globalStore.cleanCheckouts()

	if e.hasCheckout(job) {
		t.Fatalf("stays: %s", keptReason(job))
	}
}

func TestCheckoutDaysSetThePeriod(t *testing.T) {
	e := newCleanupEnv(t)
	t.Setenv("SUPERVISOR_CHECKOUT_DAYS", "2")
	young, old := e.finished("[write a.txt]"), e.finished("[write b.txt]")
	ageJob(young, 1)
	ageJob(old, 3)

	globalStore.cleanCheckouts()

	if !e.hasCheckout(young) || e.hasCheckout(old) {
		t.Fatalf("young kept=%v old kept=%v", e.hasCheckout(young), e.hasCheckout(old))
	}
}

func TestCheckoutsOfAHostTheHubHasNoJobForAreListed(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write a.txt]")
	globalStore.mu.Lock()
	delete(globalStore.jobs, job.ID)
	globalStore.mu.Unlock()

	rows := e.checkouts(map[string]any{})

	if len(rows) != 1 || rows[0]["job_id"] != job.ID || !strings.Contains(fmt.Sprint(rows[0]["stays"]), "no record") {
		t.Fatalf("rows: %v", rows)
	}
}

func TestCheckoutRowOfAContinuedJobNamesItsFolderAndUnmeasuredSize(t *testing.T) {
	var entry hostListed
	if err := json.Unmarshal([]byte(`{"job_id":"sub_first","bytes":null}`), &entry); err != nil {
		t.Fatal(err)
	}
	later := &Job{ID: "sub_later", Status: "done", EndTime: time.Now(), Sync: &jobSync{syncPlan: syncPlan{CheckoutID: "sub_first"}}}

	data, err := json.Marshal(checkoutRow("host", entry, []*Job{later}))

	if err != nil || !strings.Contains(string(data), `"checkout_id":"sub_first"`) || !strings.Contains(string(data), `"bytes":null`) {
		t.Errorf("row: %s %v", data, err)
	}
}

func TestCleanerAsksForNoSizes(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write a.txt]")
	ageJob(job, 8)
	requests := func() string {
		data, _ := os.ReadFile(filepath.Join(e.host.Dir, "requests"))
		return string(data)
	}

	globalStore.cleanCheckouts()

	if got := requests(); !strings.Contains(got, `"op":"sync_list"`) || !strings.Contains(got, `"sizes":false`) {
		t.Errorf("requests: %s", got)
	}
}

func TestARefusedRemovalDoesNotNameAHiddenHost(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.run("[write mine.txt]")
	e.final(job)
	machines := os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE")
	data, err := os.ReadFile(machines)
	if err != nil {
		t.Fatal(err)
	}
	var entries map[string]any
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatal(err)
	}
	entries["bastion"] = map[string]any{"sshHost": "bastion", "command": "true", "home": "/home/x", "policy": hidden()}
	writeMachines, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(machines, writeMachines, 0600); err != nil {
		t.Fatal(err)
	}
	writeFake(t, filepath.Join(e.host.Dir, "ssh"), "#!/bin/sh\n[ \"$1\" = -G ] && exit 0\necho 'ssh: connect to host bastion port 22: Connection refused' >&2\nexit 255\n")
	sshResolutions.Clear()

	res, out := callTool(t, handleCheckouts, map[string]any{"remove": job.ID})
	if text := errText(out); !res.IsError || !strings.Contains(text, "stays") || strings.Contains(text, "bastion") {
		t.Fatalf("remove: %v", out)
	}
}
