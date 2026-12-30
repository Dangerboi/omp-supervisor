package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// stopHub makes the hub one that is stopping until the test ends.
func stopHub(t *testing.T) {
	hubStopping.Store(true)
	t.Cleanup(func() { hubStopping.Store(false) })
}

func TestAStoppingHubLeavesAFollowUpPending(t *testing.T) {
	dir := newTestStores(t)
	globalStore.add(&Job{ID: "sub_done", Status: "done", CWD: dir, SessionID: "01a037dd-8b65-7000-8000-000000000017", EndTime: time.Now()})
	stopHub(t)
	_, payload := callTool(t, handleSchedule, map[string]any{"job_id": "sub_done", "prompt": "follow up"})
	if payload["status"] != "pending" {
		t.Fatalf("follow-up: %v", payload)
	}
}

// Claimed before the stop began, and refused because of it.
func TestAFollowUpRefusedByAStoppingHubStaysPending(t *testing.T) {
	newTestStores(t)
	sch := &Schedule{ID: "sch_1", TargetJobID: "sub_x", Status: "pending"}
	globalSchedules.items[sch.ID] = sch
	claimed := globalSchedules.claimPending("sub_x", false)
	stopHub(t)
	globalSchedules.markFired(claimed[0], "", errors.New("the Supervisor is stopping"))
	if stored := globalSchedules.get(sch.ID); stored.Status != "pending" || stored.Error != "" {
		t.Fatalf("follow-up: %s %q", stored.Status, stored.Error)
	}
}

func TestAStoppingHubStartsNoCronRun(t *testing.T) {
	for _, c := range []string{"due while stopping", "refused because the stop began"} {
		t.Run(c, func(t *testing.T) {
			h := newCronHarness(t)
			id := h.create(map[string]any{"name": "news", "prompt": "x", "schedule": "every 2m"})
			next := h.cron(id).NextRunAt
			if c == "due while stopping" {
				stopHub(t)
			} else {
				cronStartJob = func(jobSpec) (*Job, error) {
					stopHub(t)
					return nil, errors.New("the Supervisor is stopping")
				}
			}
			h.now = h.now.Add(2 * time.Minute)
			globalCrons.tick()
			h.reload()
			if after := h.cron(id); len(after.History) != 0 || after.RunCount != 0 || !after.NextRunAt.Equal(next) || h.startedCount() != 0 {
				t.Fatalf("cron: %+v", after)
			}
		})
	}
}

func TestAStoppingHubKeepsAHeldJobWaiting(t *testing.T) {
	e := newHoldEnv(t)
	e.down()
	job, _ := e.launchHeld(e.host.Alias, nil)
	stopHub(t)
	seen := e.ops("hello")
	e.up()
	// The host answers these tries, and a stopping hub starts nothing with the answer.
	e.until("two more tries", func() bool { return e.ops("hello") >= seen+2 })
	if status, phase := syncState(job); status != "running" || phase != "waiting for host" || e.ops("sync_receive") != 0 {
		t.Fatalf("while stopping: %s %q", status, phase)
	}
}

func TestAStoppingHubRecordsNoFailureToStart(t *testing.T) {
	e := newSyncEnv(t)
	release := e.gate("sync_receive")
	job := e.run("[write kept.txt]")
	e.heldAt("sync_receive")
	stopHub(t)
	e.cut("sync_receive", hostRefusal("sync_receive", "host_error"))
	release()
	// The start has failed and been dealt with once no task is left.
	e.awaitTasks()
	if status, _ := syncState(job); status != "running" || e.ops("sync_receive") != 1 {
		t.Fatalf("recorded: %s after %d transfers", status, e.ops("sync_receive"))
	}
	if _, out := callTool(t, handleResult, map[string]any{"job_id": job.ID}); out["report"] != nil && out["report"] != "" {
		t.Fatalf("report: %v", out["report"])
	}
}

func TestAStoppingHubResumesNoQuotaWait(t *testing.T) {
	base := newTestStores(t)
	t.Cleanup(func() { stopQuotaTestTimers(globalStore) })
	job := pausedQuotaJob("sub_quota_stopping", filepath.Join(base, "removed"), time.Now(), time.Now().Add(time.Hour))
	job.LogPath = filepath.Join(base, job.ID+".log")
	globalStore.add(job)
	stopHub(t)
	globalStore.resumeAfterQuota(job)
	job.mu.RLock()
	defer job.mu.RUnlock()
	if job.Status != "running" || job.Retry == nil {
		t.Fatalf("status=%s report=%q", job.Status, job.Report)
	}
}

func TestAStoppingHubReconnectsNothing(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("hold")
	e.reconnecting(job)
	stopHub(t)
	if err := os.Remove(filepath.Join(e.host.Dir, "cut-job_state")); err != nil {
		t.Fatal(err)
	}
	// The reconnecting ends at its next try, with no task left.
	e.awaitTasks()
	if launches := e.ops("launch"); launches != 1 {
		t.Fatalf("resumed while stopping: %d launches %v", launches, e.opOrder())
	}
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
}
