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
	e.up()
	time.Sleep(5 * holdRetryDelayMax)
	if status, phase := syncState(job); status != "running" || phase != "waiting for host" || e.ops("sync_receive") != 0 {
		t.Fatalf("while stopping: %s %q", status, phase)
	}
}

func TestAStoppingHubRecordsNoFailureToStart(t *testing.T) {
	newTestStores(t)
	job := &Job{ID: "sub_start", Status: "running", Sync: &jobSync{Phase: syncPreparing}}
	globalStore.add(job)
	stopHub(t)
	globalStore.settlePrepare(job, errGatewayClosed)
	job.mu.RLock()
	defer job.mu.RUnlock()
	if job.Status != "running" || job.Sync.Pending != nil || job.Report != "" {
		t.Fatalf("recorded: %s %q", job.Status, job.Report)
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
	time.Sleep(time.Second)
	if launches := e.ops("launch"); launches != 1 {
		t.Fatalf("resumed while stopping: %d launches %v", launches, e.opOrder())
	}
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
}
