package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSteerAfterARemovalFailedPartwayIsRefused(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write kept.txt]")
	e.cut("sync_remove", `{"type":"error","op":"sync_remove","code":"host_error","message":"EACCES: permission denied"}`)
	if res, out := callTool(t, handleCheckouts, map[string]any{"remove": job.ID}); !res.IsError {
		t.Fatalf("remove: %v", out)
	}

	if got := steerError(t, job); !strings.Contains(got, "removal") || !strings.Contains(got, "supervisor/"+job.ID) {
		t.Fatalf("steer: %s", got)
	}

	// The job is not due by its age, and the removal that began is finished all the same.
	e.uncut("sync_remove")
	globalStore.cleanCheckouts()
	if e.hasCheckout(job) {
		t.Fatalf("stays: %s", keptReason(job))
	}
}

func TestSteerAfterARemovalTheHostRefusedGoesOn(t *testing.T) {
	e := newCleanupEnv(t)
	job := e.finished("[write kept.txt]")
	e.cut("sync_remove", hostRefusal("sync_remove", "busy"))
	if res, out := callTool(t, handleCheckouts, map[string]any{"remove": job.ID}); !res.IsError {
		t.Fatalf("remove: %v", out)
	}
	out := e.steer(job, "go on")
	e.final(e.job(out))
}

func TestLateCollectionAfterAResetBelowTheSetupCommit(t *testing.T) {
	e := newCleanupEnv(t)
	writeRepoFile(t, e.repo, "tracked.txt", "one\n")
	syncRepoGit(t, e.repo, "add", "tracked.txt")
	syncRepoGit(t, e.repo, "commit", "-qm", "tracked")
	e.configure(map[string]any{"setup": "echo two >> tracked.txt"})
	job := e.uncollected("[reset]")

	globalStore.cleanCheckouts()

	if view := e.view(job); view["error"] != nil || view["branch"] != "supervisor/"+job.ID {
		t.Fatalf("not collected: %v", view)
	}
	syncRepoGit(t, e.repo, "rev-parse", "--verify", syncRefPrefix+job.ID+"/setup^{commit}")
}

func TestWorkCollectedLateWaitsAndTellsTheParent(t *testing.T) {
	registry, err := newAgentRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	keepHubGlobals(t)
	globalAgents = registry
	parent, _, err := registry.register(registration{Name: "parent", Harness: "omp", SessionID: "parent-session"}, "")
	if err != nil {
		t.Fatal(err)
	}
	e := newCleanupEnv(t)
	// Work that would land by itself, had it come back in time.
	e.configure(map[string]any{"land": nil})
	syncCollectLimit = 500 * time.Millisecond
	e.cut("sync_collect", "connection reset")
	args := e.args("[write kept.txt]")
	args["parent_session_id"] = "parent-session"
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	if view := syncOf(t, e.final(job)); view["error"] == nil || view["branch"] != nil {
		t.Fatalf("the work was collected: %v", view)
	}
	e.uncut("sync_collect")
	syncCollectLimit = time.Minute

	globalStore.cleanCheckouts()

	view := e.view(job)
	landing, _ := view["landing"].(map[string]any)
	if landing["state"] != landWaiting || landing["reason"] != "collected late" || view["landed"] != false {
		t.Fatalf("view: %v", view)
	}
	queue := registry.get(parent.ID).Queue
	told := slices.DeleteFunc(slices.Clone(queue), func(sent *Delivery) bool { return !strings.Contains(sent.Text, "supervisor/"+job.ID) })
	if len(told) != 1 {
		t.Fatalf("the parent was not told: %v", queue)
	}
}

func TestRemovingACheckoutKeepsTheRepoOfAnArrivingJob(t *testing.T) {
	e := newCleanupEnv(t)
	old := e.finished("[write old.txt]")
	release := e.gate("sync_receive")
	writeRepoFile(t, e.repo, "newer.txt", "x\n")
	arriving := e.run("[write arriving.txt]")
	e.heldAt("sync_receive")

	// The only checkout the host has of this repository goes, and with the last one the copy would.
	if res, out := callTool(t, handleCheckouts, map[string]any{"remove": old.ID}); res.IsError {
		t.Fatalf("remove: %v", out)
	}

	release()
	// Its bundle builds on the host's copy of the repository, which the removal had to leave.
	if result := e.final(arriving); result["status"] != "done" || e.branchFile(arriving, "arriving.txt") != "arriving.txt" {
		t.Fatalf("the arriving job: %v", result)
	}
}

func TestQuotaResumeRefusedByPolicyEndsAtOnce(t *testing.T) {
	e := newSyncEnv(t)
	job := e.run("[quota]")
	e.quotaPaused(job)
	writePolicy(t, `{"anonymous":{"machines":["other-*"]}}`)

	globalStore.resumeAfterQuota(job)

	if _, phase := syncState(job); phase == syncReconnecting {
		t.Fatal("a refusal by policy is retried as a lost connection")
	}
	job.mu.RLock()
	report := job.Report
	job.mu.RUnlock()
	if !strings.Contains(report, "may not launch on machine") || strings.Contains(report, "connection") {
		t.Fatalf("report: %q", report)
	}
	writePolicy(t, `{}`)
	e.final(job)
}

func TestReconnectRefusedByPolicyEndsAtOnce(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("")
	e.reconnecting(job)
	writePolicy(t, `{"anonymous":{"machines":["other-*"]}}`)
	job.mu.RLock()
	before := job.Sync.Attempts
	job.mu.RUnlock()
	e.uncut("job_state")

	e.until("the job to stop reconnecting", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.Sync.Phase != syncReconnecting || job.Sync.Attempts > before+4
	})

	job.mu.RLock()
	phase, report := job.Sync.Phase, job.Report
	job.mu.RUnlock()
	if phase == syncReconnecting || !strings.Contains(report, "may not launch on machine") {
		t.Fatalf("phase %q, report %q", phase, report)
	}
	writePolicy(t, `{}`)
	e.final(job)
}

func TestRunGivesUpBeforeThePluginDoes(t *testing.T) {
	e := newSyncEnv(t)
	scanner := filepath.Join(t.TempDir(), "gitleaks")
	if err := os.WriteFile(scanner, []byte("#!/bin/sh\nexec sleep 8\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_GITLEAKS", scanner)
	e.configure(map[string]any{"land": "branch", "secret_scan": nil, "check": nil})
	syncLaunchLimit = 2 * time.Second
	start := time.Now()

	res, out := callTool(t, handleRun, e.args("x"))

	if !res.IsError || !strings.Contains(errText(out), "did not finish within 2s") || time.Since(start) > 6*time.Second {
		t.Fatalf("after %s: %v", time.Since(start), out)
	}
	if got := e.refs("refs/omp-supervisor/"); got != "" || e.ops("sync_receive") != 0 {
		t.Fatalf("a launch given up left %q", got)
	}
}

func TestAGatewayPortGivenUpSendsTheJobThroughOneReconnect(t *testing.T) {
	e := newAccessEnv(t, newReconnectEnv(t).syncEnv, nil)
	job := e.start("[hold]", accessModel)
	e.until("the first omp to take its prompt", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.rpc != nil && job.Sync.Unsent == "" && job.SessionID != ""
	})
	held := e.forwards()[0]
	addr := strings.TrimPrefix(held, "127.0.0.1:0:")
	m := globalModelGateway
	m.procMu.Lock()
	m.stop(m.gateway, 5*time.Second)
	taken, err := net.Listen("tcp", addr)
	m.procMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	go func() {
		for {
			conn, err := taken.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	for range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := m.Acquire(ctx, "job_new", []string{accessModel})
		cancel()
		if err == nil {
			defer m.Revoke("job_new")
			break
		}
	}

	result := e.final(job)
	forwards := e.forwards()
	if result["status"] != "done" || len(forwards) != 2 || forwards[1] == held || len(e.launches()) != 2 {
		t.Fatalf("result: %v, forwards: %v", result, forwards)
	}
}
