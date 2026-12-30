package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

func (e *syncEnv) keyed(prompt, key string) map[string]any {
	args := e.args(prompt)
	args["idempotency_key"] = key
	return args
}

func (e *syncEnv) giveUp(key string) {
	e.t.Helper()
	if res, out := callTool(e.t, handleCancel, map[string]any{"idempotency_key": key}); res.IsError || out["canceled"] != true {
		e.t.Fatalf("cancel: %v", out)
	}
}

func TestALaunchGivenUpByItsKeyStartsNothing(t *testing.T) {
	refused := func(t *testing.T, e *syncEnv, key string) {
		t.Helper()
		if res, out := callTool(t, handleRun, e.keyed("never", key)); !res.IsError || !strings.Contains(out["__error_text"].(string), "was canceled") {
			t.Fatalf("run: %v", out)
		}
	}
	t.Run("before it arrives", func(t *testing.T) {
		e := newSyncEnv(t)
		e.giveUp("early")
		refused(t, e, "early")
		if len(globalStore.jobs) != 0 {
			t.Fatal("a job was launched")
		}
	})
	t.Run("after it started", func(t *testing.T) {
		e := newSyncEnv(t)
		res, receipt := callTool(t, handleRun, e.keyed("[hold]", "late"))
		if res.IsError {
			t.Fatalf("run: %v", receipt)
		}
		job := e.job(receipt)
		e.holding(job, 1)
		e.giveUp("late")
		if result := e.final(job); result["status"] != "canceled" {
			t.Fatalf("result: %v", result)
		}
		refused(t, e, "late")
	})
	t.Run("while it launches", func(t *testing.T) {
		e := newSyncEnv(t)
		reached, release := make(chan struct{}, 8), make(chan struct{})
		loadMachineModels = func(context.Context, *remoteMachine, bool) (machineModels, error) {
			reached <- struct{}{}
			<-release
			return machineModels{Catalog: []ompModel{{Provider: "anthropic", ID: "claude-haiku-5-5", Selector: "anthropic/claude-haiku-5-5"}}}, nil
		}
		forgetModels()
		type answer struct{ receipt map[string]any }
		done := make(chan answer)
		go func() {
			_, receipt := callTool(t, handleRun, e.keyed("[hold]", "during"))
			done <- answer{receipt}
		}()
		await(t, "the launch to be under way", reached)
		e.giveUp("during")
		close(release)
		job := e.job((<-done).receipt)
		if result := e.final(job); result["status"] != "canceled" {
			t.Fatalf("result: %v", result)
		}
	})
}

func TestAnAttachedJobNobodyReadsIsEnded(t *testing.T) {
	keepHubGlobals(t)
	attachedUnread, attachedLook = 1500*time.Millisecond, 20*time.Millisecond
	start := func(t *testing.T, attached bool) (*syncEnv, *Job) {
		e := newLandEnv(t)
		args := e.args("[hold]")
		args["sync"] = map[string]any{"land": "apply", "attached": attached}
		args["root_session_id"], args["parent_session_id"] = "parent", "parent"
		job := e.applying(args)
		return e, job
	}
	unread := func(t *testing.T, e *syncEnv, job *Job) {
		t.Helper()
		result := e.final(job)
		if result["status"] != "canceled" || !strings.Contains(strings.Join(noteTexts(job.Sync.Warnings), " "), "No session read this job") {
			t.Fatalf("result: %v", result)
		}
	}
	t.Run("unread", func(t *testing.T) {
		e, job := start(t, true)
		unread(t, e, job)
	})
	t.Run("read, then not", func(t *testing.T) {
		e, job := start(t, true)
		for range 30 {
			time.Sleep(100 * time.Millisecond)
			callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
		}
		if status, _ := syncState(job); status != "running" {
			t.Fatalf("ended while its session read it: %s", status)
		}
		unread(t, e, job)
	})
	t.Run("after a restart", func(t *testing.T) {
		keepHubGlobals(t)
		attachedUnread = time.Hour
		e, job := start(t, true)
		e.holding(job, 1)
		attachedUnread = 1500 * time.Millisecond
		// The host does not answer, so the job would reconnect until its limit.
		e.cut("job_state", "connection reset")
		unread(t, e, e.restart(job))
	})
	t.Run("a follow-up, attached once read", func(t *testing.T) {
		e := newLandEnv(t)
		args := e.args("[write first.txt]")
		// With an agent, as a moved spawn has, its continuation is launched in the background.
		args["sync"] = map[string]any{"land": "apply", "attached": true, "agent": map[string]any{"name": "helper"}}
		args["root_session_id"], args["parent_session_id"] = "parent", "parent"
		job := e.applying(args)
		read := func(job *Job) {
			callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
		}
		e.until("the first agent to be done", func() bool {
			read(job)
			status, _ := syncState(job)
			return status != "running"
		})
		out := e.steer(job, "[hold]", map[string]any{"mode": "follow_up"})
		next := e.job(out)
		e.holding(next, 1)
		// Whoever sent the message need not be able to read the job it started.
		time.Sleep(2 * attachedUnread)
		if status, _ := syncState(next); status != "running" {
			t.Fatalf("a follow-up nobody has read was ended: %s", status)
		}
		read(next)
		unread(t, e, next)
	})
	t.Run("a follow-up nobody reads is not applied", func(t *testing.T) {
		keepHubGlobals(t)
		applyWatchWait = time.Second
		e := newLandEnv(t)
		args := e.args("[write first.txt]")
		args["sync"] = map[string]any{"land": "apply", "attached": true}
		args["root_session_id"], args["parent_session_id"] = "parent", "parent"
		job := e.applying(args)
		e.until("the first agent to be done", func() bool {
			callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
			status, _ := syncState(job)
			return status != "running"
		})
		out := e.steer(job, "[write second.txt]", map[string]any{"mode": "follow_up"})
		next := e.job(out)
		result := e.final(next)
		if e.read("second.txt") != "missing" {
			t.Fatalf("applied with no session there: %q", e.read("second.txt"))
		}
		if reason := fmt.Sprint(result["sync"]); !strings.Contains(reason, "no session has read this job") {
			t.Fatalf("result: %v", result)
		}
	})
	t.Run("asleep", func(t *testing.T) {
		e, job := start(t, true)
		e.holding(job, 1)
		callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
		// Held, the job cannot be looked at, as while the machine sleeps.
		job.mu.Lock()
		time.Sleep(2 * attachedUnread)
		job.mu.Unlock()
		time.Sleep(10 * attachedLook)
		if status, _ := syncState(job); status != "running" {
			t.Fatalf("ended for the time nobody could look: %s", status)
		}
		unread(t, e, job)
	})
	t.Run("not attached", func(t *testing.T) {
		e, job := start(t, false)
		e.holding(job, 1)
		time.Sleep(2 * attachedUnread)
		if status, _ := syncState(job); status != "running" {
			t.Fatalf("ended: %s", status)
		}
	})
}

// lateOmp says it is ready only once "go" is beside it, and records the order of the messages it gets.
const lateOmp = `#!/usr/bin/env node
const fs = require("fs"), path = require("path");
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
const wait = setInterval(() => {
  if (!fs.existsSync(path.join(__dirname, "go"))) return;
  clearInterval(wait);
  send({ type: "ready" });
}, 5);
require("readline").createInterface({ input: process.stdin }).on("line", line => {
  const { id, type, message } = JSON.parse(line);
  if (message) fs.appendFileSync(path.join(__dirname, "messages"), message + "\n");
  send({ type: "response", id, command: type, success: true, data: { sessionId: "fake", isStreaming: true } });
});
`

func TestAMessageSentBeforeOmpIsReadyFollowsTheJobsPrompt(t *testing.T) {
	e := newSyncEnv(t)
	dir := t.TempDir()
	omp := filepath.Join(dir, "omp")
	writeFake(t, omp, lateOmp)
	t.Setenv("OMP_BIN", omp)
	res, receipt := callTool(t, handleRun, map[string]any{"prompt": "the job's task", "cwd": e.repo, "steerable": true})
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	steered := make(chan *mcp.CallToolResult, 1)
	go func() {
		res, _ := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "and also this"})
		steered <- res
	}()
	// Time for the message to be waiting for omp; were it later than that, the order would hold anyway.
	time.Sleep(100 * time.Millisecond)
	if err := os.WriteFile(filepath.Join(dir, "go"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if res := <-steered; res.IsError {
		t.Fatalf("steer: %v", res.Content)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "messages")); string(got) != "the job's task\nand also this\n" {
		t.Fatalf("omp got %q", got)
	}
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
}

func TestAFollowUpOfAnAttachedJobIsAppliedForTheSameSession(t *testing.T) {
	keepHubGlobals(t)
	applyWatchWait = 2 * time.Second
	e := newLandEnv(t)
	args := e.args("[write first.txt]")
	args["sync"] = map[string]any{"land": "apply", "attached": true}
	args["root_session_id"], args["parent_session_id"] = "parent", "parent"
	job := e.applying(args)
	read := func(job *Job) {
		e.until("job "+job.ID+" to end", func() bool {
			callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
			status, _ := syncState(job)
			return status != "running"
		})
	}
	read(job)
	out := e.steer(job, "[write second.txt]", map[string]any{"mode": "follow_up"})
	// It has no agent and uses the host's login, so it was started before the answer.
	if out["sync"] == nil {
		t.Fatalf("receipt of a synced continuation: %v", out)
	}
	next := e.job(out)
	read(next)
	e.lands(next)
	if e.read("second.txt") != "second.txt\n" {
		t.Fatalf("second.txt %q", e.read("second.txt"))
	}
}
