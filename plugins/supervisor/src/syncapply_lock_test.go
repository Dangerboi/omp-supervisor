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

// TestLockHelper takes an apply's lock in a process that may not write a byte to a file.
func TestLockHelper(t *testing.T) {
	repo := os.Getenv("LOCK_REPO")
	if repo == "" {
		t.Skip("run by another test")
	}
	if _, err := holdIndex(context.Background(), repo, "job1"); err == nil {
		t.Fatal("the write did not fail")
	}
}

func TestAFailedWriteOfTheApplysLockLeavesNone(t *testing.T) {
	repo := newTestRepo(t)
	helper := exec.Command("sh", "-c", `ulimit -f 0; exec "$0" -test.run='^TestLockHelper$' -test.v`, os.Args[0])
	helper.Env = append(os.Environ(), "LOCK_REPO="+repo)
	if out, err := helper.CombinedOutput(); err != nil || !strings.Contains(string(out), "--- PASS: TestLockHelper") {
		t.Fatalf("helper: %v: %s", err, out)
	}
	left, err := filepath.Glob(filepath.Join(repo, ".git", "index.lock*"))
	if err != nil || len(left) != 0 {
		t.Fatalf("left behind: %q, %v", left, err)
	}
}

func TestASlowReaderGetsAnotherChanceRightBeforeTheWrite(t *testing.T) {
	old, fresh := applyWatchWait, applyWatchFresh
	t.Cleanup(func() { applyWatchWait, applyWatchFresh = old, fresh })
	applyWatchWait, applyWatchFresh = 10*time.Second, 500*time.Millisecond
	e := newLandEnv(t)
	args := e.applyArgs("[write new.txt] [hold]")
	args["sync"] = map[string]any{"land": "apply", "attached": true}
	args["root_session_id"], args["parent_session_id"] = "parent", "parent"
	job := e.applying(args)
	e.held(job, 1)
	read := func() {
		callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
	}
	busy, idle := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(idle)
		for {
			read()
			select {
			case <-busy:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	back := make(chan struct{})
	// The session is busy for longer than a look stays fresh, and then looks again.
	onStep(t, "saved", func() {
		close(busy)
		<-idle
		time.Sleep(700 * time.Millisecond)
		go func() {
			defer close(back)
			time.Sleep(300 * time.Millisecond)
			read()
		}()
	})
	e.release(job)
	e.lands(job)
	<-back
	if e.read("new.txt") != "new.txt\n" {
		t.Fatalf("new.txt %q", e.read("new.txt"))
	}
}

func TestTheCommandsOfAHalfDoneWriteSayHowLongTheyWork(t *testing.T) {
	t.Setenv("SUPERVISOR_CHECKOUT_DAYS", "3")
	repo, at, commit := moveOfEveryKind(t)
	apply := partialApply(context.Background(), repo, at.Tip, commit, []string{"a"}, nil).partial
	if !strings.Contains(apply, "until the job's checkout is removed, about 3 days") {
		t.Errorf("apply: %s", apply)
	}
	move := partialMove(context.Background(), at, commit, []string{"a"}, nil).Error()
	if !strings.Contains(move, "no branch holds") || !strings.Contains(move, "two weeks") {
		t.Errorf("move: %s", move)
	}
}
