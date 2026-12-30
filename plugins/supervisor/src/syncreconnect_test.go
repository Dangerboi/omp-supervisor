package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeOmpRun struct {
	PID     int      `json:"pid"`
	Session string   `json:"session"`
	Asked   string   `json:"asked"`
	Args    []string `json:"args"`
	Token   string   `json:"token"`
	Overlap []int    `json:"overlap"`
}

func (e reconnectEnv) omps() []fakeOmpRun {
	data, _ := os.ReadFile(filepath.Join(e.host.Home, "omps.jsonl"))
	var out []fakeOmpRun
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var run fakeOmpRun
		if json.Unmarshal([]byte(line), &run) == nil {
			out = append(out, run)
		}
	}
	return out
}

func (e reconnectEnv) flag(name string) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Home, name), nil, 0600); err != nil {
		e.t.Fatal(err)
	}
}

// ready waits until the hub has seen the nth launch's session and its prompt acknowledged.
func (e reconnectEnv) ready(job *Job, n int) {
	e.t.Helper()
	e.until(fmt.Sprintf("launch %d to take its prompt", n), func() bool {
		job.mu.RLock()
		ready := job.SessionID != "" && job.rpc != nil && job.Sync.Unsent == ""
		job.mu.RUnlock()
		return ready && len(e.pids("fronts")) >= n && len(e.prompts()) >= n
	})
}

// lose ends the hub's end of the latest launch connection.
func (e reconnectEnv) lose(mode string) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte(mode), 0600); err != nil {
		e.t.Fatal(err)
	}
	fronts := e.pids("fronts")
	if err := exec.Command("kill", "-USR2", strconv.Itoa(fronts[len(fronts)-1])).Run(); err != nil {
		e.t.Fatal(err)
	}
}

func (e reconnectEnv) reconnecting(job *Job) {
	e.t.Helper()
	e.until("a failed attempt to reconnect", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return job.Sync.Phase == syncReconnecting && job.Sync.Attempts >= 2
	})
}

func (e reconnectEnv) opOrder() []string {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "ops"))
	return strings.Fields(string(data))
}

func (e reconnectEnv) stopsBefore(op string, nth int) {
	e.t.Helper()
	order := e.opOrder()
	stop, seen := slices.Index(order, "job_stop"), 0
	for i, got := range order {
		if got == op {
			if seen++; seen == nth {
				if stop < 0 || stop > i {
					e.t.Fatalf("no job_stop before %s %d: %v", op, nth, order)
				}
				return
			}
		}
	}
	e.t.Fatalf("no %s %d: %v", op, nth, order)
}

func (e reconnectEnv) noOverlap() {
	e.t.Helper()
	for _, run := range e.omps() {
		if len(run.Overlap) > 0 {
			e.t.Fatalf("omp %d started while %v were alive on session %s", run.PID, run.Overlap, run.Session)
		}
	}
}

func (e reconnectEnv) allGone() {
	e.t.Helper()
	e.until("every omp to end", func() bool {
		return !slices.ContainsFunc(e.omps(), func(run fakeOmpRun) bool { return isProcessAlive(run.PID) })
	})
}

func TestLostConnectionResumesTheSession(t *testing.T) {
	e := newReconnectEnv(t)
	// Long enough to read the job between the loss and the first attempt.
	syncReconnectDelay = time.Second
	e.configure(map[string]any{"env_file": e.hostFile("job.env", "RECONNECT_TOKEN=from-the-env-file\n")})
	args := e.args("[write kept.txt] [mark] [hold]")
	args["max_cost"] = "5"
	notifies(t, args)
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	e.ready(job, 1)

	e.lose("")
	e.until("the loss", func() bool {
		_, phase := syncState(job)
		return phase == syncReconnecting
	})
	_, away := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	if got := syncOf(t, away)["last_error"]; got != "the connection to sync-host was lost: Timeout, server sync-host not responding." {
		t.Fatalf("last_error: %v", got)
	}
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	prompts := e.prompts()
	if !strings.Contains(prompts[1]["text"], syncResumePrompt) || strings.Contains(prompts[1]["text"], "[hold]") || prompts[1]["cwd"] != prompts[0]["cwd"] {
		t.Fatalf("resumed with %v", prompts[1])
	}
	first, resumed := e.omps()[0], e.omps()[1]
	id, _ := result["session_id"].(string)
	if len(id) != 36 || !slices.Contains(first.Args, "--session-id") || !slices.Contains(first.Args, id) {
		t.Fatalf("session %q, first omp: %v", id, first.Args)
	}
	if resumed.Asked != id || !slices.Contains(resumed.Args, "--max-cost=5") {
		t.Fatalf("resumed omp: %v", resumed.Args)
	}
	if resumed.Token != "from-the-env-file" {
		t.Fatalf("resumed omp has RECONNECT_TOKEN=%q from the env file", resumed.Token)
	}
	capture, err := openCapture(job.LogPath)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	reader, err := capture.ReaderFrom(0)
	if err != nil {
		t.Fatal(err)
	}
	log, err := io.ReadAll(reader)
	if err != nil || !strings.Contains(string(log), "said before the loss") {
		t.Fatalf("the log lost the first launch's frames (%v):\n%s", err, log)
	}
	e.noOverlap()
	job.mu.RLock()
	notice, generation := job.CompletionNotify.Status, job.CompletionNotify.Generation
	job.mu.RUnlock()
	if notice == completionWaiting || generation != 1 || e.ops("launch") != 2 {
		t.Fatalf("notice=%s generation=%d, launches=%d", notice, generation, e.ops("launch"))
	}
}

func TestReconnectAttemptsBackOff(t *testing.T) {
	e := newReconnectEnv(t)
	syncReconnectDelay, syncReconnectDelayMax = 400*time.Millisecond, 10*time.Second
	job := e.run("[hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("")
	var at []int
	e.until("four attempts", func() bool {
		at = e.pids("times-job_state")
		return len(at) >= 4
	})
	// The third gap is several delays longer than the first; equal waits would differ only by what ssh took.
	if first, third := at[1]-at[0], at[3]-at[2]; time.Duration(third-first)*time.Millisecond < 3*syncReconnectDelay {
		t.Fatalf("the gaps do not grow: attempts at %v", at[:4])
	}
}

func TestAnEarlierTurnsFinishDoesNotEndAResumedJob(t *testing.T) {
	e := newReconnectEnv(t)
	// Long enough to change the host's record between the cut resume and the next attempt.
	syncReconnectDelay, syncReconnectDelayMax = 500*time.Millisecond, 500*time.Millisecond
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("launch", "connection reset")
	e.lose("")
	e.until("the resume to be cut", func() bool {
		job.mu.RLock()
		defer job.mu.RUnlock()
		return e.ops("launch") == 2 && job.Sync.Phase == syncReconnecting && job.Sync.Attempts == 0
	})
	e.cut("job_state", "connection refused")
	path := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	record["finished"], record["report"] = true, "an earlier turn"
	if data, err = json.Marshal(record); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	e.uncut("launch")
	e.uncut("job_state")

	result := e.final(job)
	prompts := e.prompts()
	if result["status"] != "done" || result["report"] != "finished" || len(prompts) != 2 || !strings.Contains(prompts[1]["text"], syncResumePrompt) {
		t.Fatalf("the resume prompt was not sent again: %d prompts, result: %v", len(prompts), result)
	}
}

func TestCostLimitReachedWhileDisconnectedEndsTheJobAsWhenConnected(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write partial.txt] [cost-away]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("break")
	e.reconnecting(job)
	e.flag("broke")
	record := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	e.until("the host to record the refusal", func() bool {
		data, _ := os.ReadFile(record)
		return strings.Contains(string(data), `"code":"cost_cap"`)
	})
	e.uncut("job_state")

	result := e.final(job)
	if result["status"] != "error" || result["exit_code"] != float64(3) || result["termination_reason"] != "cost_cap" || e.ops("launch") != 1 {
		t.Fatalf("launches=%d result: %v", e.ops("launch"), result)
	}
	if syncOf(t, result)["branch"] != "supervisor/"+job.ID || e.branchFile(job, "partial.txt") != "partial.txt" {
		t.Fatalf("partial work did not come back: %v", result)
	}
	e.allGone()
}

func TestCostLimitFirstShownAfterAResumeEndsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write partial.txt] [hold]")
	e.ready(job, 1)
	e.flag("broke")
	e.lose("")
	result := e.final(job)
	if result["status"] != "error" || result["exit_code"] != float64(3) || result["termination_reason"] != "cost_cap" || e.ops("launch") != 2 {
		t.Fatalf("launches=%d result: %v", e.ops("launch"), result)
	}
	if e.branchFile(job, "partial.txt") != "partial.txt" {
		t.Fatalf("partial work did not come back: %v", result)
	}
	e.allGone()
}

func TestForkNoticeStopsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [notice]")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || !strings.Contains(report, "another omp process") {
		t.Fatalf("result: %v", result)
	}
	if e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	e.allGone()
}

func TestForkWhileDisconnectedIsNotReportedAsDone(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [notice-away]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("break")
	e.reconnecting(job)
	e.flag("go")
	record := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	e.until("the host to record the finished turn", func() bool {
		data, _ := os.ReadFile(record)
		return strings.Contains(string(data), `"finished":true`)
	})
	e.uncut("job_state")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || e.ops("launch") != 1 {
		t.Fatalf("result: %v", result)
	}
}

func TestOtherSessionIDInALaterStateStopsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	// The state the hub reads after a message names another session.
	callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[drift] [hold]"})
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || result["session_id"] != e.omps()[0].Session {
		t.Fatalf("result: %v", result)
	}
}

func TestFirstStateMustNameThePickedSession(t *testing.T) {
	e := newReconnectEnv(t)
	e.flag("fork-first")
	job := e.run("[write never.txt]")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || len(e.prompts()) != 0 {
		t.Fatalf("%d prompts, result: %v", len(e.prompts()), result)
	}
}

func TestHeldSessionIsNotResumed(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("held")
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "holds the session") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || len(e.omps()) != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("ops: %v", e.opOrder())
	}
}

func TestConnectionLostBeforeTheFirstStateIsResumed(t *testing.T) {
	e := newReconnectEnv(t)
	e.cut("launch", "connection reset")
	e.cut("job_state", "connection refused")
	job := e.run("[write kept.txt]")
	e.reconnecting(job)
	e.uncut("launch")
	e.uncut("job_state")
	result := e.final(job)
	if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	runs, prompts := e.omps(), e.prompts()
	if len(runs) != 1 || !slices.Contains(runs[0].Args, "--session-id") || runs[0].Session != result["session_id"] || strings.Contains(prompts[0]["text"], syncResumePrompt) {
		t.Fatalf("omps: %v, prompts: %v", runs, prompts)
	}
}

func TestResumeOfAnUnsavedSessionRepeatsTheTask(t *testing.T) {
	e := newReconnectEnv(t)
	e.flag("unsaved")
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("release")
	e.lose("")
	result := e.final(job)
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	resumed, prompt := e.omps()[1], e.prompts()[1]["text"]
	if resumed.Asked != "" || !slices.Contains(resumed.Args, "--session-id") || resumed.Session != e.omps()[0].Session {
		t.Fatalf("resumed omp: %v", resumed.Args)
	}
	if !strings.Contains(prompt, syncResumePrompt) || !strings.Contains(prompt, "[write kept.txt] [hold]") {
		t.Fatalf("resumed with %q", prompt)
	}
}

func TestFrozenConnectionStopsTheOldOmpBeforeResuming(t *testing.T) {
	e := newReconnectEnv(t)
	args := e.args("[write kept.txt] [hold]")
	notifies(t, args)
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("hold")
	e.reconnecting(job)

	_, result := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	view := syncOf(t, result)
	if last, _ := view["last_error"].(string); result["status"] != "running" || view["phase"] != "reconnecting" || view["attempts"].(float64) < 1 || !strings.Contains(last, "connection refused") {
		t.Fatalf("while away: %v", result)
	}
	job.mu.RLock()
	notice := job.CompletionNotify.Status
	job.mu.RUnlock()
	if notice != completionWaiting || !isProcessAlive(e.omps()[0].PID) {
		t.Fatalf("notice=%s, old omp alive=%v", notice, isProcessAlive(e.omps()[0].PID))
	}
	if res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "more"}); res.IsError || out["kept"] != true || !strings.Contains(out["note"].(string), "reconnecting") {
		t.Fatalf("steer while reconnecting: %v", out)
	}

	e.uncut("job_state")
	if result := e.final(job); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	e.stopsBefore("launch", 2)
	e.noOverlap()
	e.allGone()
	stops := e.requests("job_stop")
	if len(stops) == 0 {
		t.Fatal("no job_stop was sent")
	}
	for _, stop := range stops {
		if stop["launch_id"] != nil {
			t.Errorf("the reconnect names a launch: %v", stop)
		}
	}
}

func TestWorkFinishedWhileAwayIsNotRunAgain(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [later]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("break")
	e.reconnecting(job)
	e.flag("go")
	record := filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json")
	e.until("the host to record the finished turn", func() bool {
		data, _ := os.ReadFile(record)
		var run struct{ Finished bool }
		return json.Unmarshal(data, &run) == nil && run.Finished
	})
	e.uncut("job_state")

	result := e.final(job)
	if result["status"] != "done" || result["report"] != "finished later" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || len(e.prompts()) != 1 {
		t.Fatalf("run again: %v", e.opOrder())
	}
	// The finished omp is still there; its work is taken only once it is gone.
	e.stopsBefore("sync_collect", 1)
	e.allGone()
}

func TestForkedSessionStopsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("fork")
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "forked") || result["session_id"] != e.omps()[0].Session {
		t.Fatalf("result: %v", result)
	}
	if len(e.prompts()) != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("the forked session got a prompt: %v", e.prompts())
	}
	e.allGone()
}

func TestResumesWithoutAFinishedStepAreBounded(t *testing.T) {
	for name, steps := range map[string]bool{"no step": false, "a step each time": true} {
		t.Run(name, func(t *testing.T) {
			e := newReconnectEnv(t)
			e.flag("hold-all")
			if steps {
				e.flag("steps")
			}
			job := e.run("work")
			for launch := 1; launch <= maxSyncResumes+1; launch++ {
				e.ready(job, launch)
				if steps && launch > 1 {
					e.until("the step", func() bool {
						job.mu.RLock()
						defer job.mu.RUnlock()
						return job.Sync.Resumes == 0
					})
				}
				e.lose("")
			}
			if steps {
				e.ready(job, maxSyncResumes+2)
				if status, phase := syncState(job); status != "running" || phase != syncWorking {
					t.Fatalf("status=%s phase=%s", status, phase)
				}
				return
			}
			result := e.final(job)
			if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "3 resumes in a row") || e.ops("launch") != maxSyncResumes+1 {
				t.Fatalf("launches=%d result: %v", e.ops("launch"), result)
			}
		})
	}
}

func TestConnectionLostBeforeAnySessionIsSeenEndsTheJob(t *testing.T) {
	e := newReconnectEnv(t)
	// An omp that picks its own id, lost before the hub heard it.
	e.flag("old-omp")
	e.flag("mute-state")
	job := e.run("[write kept.txt] [hold]")
	e.until("the prompt", func() bool { return len(e.prompts()) == 1 && len(e.pids("fronts")) == 1 })
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "no OMP session was ever seen") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("ops: %v", e.opOrder())
	}
}

// sessionOnTheHostOnly starts a job of an omp that picks its own session id, and loses the connection
// before the hub heard it: the host's record has it, the hub's has none.
func (e reconnectEnv) sessionOnTheHostOnly() *Job {
	e.t.Helper()
	e.flag("old-omp")
	e.flag("late-state")
	job := e.run("[write kept.txt] [hold]")
	e.until("omp to be asked for its state", func() bool {
		_, err := os.Stat(filepath.Join(e.host.Home, "late-state-waiting"))
		return err == nil && len(e.pids("fronts")) == 1
	})
	e.cut("job_state", "connection refused")
	e.lose("hold")
	e.reconnecting(job)
	if err := os.Remove(filepath.Join(e.host.Home, "late-state")); err != nil {
		e.t.Fatal(err)
	}
	e.until("the host to record the session", func() bool {
		data, _ := os.ReadFile(filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", job.ID+".run.json"))
		return strings.Contains(string(data), `"session_id":"`)
	})
	return job
}

// notifies asks for a completion notice to a webhook that does not answer.
func notifies(t *testing.T, args map[string]any) {
	t.Helper()
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"parent","url":"http://127.0.0.1:1/hook","key":"k"}]`)
	args["notify_on_completion"], args["completion_target"] = true, "parent"
}

func TestHubRestartWhileWorkingResumes(t *testing.T) {
	for name, unheard := range map[string]bool{"session saved": false, "session only on the host": true} {
		t.Run(name, func(t *testing.T) {
			e := newReconnectEnv(t)
			var job *Job
			if unheard {
				job = e.sessionOnTheHostOnly()
			} else {
				job = e.run("[write kept.txt] [hold]")
				e.ready(job, 1)
			}
			reloaded := e.restart(job)
			if unheard {
				e.flag("release")
				e.uncut("job_state")
			}
			result := e.final(reloaded)
			if result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("result: %v", result)
			}
			if runs := e.omps(); len(runs) != 2 || runs[1].Asked != runs[0].Session {
				t.Fatalf("omps: %v", runs)
			}
			e.noOverlap()
		})
	}
}

func TestCancelAndDeadlineWhileReconnectingStopTheHostsOmp(t *testing.T) {
	for _, c := range []struct {
		name, status string
		exit         int
		stop         func(e reconnectEnv, job *Job)
	}{
		{"cancel", "canceled", -1, func(e reconnectEnv, job *Job) {
			callTool(e.t, handleCancel, map[string]any{"job_id": job.ID})
		}},
		{"deadline", "error", deadlineExpired, func(e reconnectEnv, job *Job) { e.expireSoon(job) }},
		// As after a sleep: the job is past its deadline and its timer has not fired.
		{"deadline nobody saw pass", "error", deadlineExpired, func(e reconnectEnv, job *Job) {
			job.mu.Lock()
			job.Deadline = time.Now()
			job.mu.Unlock()
			if err := os.Remove(filepath.Join(e.host.Dir, "cut-job_state")); err != nil {
				e.t.Error(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newReconnectEnv(t)
			job := e.run("[write kept.txt] [hold]")
			e.ready(job, 1)
			e.cut("job_state", "connection refused")
			e.lose("hold")
			e.reconnecting(job)
			c.stop(e, job)
			result := e.final(job)
			if result["status"] != c.status || result["exit_code"] != float64(c.exit) || e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("result: %v", result)
			}
			if e.ops("launch") != 1 {
				t.Fatalf("ops: %v", e.opOrder())
			}
			e.stopsBefore("sync_collect", 1)
			e.allGone()
		})
	}
}

func TestReconnectingGivesUp(t *testing.T) {
	e := newReconnectEnv(t)
	syncReconnectLimit = 300 * time.Millisecond
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "did not come back") || !strings.Contains(report, "connection refused") {
		t.Fatalf("result: %v", result)
	}
	if e.ops("launch") != 1 || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("ops: %v", e.opOrder())
	}
}

func TestQuotaPauseWinsOverReconnecting(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [quota-wait]")
	e.ready(job, 1)
	e.until("the hub to see the quota error", func() bool {
		job.mu.RLock()
		child := job.rpc
		job.mu.RUnlock()
		reset, _ := child.quotaWait()
		return !reset.IsZero()
	})
	e.lose("hold")
	e.quotaPaused(job)
	if _, phase := syncState(job); phase != syncWorking || e.ops("job_state") != 0 {
		t.Fatalf("phase=%s ops=%v", phase, e.opOrder())
	}
	globalStore.resumeAfterQuota(job)
	if result := e.final(job); result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	e.noOverlap()
}

// The extension arrives after the reconnect saw the deadline passed and before it ends the job.
func TestAnExtensionWhileAReconnectEndsTheJobKeepsItTried(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.cut("job_state", "connection refused")
	e.lose("hold")
	e.reconnecting(job)
	var once sync.Once
	onStep(t, "past deadline", func() {
		once.Do(func() { callTool(t, handleExtend, map[string]any{"job_id": job.ID, "max_time": "1h"}) })
	})
	job.mu.Lock()
	job.Deadline = time.Now()
	job.mu.Unlock()
	if err := os.Remove(filepath.Join(e.host.Dir, "cut-job_state")); err != nil {
		t.Fatal(err)
	}
	e.until("the job to be resumed", func() bool { return e.ops("launch") == 2 })
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
}
