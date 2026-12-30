package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// restartUnheard restarts the hub in the window after omp accepted the current launch's prompt and
// before the hub heard of it: the job on record still holds the prompt as unsent.
func (e reconnectEnv) restartUnheard(job *Job) *Job {
	e.t.Helper()
	late := filepath.Join(e.host.Home, "late-answer")
	e.until("omp to hold the prompt", func() bool { _, err := os.Stat(late + "-waiting"); return err == nil })
	// This hub loses the connection and cannot reach the host again before it restarts.
	for _, op := range []string{"job_stop", "job_state"} {
		e.cut(op, "connection reset")
	}
	e.lose("hold")
	e.until("the loss", func() bool { _, phase := syncState(job); return phase == syncReconnecting })
	if err := os.Remove(late); err != nil {
		e.t.Fatal(err)
	}
	job.mu.RLock()
	launch, checkout := job.Sync.LaunchID, job.Sync.CheckoutID
	job.mu.RUnlock()
	e.until("the host to record the turn", func() bool {
		var record map[string]any
		data, _ := os.ReadFile(filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", checkout+".run.json"))
		return json.Unmarshal(data, &record) == nil && record["launch_id"] == launch && record["finished"] == false
	})
	next := e.restart(job)
	for _, op := range []string{"job_stop", "job_state"} {
		e.uncut(op)
	}
	return next
}

// lateAnswerNext holds the answer to the next prompt.
func (e reconnectEnv) lateAnswerNext() {
	e.t.Helper()
	os.Remove(filepath.Join(e.host.Home, "late-answer-waiting"))
	e.flag("late-answer")
}

// sentOnce ends the job and fails unless omp got text once and was then only told to go on.
func (e reconnectEnv) sentOnce(job *Job, text string) {
	e.t.Helper()
	e.final(job)
	var got []string
	times := 0
	for _, prompt := range e.prompts() {
		got = append(got, prompt["text"])
		times += strings.Count(prompt["text"], text)
	}
	if times != 1 || !strings.HasSuffix(got[len(got)-1], syncResumePrompt) {
		e.t.Fatalf("%q reached omp %d times: %q", text, times, got)
	}
}

func TestAPromptOmpAcceptedUnheardIsNotSentAgain(t *testing.T) {
	const task = "[write kept.txt]"
	t.Run("first start", func(t *testing.T) {
		e := newReconnectEnv(t)
		e.lateAnswerNext()
		e.sentOnce(e.restartUnheard(e.run(task)), task)
	})
	t.Run("reconnect", func(t *testing.T) {
		e := newReconnectEnv(t)
		e.lateAnswerNext()
		job := e.run(task)
		e.until("omp to hold the prompt", func() bool {
			_, err := os.Stat(filepath.Join(e.host.Home, "late-answer-waiting"))
			return err == nil
		})
		// The first omp goes without an answer, so the reconnect sends the task.
		os.Remove(filepath.Join(e.host.Home, "late-answer-waiting"))
		e.lose("")
		e.sentOnce(e.restartUnheard(job), task)
	})
	t.Run("continuation", func(t *testing.T) {
		e := newReconnectEnv(t)
		first := e.run("[write first.txt]")
		e.final(first)
		e.lateAnswerNext()
		res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": task})
		if res.IsError {
			t.Fatalf("steer: %v", out)
		}
		e.sentOnce(e.restartUnheard(e.job(out)), task)
	})
	t.Run("quota resume", func(t *testing.T) {
		e := newReconnectEnv(t)
		job := e.run(task + " [quota-wait]")
		e.ready(job, 1)
		e.until("the quota error", func() bool {
			job.mu.RLock()
			defer job.mu.RUnlock()
			if job.rpc == nil {
				return false
			}
			reset, _ := job.rpc.quotaWait()
			return !reset.IsZero()
		})
		e.lose("hold")
		e.until("the quota pause", func() bool {
			job.mu.RLock()
			defer job.mu.RUnlock()
			return job.quotaPausedLocked() && job.monitorDone == nil
		})
		e.lateAnswerNext()
		globalStore.resumeAfterQuota(job)
		e.sentOnce(e.restartUnheard(job), quotaResumePrompt)
	})
	t.Run("repair", func(t *testing.T) {
		e := relayed(t, newRepairEnv(t), repairFakeOmp())
		writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
		writeRepoFile(t, e.repo, "data.bin", "one\n")
		commitAll(t, e.repo, "start")
		job := e.heldJob("[write data.bin] [write new.txt]")
		writeRepoFile(t, e.repo, "data.bin", "theirs\n")
		commitAll(t, e.repo, "theirs")
		e.lateAnswerNext()
		e.release(job)
		job = e.restartUnheard(job)
		e.until("the repair to be taken up again", func() bool { return len(e.prompts()) >= 4 })
		if last := e.prompts()[3]["text"]; !strings.HasSuffix(last, syncResumePrompt) || len(e.repairPrompts()) != 1 {
			t.Fatalf("after %d repair prompts omp got %q", len(e.repairPrompts()), last)
		}
		e.final(job)
	})
}
