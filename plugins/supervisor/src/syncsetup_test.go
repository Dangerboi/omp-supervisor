package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// configure rewrites the test repo's private entry.
func (e *syncEnv) configure(keys map[string]any) {
	e.t.Helper()
	keys["enabled"], keys["secret_scan"] = true, false
	// No check, said outright: a repository that says nothing gets a job that works one out.
	if _, ok := keys["check"]; !ok {
		keys["check"] = ""
	}
	writePrivateRepos(e.t, map[string]any{e.repo: keys})
}

func (e *syncEnv) hostFile(name, content string) string {
	e.t.Helper()
	path := filepath.Join(e.host.Home, name)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		e.t.Fatal(err)
	}
	return path
}

// hostPID waits for a setup command to record a process id under the host's home.
func (e *syncEnv) hostPID(name string) int {
	e.t.Helper()
	var pid int
	e.until("the process id in "+name, func() bool {
		data, err := os.ReadFile(filepath.Join(e.host.Home, name))
		if err != nil || !strings.HasSuffix(string(data), "\n") {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(data)))
		return err == nil
	})
	return pid
}

func setupLog(job *Job) string {
	data, _ := os.ReadFile(job.LogPath + ".stderr")
	return string(data)
}

func TestSetupRunsBeforeTheAgentAndOnlyOnce(t *testing.T) {
	e := newSyncEnv(t)
	writeRepoFile(t, e.repo, "tracked.txt", "as committed\n")
	commitAll(t, e.repo, "tracked")
	e.hostFile("job.env", "# for the job\nGREETING=\"hello there\"\n")
	e.configure(map[string]any{
		"env_file": "job.env",
		"setup":    `echo "$GREETING" > greeting.txt; echo changed >> tracked.txt; echo run >> "$HOME/setups"; echo prepared`,
	})
	first := e.run("[write first.txt] [quota]")
	e.until("the quota pause", func() bool {
		first.mu.RLock()
		defer first.mu.RUnlock()
		return first.quotaPausedLocked() && first.monitorDone == nil
	})
	globalStore.resumeAfterQuota(first)
	result := e.final(first)
	if result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
	if e.branchFile(first, "greeting.txt") != "hello there" || e.branchFile(first, "tracked.txt") != "as committed\nchanged" {
		t.Fatal("setup did not run in the checkout with the env file")
	}
	ops, _ := os.ReadFile(filepath.Join(e.host.Dir, "ops"))
	setupAt, launchAt := strings.Index(string(ops), "\nexec\n"), strings.Index(string(ops), "\nlaunch\n")
	if setupAt < 0 || launchAt < setupAt {
		t.Fatalf("omp was not launched after setup: %q", ops)
	}
	warnings, _ := json.Marshal(syncOf(t, result)["warnings"])
	if !strings.Contains(string(warnings), "tracked.txt") {
		t.Fatalf("no warning about the changed tracked file: %s", warnings)
	}
	if !strings.Contains(setupLog(first), "prepared") {
		t.Fatalf("setup output is not in the stderr log: %q", setupLog(first))
	}

	// The continuation keeps the saved commands and env file, whatever the config says now.
	e.configure(map[string]any{"setup": "exit 9"})
	res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write second.txt]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	if result := e.final(next); result["status"] != "done" {
		t.Fatalf("continuation: %v", result)
	}
	if runs, _ := os.ReadFile(filepath.Join(e.host.Home, "setups")); string(runs) != "run\n" || e.ops("exec") != 1 {
		t.Fatalf("setup ran again: %q, %d calls", runs, e.ops("exec"))
	}
	if err := os.Remove(filepath.Join(e.host.Home, "job.env")); err != nil {
		t.Fatal(err)
	}
	res, out = callTool(t, handleSteer, map[string]any{"job_id": next.ID, "text": "again"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	result = e.final(e.job(out))
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "job.env") {
		t.Fatalf("the agent was launched without the saved env file: %v", result)
	}
}

func TestFailedSetupEndsTheJobWithItsOutputBeforeOmp(t *testing.T) {
	for name, c := range map[string]struct {
		keys map[string]any
		want []string
	}{
		"exit code": {map[string]any{"setup": "echo partial > partial.txt; echo cannot-install >&2; exit 3"}, []string{"exit code 3", "cannot-install"}},
		"env file":  {map[string]any{"setup": "echo ran > partial.txt", "env_file": "absent.env"}, []string{"absent.env", "does not exist"}},
		"env alone": {map[string]any{"env_file": "~/absent.env"}, []string{"absent.env", "does not exist"}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newSyncEnv(t)
			e.configure(c.keys)
			job := e.run("[write never.txt]")
			result := e.final(job)
			report, _ := result["report"].(string)
			if result["status"] != "error" || !strings.Contains(report, "omp was not started") {
				t.Fatalf("result: %v", result)
			}
			for _, want := range c.want {
				if !strings.Contains(report, want) {
					t.Errorf("report %q lacks %q", report, want)
				}
			}
			if e.ops("launch") != 0 || len(e.prompts()) != 0 {
				t.Fatal("omp was started")
			}
			if name == "exit code" && e.branchFile(job, "partial.txt") != "partial" {
				t.Fatal("what setup wrote did not come back")
			}
		})
	}
}

func TestSetupOutputInTheReportIsBoundedAndSanitized(t *testing.T) {
	e := newSyncEnv(t)
	secret := "sk-" + strings.Repeat("a1", 16)
	e.configure(map[string]any{"setup": `echo FIRST; printf 'bad \377\376 bytes\n'; head -c 300000 /dev/zero | tr '\0' x; echo; echo key ` + secret + `; echo LAST; exit 1`})
	job := e.run("x")
	result := e.final(job)
	report, _ := result["report"].(string)
	if !utf8.ValidString(report) || len(report) > defaultMaxChars || !strings.HasSuffix(report, "LAST") {
		t.Fatalf("report of %d bytes ends %q", len(report), report[max(0, len(report)-200):])
	}
	if strings.Contains(report, secret) || !strings.Contains(report, "[REDACTED_KEY]") || strings.Contains(report, "FIRST") {
		t.Fatalf("report: %q", report[len(report)-200:])
	}
	// The result tool redacts again, so it cannot show whether the saved report holds the secret.
	job.mu.RLock()
	saved := job.Report
	job.mu.RUnlock()
	if strings.Contains(saved, secret) {
		t.Fatal("the job's saved report holds the secret")
	}
	if log := setupLog(job); !strings.Contains(log, "FIRST") || strings.Count(log, "x") < 300000 {
		t.Fatalf("the stderr log holds %d bytes", len(log))
	}
}

func TestSetupPastItsTimeLimitIsEnded(t *testing.T) {
	e := newSyncEnv(t)
	old := syncSetupLimit
	t.Cleanup(func() { syncSetupLimit = old })
	syncSetupLimit = 2 * time.Second
	e.configure(map[string]any{"setup": `echo marker-of-the-output; sleep 600 & echo $! > "$HOME/child"; wait`})
	job := e.run("x")
	pid := e.hostPID("child")
	result := e.final(job)
	report, _ := result["report"].(string)
	if result["status"] != "error" || !strings.Contains(report, "did not finish within 2s") || !strings.HasSuffix(report, "Last output:\nmarker-of-the-output") {
		t.Fatalf("result: %v", result)
	}
	e.until("the grandchild to end", func() bool { return !isProcessAlive(pid) })
	if e.ops("launch") != 0 {
		t.Fatal("omp was started")
	}
}

func TestCancelAndDeadlineEndTheWholeSetupTree(t *testing.T) {
	// The second grandchild leaves the command's process group, as timeout(1) does.
	const setup = `sleep 600 & echo $! > "$HOME/child"; if command -v timeout >/dev/null; then timeout 600 sleep 600 & fi; echo $! > "$HOME/apart"; wait`
	for name, c := range map[string]struct {
		status string
		stop   func(e *syncEnv, job *Job)
	}{
		"cancel": {"canceled", func(e *syncEnv, job *Job) {
			res, out := callTool(e.t, handleSteer, map[string]any{"job_id": job.ID, "text": "x"})
			if message, _ := out["note"].(string); res.IsError || out["kept"] != true || !strings.Contains(message, "setup") {
				e.t.Fatalf("steer during setup: %v", out)
			}
			callTool(e.t, handleCancel, map[string]any{"job_id": job.ID})
		}},
		"deadline": {"error", func(e *syncEnv, job *Job) {
			job.mu.Lock()
			job.Deadline = time.Now()
			job.mu.Unlock()
			globalStore.expireDeadline(job)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newSyncEnv(t)
			e.configure(map[string]any{"setup": setup})
			job := e.run("x")
			child, apart := e.hostPID("child"), e.hostPID("apart")
			if _, phase := syncState(job); phase != "setup" {
				t.Fatalf("phase %q", phase)
			}
			c.stop(e, job)
			result := e.final(job)
			if result["status"] != c.status || e.ops("launch") != 0 || e.ops("sync_collect") != 1 {
				t.Fatalf("launches %d, result: %v", e.ops("launch"), result)
			}
			e.until("the grandchildren to end", func() bool { return !isProcessAlive(child) && !isProcessAlive(apart) })
		})
	}
}

func TestSetupRunsAgainWhenTheConnectionDrops(t *testing.T) {
	t.Run("once", func(t *testing.T) {
		e := newSyncEnv(t)
		// The command's parent is the launcher, so this closes the connection without a reply.
		e.configure(map[string]any{"setup": `echo run >> "$HOME/setups"; if [ ! -e "$HOME/dropped" ]; then : > "$HOME/dropped"; kill -9 $PPID; exit; fi`})
		job := e.run("x")
		if result := e.final(job); result["status"] != "done" {
			t.Fatalf("result: %v", result)
		}
		if runs, _ := os.ReadFile(filepath.Join(e.host.Home, "setups")); string(runs) != "run\nrun\n" {
			t.Fatalf("setup ran %q", runs)
		}
	})
	t.Run("every time", func(t *testing.T) {
		e := newSyncEnv(t)
		e.configure(map[string]any{"setup": "true"})
		e.cut("exec", "connection reset by peer")
		job := e.run("x")
		result := e.final(job)
		report, _ := result["report"].(string)
		if result["status"] != "error" || !strings.Contains(report, "connection reset by peer") || e.ops("exec") != 4 || e.ops("launch") != 0 {
			t.Fatalf("%d attempts, result: %v", e.ops("exec"), result)
		}
	})
}

func TestSetupsOfOneHostWaitForASlot(t *testing.T) {
	e := newSyncEnv(t)
	machines, err := json.Marshal(map[string]remoteMachine{e.host.Alias: {SSHHost: e.host.Alias, Command: "omp-rpc-host", Home: e.host.Home, MaxCommands: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE"), machines, 0600); err != nil {
		t.Fatal(err)
	}
	e.configure(map[string]any{"setup": `while [ ! -e "$HOME/go" ]; do sleep 0.02; done`})
	queued := func(n int) {
		e.until("jobs to queue for the slot", func() bool {
			commandQueues.Lock()
			defer commandQueues.Unlock()
			q := commandQueues.hosts[e.host.Alias]
			return q != nil && len(q.waiting) == n
		})
	}
	holder := e.run("x")
	e.until("the first setup", func() bool { return e.ops("exec") == 1 })
	waiting := e.run("x")
	queued(1)
	last := e.run("x")
	queued(2)
	if _, phase := syncState(waiting); phase != "setup" || e.ops("exec") != 1 {
		t.Fatalf("phase %q, %d commands on the host", phase, e.ops("exec"))
	}
	callTool(t, handleCancel, map[string]any{"job_id": waiting.ID})
	if result := e.final(waiting); result["status"] != "canceled" || e.ops("exec") != 1 {
		t.Fatalf("%d commands, result: %v", e.ops("exec"), result)
	}
	queued(1)
	e.hostFile("go", "")
	for _, job := range []*Job{holder, last} {
		if result := e.final(job); result["status"] != "done" {
			t.Fatalf("result: %v", result)
		}
	}
	if e.ops("exec") != 2 {
		t.Fatalf("%d commands ran", e.ops("exec"))
	}
}

func TestCommandSlotsAreCountedPerHost(t *testing.T) {
	// The deadline only bounds the failing case, where the second host waits for the first one's slot.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, host := range []string{t.Name() + "-a", t.Name() + "-b"} {
		release, err := acquireCommandSlot(ctx, host, 1)
		if err != nil {
			t.Fatalf("%s: %v", host, err)
		}
		defer release()
	}
}

func TestHubRestartDuringSetupSaysOmpNeverRan(t *testing.T) {
	e := newSyncEnv(t)
	e.configure(map[string]any{"setup": `echo partial > partial.txt; echo $$ > "$HOME/shell"; sleep 600`})
	job := e.run("x")
	pid := e.hostPID("shell")
	reloaded := e.restart(job)
	result := e.final(reloaded)
	report, _ := result["report"].(string)
	if result["status"] != "error" || !strings.Contains(report, "omp never ran") || e.branchFile(job, "partial.txt") != "partial" || e.ops("launch") != 0 {
		t.Fatalf("result: %v", result)
	}
	e.until("the setup command to end", func() bool { return !isProcessAlive(pid) })
}
