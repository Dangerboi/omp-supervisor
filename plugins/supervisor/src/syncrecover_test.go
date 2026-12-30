package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// say makes the fake ssh answer op itself; "LAUNCH" in reply stands for the last launch id it saw.
func (e *syncEnv) say(op, reply string) {
	e.t.Helper()
	if err := os.WriteFile(filepath.Join(e.host.Dir, "say-"+op), []byte(reply), 0600); err != nil {
		e.t.Fatal(err)
	}
}

func (e *syncEnv) unsay(op string) { _ = os.Remove(filepath.Join(e.host.Dir, "say-"+op)) }

func (e *syncEnv) requests(op string) []map[string]any {
	data, _ := os.ReadFile(filepath.Join(e.host.Dir, "req-"+op))
	var out []map[string]any
	for _, line := range strings.Split(string(data), "\n") {
		var request map[string]any
		if json.Unmarshal([]byte(line), &request) == nil {
			out = append(out, request)
		}
	}
	return out
}

func hostRefusal(op, code string) string {
	final := ""
	if slices.Contains([]string{"unknown_checkout", "checkout_broken", "checkout_removed", "cannot_set"}, code) {
		final = `,"final":true`
	}
	return `{"type":"error","op":"` + op + `","code":"` + code + `","message":"said by the test"` + final + `}`
}

func stillRunning(t *testing.T, job *Job) {
	t.Helper()
	if status, _ := syncState(job); status != "running" {
		job.mu.RLock()
		defer job.mu.RUnlock()
		t.Fatalf("the job ended: %s %q %q", status, job.Report, job.Sync.Error)
	}
}

func steerRefused(t *testing.T, job *Job) {
	t.Helper()
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "go on"})
	if message, _ := out["__error_text"].(string); !res.IsError || !strings.Contains(message, "no resumable OMP session") {
		t.Fatalf("steer: %v", out)
	}
}

func TestQuotaResumeCutOffBeforeOmpIsReadyKeepsItsPrompt(t *testing.T) {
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
	e.lose("")
	e.quotaPaused(job)
	e.flag("no-ready")
	globalStore.resumeAfterQuota(job)
	e.until("the resumed omp", func() bool { return len(e.omps()) == 2 })
	if err := os.Remove(filepath.Join(e.host.Home, "no-ready")); err != nil {
		t.Fatal(err)
	}
	reloaded := e.restart(job)
	result := e.final(reloaded)
	prompts := e.prompts()
	if result["status"] != "done" || !strings.Contains(prompts[len(prompts)-1]["text"], quotaResumePrompt) {
		t.Fatalf("result: %v, prompts: %v", result, prompts)
	}
}

func TestOnlyTheFinishOfThisLaunchEndsAResumedJob(t *testing.T) {
	finished := func(launch string) string {
		return `{"type":"job_state","state":"finished","session_id":"fake-session-1","report":"finished while away","launch_id":"` + launch + `"}`
	}
	t.Run("this launch, prompt never acknowledged", func(t *testing.T) {
		e := newReconnectEnv(t)
		e.flag("late-answer")
		job := e.run("[write kept.txt] [hold]")
		e.until("omp to hold the prompt's answer", func() bool {
			_, err := os.Stat(filepath.Join(e.host.Home, "late-answer-waiting"))
			return err == nil && len(e.pids("fronts")) == 1
		})
		e.say("job_state", finished("LAUNCH"))
		e.lose("hold")
		result := e.final(job)
		if report, _ := result["report"].(string); result["status"] != "done" || report != "finished while away" || e.ops("launch") != 1 {
			t.Fatalf("result: %v, ops: %v", result, e.opOrder())
		}
		if len(e.requests("launch")[0]["launch_id"].(string)) != 32 {
			t.Fatalf("launch: %v", e.requests("launch")[0])
		}
	})
	t.Run("an earlier launch", func(t *testing.T) {
		e := newReconnectEnv(t)
		job := e.run("[write kept.txt] [hold]")
		e.ready(job, 1)
		e.say("job_state", finished(strings.Repeat("e", 32)))
		e.flag("release")
		e.lose("")
		result := e.final(job)
		launches := e.requests("launch")
		if result["status"] != "done" || len(launches) != 2 || launches[0]["launch_id"] == launches[1]["launch_id"] {
			t.Fatalf("result: %v, launches: %v", result, launches)
		}
	})
}

func TestCollectingStopsWhateverRunsInTheCheckout(t *testing.T) {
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
	// The resume never reaches the host, so the job holds an id that no omp there was started with.
	e.cut("launch", "connection refused")
	e.cut("job_state", "connection refused")
	globalStore.resumeAfterQuota(job)
	e.reconnecting(job)
	if !isProcessAlive(e.omps()[0].PID) {
		t.Fatal("the omp of before the quota pause is gone already")
	}
	syncCollectLimit = 3 * time.Second
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	result := e.final(job)
	stops := e.requests("job_stop")
	if len(stops) == 0 {
		t.Fatal("the collection sent no job_stop")
	}
	for _, stop := range stops {
		if stop["launch_id"] != nil {
			t.Fatalf("a job_stop of the collection names a launch: %v", stop)
		}
	}
	if view := syncOf(t, result); view["error"] != nil || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
	e.allGone()
}

func TestCollectingRetriesWhatCanChange(t *testing.T) {
	for name, c := range map[string]struct{ cut, heal func(e *syncEnv) }{
		"busy": {
			func(e *syncEnv) { e.say("sync_collect", hostRefusal("sync_collect", "busy")) },
			func(e *syncEnv) { e.unsay("sync_collect") },
		},
		"git failed on the host": {
			func(e *syncEnv) { e.say("sync_collect", hostRefusal("sync_collect", "git_failed")) },
			func(e *syncEnv) { e.unsay("sync_collect") },
		},
		"a ref is locked here": {},
	} {
		t.Run(name, func(t *testing.T) {
			e := newSyncEnv(t)
			job := e.run("[write kept.txt] [hold]")
			e.holding(job, 1)
			lock := filepath.Join(e.repo, ".git", "refs", "heads", "supervisor", job.ID+".lock")
			if name == "a ref is locked here" {
				writeRepoFile(t, e.repo, ".git/refs/heads/supervisor/"+job.ID+".lock", "")
				c.heal = func(*syncEnv) { _ = os.Remove(lock) }
			} else {
				c.cut(e)
			}
			callTool(t, handleCancel, map[string]any{"job_id": job.ID})
			e.until("a second attempt", func() bool { stillRunning(t, job); return e.ops("sync_collect") >= 2 })
			c.heal(e)
			result := e.final(job)
			if view := syncOf(t, result); view["error"] != nil || e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("result: %v", result)
			}
		})
	}
}

func TestCollectingGivesUpAtOnceOnWhatCannotChange(t *testing.T) {
	for _, reply := range []string{
		hostRefusal("sync_collect", "unknown_checkout"),
		hostRefusal("sync_collect", "checkout_broken"),
		hostRefusal("sync_collect", "checkout_removed"),
		`{"type":"sync_collect","commit":"HEAD","changed":true,"bytes":0}`,
	} {
		e := newSyncEnv(t)
		e.say("sync_collect", reply)
		job := e.run("[write kept.txt]")
		result := e.final(job)
		if view := syncOf(t, result); view["error"] == nil || e.ops("sync_collect") != 1 {
			t.Fatalf("%s: %d attempts, %v", reply, e.ops("sync_collect"), result)
		}
	}
}

func TestReconnectingOutlastsWhatCanChange(t *testing.T) {
	for name, c := range map[string]struct{ cut, heal func(e reconnectEnv) }{
		"the machines file is half written":   {nil, nil},
		"the machine is removed for a moment": {nil, nil},
		"the host answers busy": {
			func(e reconnectEnv) { e.say("job_state", hostRefusal("job_state", "busy")) },
			func(e reconnectEnv) { e.unsay("job_state") },
		},
		"the launch is refused as busy": {
			func(e reconnectEnv) { e.say("launch", hostRefusal("launch", "busy")) },
			func(e reconnectEnv) { e.unsay("launch") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newReconnectEnv(t)
			job := e.run("[write kept.txt] [hold]")
			e.ready(job, 1)
			machines := os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE")
			good, err := os.ReadFile(machines)
			if err != nil {
				t.Fatal(err)
			}
			write := func(content []byte) {
				if err := os.WriteFile(machines, content, 0600); err != nil {
					t.Fatal(err)
				}
			}
			attempted := func() int { return e.ops("job_state") }
			switch name {
			case "the machines file is half written":
				c.cut = func(reconnectEnv) { write([]byte(`{"sync-host":`)) }
				c.heal = func(reconnectEnv) { write(good) }
				attempted = nil
			case "the machine is removed for a moment":
				c.cut = func(reconnectEnv) { write([]byte(`{}`)) }
				c.heal = func(reconnectEnv) { write(good) }
				attempted = nil
			case "the launch is refused as busy":
				attempted = func() int { return e.ops("launch") - 1 }
			}
			c.cut(e)
			e.flag("release")
			e.lose("")
			e.until("two attempts", func() bool {
				stillRunning(t, job)
				if attempted != nil {
					return attempted() >= 2
				}
				job.mu.RLock()
				defer job.mu.RUnlock()
				return job.Sync.Attempts >= 2
			})
			c.heal(e)
			if result := e.final(job); result["status"] != "done" || e.branchFile(job, "kept.txt") != "kept.txt" {
				t.Fatalf("result: %v", result)
			}
		})
	}
}

func TestBusyEndsInAnErrorAtTheReconnectLimit(t *testing.T) {
	e := newReconnectEnv(t)
	syncReconnectLimit = 500 * time.Millisecond
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.say("launch", hostRefusal("launch", "busy"))
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "busy") || e.ops("launch") < 3 {
		t.Fatalf("result: %v, ops: %v", result, e.opOrder())
	}
}

func TestFirstStartOutlastsADropAndABusyHost(t *testing.T) {
	t.Run("the agent's prompt is cut off", func(t *testing.T) {
		e := newSyncEnv(t)
		runAgentOmp(t, e)
		e.configure(map[string]any{"setup": "true"})
		e.cut("agent_prompt", "connection refused")
		job := startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "helper", "system_prompt": "p", "model": accessTask}))
		e.until("an attempt to send the prompt", func() bool { return e.ops("agent_prompt") >= 1 })
		e.uncut("agent_prompt")
		if result := e.final(job); result["status"] != "done" {
			t.Fatalf("result: %v", result)
		}
	})
	for name, op := range map[string]string{"receive": "sync_receive", "setup": "exec"} {
		t.Run("busy "+name, func(t *testing.T) {
			e := newSyncEnv(t)
			e.configure(map[string]any{"setup": "true"})
			e.say(op, hostRefusal(op, "busy"))
			job := e.run("hello")
			e.until("a second attempt", func() bool { stillRunning(t, job); return e.ops(op) >= 2 })
			e.unsay(op)
			if result := e.final(job); result["status"] != "done" {
				t.Fatalf("result: %v", result)
			}
		})
	}
}

func TestQuotaResumeThatCannotReachTheHostReconnects(t *testing.T) {
	keepHubGlobals(t)
	syncReconnectDelay, syncReconnectDelayMax = 20*time.Millisecond, 50*time.Millisecond
	// The op that fails is the first one the resume sends to the host.
	for name, c := range map[string]struct {
		cut              string
		continued, agent bool
	}{
		"a job":                            {cut: "launch"},
		"a job with an agent":              {cut: "agent_prompt", agent: true},
		"a continuation":                   {cut: "launch", continued: true},
		"a continuation of an agent's job": {cut: "agent_prompt", continued: true, agent: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newSyncEnv(t)
			runAgentOmp(t, e)
			prompt := "[quota]"
			if c.continued {
				prompt = "hello"
			}
			args := e.args(prompt)
			if c.agent {
				args = agentLaunch(e, prompt, map[string]any{"name": "helper", "system_prompt": "p", "model": accessTask})
			}
			job := startAgentJob(t, e, args)
			if c.continued {
				e.final(job)
				out := e.steer(job, "[quota]")
				job = e.job(out)
			}
			e.quotaPaused(job)
			e.cut(c.cut, "connection refused")
			e.cut("job_state", "connection refused")
			globalStore.resumeAfterQuota(job)
			e.until("the reconnect", func() bool {
				stillRunning(t, job)
				_, phase := syncState(job)
				return phase == syncReconnecting
			})
			e.uncut(c.cut)
			e.uncut("job_state")
			result := e.final(job)
			prompts := e.prompts()
			if result["status"] != "done" || !strings.Contains(prompts[len(prompts)-1]["text"], quotaResumePrompt) {
				t.Fatalf("result: %v, prompts: %v", result, prompts)
			}
		})
	}
}

func TestPhaseIsNotWorkingBeforeOmpGetsItsLaunch(t *testing.T) {
	e := newSyncEnv(t)
	runAgentOmp(t, e)
	e.cut("agent_prompt", "hang")
	job := startAgentJob(t, e, agentLaunch(e, "hello", map[string]any{"name": "helper", "system_prompt": "p", "model": accessTask}))
	e.until("the prompt to hang", func() bool { return e.hung("agent_prompt") > 0 })
	if _, phase := syncState(job); phase != syncPreparing {
		t.Fatalf("phase before omp was started: %s", phase)
	}
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "more"})
	if message, _ := out["note"].(string); res.IsError || out["kept"] != true || !strings.Contains(message, "preparing") {
		t.Fatalf("steer: %v", out)
	}
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
}

func TestJobWhoseOmpSavedNoSessionCannotBeContinued(t *testing.T) {
	t.Run("never started", func(t *testing.T) {
		e := newAccessEnv(t, newSyncEnv(t), nil)
		if err := os.WriteFile(filepath.Join(e.host.Dir, "refuse-forward"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		job := e.start("hello", accessModel)
		e.final(job)
		steerRefused(t, job)
	})
	t.Run("started, nothing saved", func(t *testing.T) {
		e := newReconnectEnv(t)
		e.flag("unsaved")
		job := e.run("[hold]")
		e.ready(job, 1)
		callTool(t, handleCancel, map[string]any{"job_id": job.ID})
		e.final(job)
		steerRefused(t, job)
	})
}

func TestSyncRefusesASessionToResume(t *testing.T) {
	e := newSyncEnv(t)
	args := e.args("hello")
	args["session_id"] = "0123-abcd"
	res, out := callTool(t, handleRun, args)
	if message, _ := out["__error_text"].(string); !res.IsError || !strings.Contains(message, "session_id") {
		t.Fatalf("run: %v", out)
	}
}

func TestRepoThatIsOffIsRefusedBeforeTheHostIsAsked(t *testing.T) {
	e := newSyncEnv(t)
	writePrivateRepos(t, map[string]any{})
	res, out := callTool(t, handleRun, e.args("hello"))
	if !res.IsError || e.ops("hello") != 0 {
		t.Fatalf("%d hellos, %v", e.ops("hello"), out)
	}
}

func TestCollectionStopsAnOmpTheHostMayStillRun(t *testing.T) {
	stoppedFirst := func(t *testing.T, e reconnectEnv) {
		t.Helper()
		e.stopsBefore("sync_collect", 1)
	}
	t.Run("restart during setup", func(t *testing.T) {
		e := reconnectEnv{newSyncEnv(t)}
		e.configure(map[string]any{"setup": "sleep 30"})
		job := e.run("hello")
		e.until("setup to start", func() bool { return e.ops("exec") == 1 })
		e.final(e.restart(job))
		stoppedFirst(t, e)
	})
	t.Run("lost connection with a capture error", func(t *testing.T) {
		e := newReconnectEnv(t)
		job := e.run("[write kept.txt] [hold]")
		e.ready(job, 1)
		// The reconnect opens the log again, and every write to this one fails as on a full disk.
		if err := os.Remove(job.LogPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/dev/full", job.LogPath); err != nil {
			t.Fatal(err)
		}
		e.lose("hold")
		result := e.final(job)
		if captured, _ := result["capture_error"].(string); !strings.Contains(captured, "no space left") || e.ops("launch") != 2 {
			t.Fatalf("result: %v, ops: %v", result, e.opOrder())
		}
		stoppedFirst(t, e)
	})
	t.Run("second cancel while ssh is silent", func(t *testing.T) {
		e := newReconnectEnv(t)
		job := e.run("[write kept.txt] [hold]")
		e.ready(job, 1)
		fronts := e.pids("fronts")
		// A frozen ssh of this test: it neither answers nor exits.
		if err := exec.Command("kill", "-STOP", strconv.Itoa(fronts[len(fronts)-1])).Run(); err != nil {
			t.Fatal(err)
		}
		callTool(t, handleCancel, map[string]any{"job_id": job.ID})
		callTool(t, handleCancel, map[string]any{"job_id": job.ID})
		e.until("a job_stop", func() bool { return e.ops("job_stop") >= 1 })
	})
}

// The saved process id was the killed hub's ssh, which after a reboot can be anybody's process.
func TestRecoveredSyncedJobKeepsNoProcessID(t *testing.T) {
	e := newReconnectEnv(t)
	e.cut("sync_collect", "hang")
	job := e.run("[write kept.txt]")
	e.until("the collection to hang", func() bool { return e.hung("sync_collect") > 0 })
	// The record as a hub leaves it that was killed before it reaped that ssh.
	path := filepath.Join(globalStore.dataDir, job.ID+".json")
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(saved, &record); err != nil {
		t.Fatal(err)
	}
	record["pid"] = 1234567
	if saved, err = json.Marshal(record); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, saved, 0600); err != nil {
		t.Fatal(err)
	}
	reloaded := e.restart(job)
	if _, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID}); status["status"] != "running" || status["pid"] != float64(0) {
		t.Fatalf("status after the restart: %v", status)
	}
	e.uncut("sync_collect")
	if result := e.final(reloaded); result["status"] != "done" {
		t.Fatalf("result: %v", result)
	}
}

func TestOmpThatStopsAnsweringIsNotReportedDone(t *testing.T) {
	e := newReconnectEnv(t)
	rpcAckTimeout = 300 * time.Millisecond
	withShortRPCTimers(t, 5*time.Second, time.Second, 0)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	e.flag("mute-state")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "stopped answering") || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("result: %v", result)
	}
}

func TestExtraCommitsAreCountedInTheView(t *testing.T) {
	e := newSyncEnv(t)
	result := e.final(e.run("[side]"))
	if syncOf(t, result)["extras"] != float64(1) {
		t.Fatalf("result: %v", result)
	}
}

func TestSyncedJobStartsInTheSubfolderAndFromTheCommit(t *testing.T) {
	e := newSyncEnv(t)
	writeRepoFile(t, e.repo, "sub/committed.txt", "committed\n")
	commitAll(t, e.repo, "sub")
	writeRepoFile(t, e.repo, "sub/dirty.txt", "not committed\n")
	args := e.args("[write here.txt]")
	args["cwd"] = filepath.Join(e.repo, "sub")
	args["sync"] = map[string]any{"from": "commit"}
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	e.final(job)
	if cwd := e.prompts()[0]["cwd"]; !strings.HasSuffix(cwd, filepath.Join("checkouts", job.ID, "sub")) {
		t.Fatalf("omp ran in %s", cwd)
	}
	if e.branchFile(job, "sub/here.txt") != "here.txt" {
		t.Fatal("the file is not in the subfolder")
	}
	if got := syncRepoGit(t, e.repo, "ls-tree", "--name-only", "supervisor/"+job.ID, "sub/"); strings.Contains(got, "dirty.txt") {
		t.Fatalf("uncommitted work went along: %s", got)
	}
}

func TestSyncedJobOnTheDefaultMachineFindsItsHostCopy(t *testing.T) {
	e := newSyncEnv(t)
	config, err := json.Marshal(map[string]remoteMachine{e.host.Alias: {SSHHost: e.host.Alias, Command: "omp-rpc-host", Home: e.host.Home, Default: true}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE"), config, 0600); err != nil {
		t.Fatal(err)
	}
	e.configure(map[string]any{"host_copies": map[string]any{e.host.Alias: "/no/such/copy"}})
	args := e.args("hello")
	delete(args, "machine")
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("run: %v", receipt)
	}
	job := e.job(receipt)
	e.until("the checkout to be asked for", func() bool { return len(e.requests("sync_receive")) > 0 })
	if view := syncOf(t, receipt); view["host"] != e.host.Alias || e.requests("sync_receive")[0]["host_copy"] != "/no/such/copy" {
		t.Fatalf("view: %v, receive: %v", view, e.requests("sync_receive"))
	}
	e.final(job)
}

func TestTwoSetupsRunAtOnceOnAHostByDefault(t *testing.T) {
	e := newSyncEnv(t)
	e.configure(map[string]any{"setup": `echo >> "$HOME/started"; while [ ! -e "$HOME/go" ]; do sleep 0.05; done`})
	jobs := []*Job{e.run("one"), e.run("two"), e.run("three")}
	started := func() int {
		data, _ := os.ReadFile(filepath.Join(e.host.Home, "started"))
		return strings.Count(string(data), "\n")
	}
	e.until("two setups and one in line", func() bool {
		commandQueues.Lock()
		defer commandQueues.Unlock()
		q := commandQueues.hosts[e.host.Alias]
		return started() >= 2 && (started() > 2 || q != nil && len(q.waiting) == 1)
	})
	if started() != 2 {
		t.Errorf("%d setups run at once", started())
	}
	e.hostFile("go", "")
	for _, job := range jobs {
		e.final(job)
	}
}

func TestReconnectLimitIsConfigurable(t *testing.T) {
	t.Setenv("SUPERVISOR_SYNC_RECONNECT_MINUTES", "3")
	if got := reconnectLimit(); got != 3*time.Minute {
		t.Fatalf("limit: %s", got)
	}
}

func TestLandingOutlastsAHostThatIsAwayForAMoment(t *testing.T) {
	for _, op := range []string{"sync_receive", "exec"} {
		t.Run(op, func(t *testing.T) {
			e := newLandEnv(t)
			e.configure(map[string]any{"check": "true"})
			job := e.heldJob("[write new.txt]")
			e.say(op, hostRefusal(op, "busy"))
			attempts := e.ops(op)
			e.release(job)
			e.until("a second attempt", func() bool { stillRunning(t, job); return e.ops(op) >= attempts+2 })
			e.unsay(op)
			e.lands(job)
		})
	}
}

func TestRemovedMachineEndsTheReconnect(t *testing.T) {
	e := newReconnectEnv(t)
	syncGoneLimit = 300 * time.Millisecond
	job := e.run("[hold]")
	e.ready(job, 1)
	if err := os.WriteFile(os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE"), []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	syncCollectLimit = 100 * time.Millisecond
	e.lose("")
	result := e.final(job)
	if report, _ := result["report"].(string); result["status"] != "error" || !strings.Contains(report, "no longer configured") {
		t.Fatalf("result: %v", result)
	}
}

// The second cancel could not reach the host, so the hourly run has the omp to stop before it collects.
func TestLateCollectionStopsTheOmpASecondCancelCouldNot(t *testing.T) {
	e := newReconnectEnv(t)
	job := e.run("[write kept.txt] [hold]")
	e.ready(job, 1)
	for _, op := range []string{"job_state", "job_stop"} {
		e.cut(op, "connection refused")
	}
	e.lose("hold")
	e.reconnecting(job)
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.awaitTasks()
	omp := e.omps()[0].PID
	job.mu.RLock()
	live, failed := job.Sync.HostLive, job.Sync.Error.Text
	job.mu.RUnlock()
	if !live || failed == "" || !isProcessAlive(omp) {
		t.Fatalf("after the second cancel: host_live=%v error=%q omp alive=%v", live, failed, isProcessAlive(omp))
	}
	e.uncut("job_state")
	e.uncut("job_stop")
	stops, launch := e.ops("job_stop"), e.requests("launch")[0]["launch_id"]
	named := slices.DeleteFunc(e.requests("job_stop"), func(stop map[string]any) bool { return stop["launch_id"] == nil })
	if len(named) != 1 || named[0]["launch_id"] != launch {
		t.Fatalf("only the second cancel names the launch: %v", named)
	}

	globalStore.cleanCheckouts()

	sent := e.requests("job_stop")
	if e.ops("job_stop") != stops+1 || sent[len(sent)-1]["launch_id"] != nil {
		t.Fatalf("job_stop: %v", sent)
	}
	e.allGone()
	job.mu.RLock()
	live, failed = job.Sync.HostLive, job.Sync.Error.Text
	job.mu.RUnlock()
	if live || failed != "" || e.branchFile(job, "kept.txt") != "kept.txt" {
		t.Fatalf("host_live=%v error=%q", live, failed)
	}
}
