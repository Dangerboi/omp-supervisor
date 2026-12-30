package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// repairHook makes the stand-in omp run ~/repair.sh in its checkout when it is asked to repair, or
// resumed. The script's exit code says how the turn ends: 9 never, 8 by the cost limit, 7 by an error.
const repairHook = `streaming = true;
  if (text.includes("[keep]")) { streaming = false; say("KEEP AS GIVEN: data.bin"); return end(); }
  if (text.includes("could not be landed") || text.includes("could not be applied") || text.includes("you have been resumed")) {
    const run = require("child_process").spawnSync("sh", [path.join(os.homedir(), "repair.sh")], { stdio: "ignore" });
    const report = path.join(os.homedir(), "report.txt");
    const said = fs.existsSync(report) ? fs.readFileSync(report, "utf8") : "";
    if (run.status === 9) return;
    if (run.status === 6) { streaming = false; return end(); }
    if (run.status === 8) { streaming = false; end(); return refuse(id); }
    if (run.status === 7) { streaming = false; say("", "error", said || "the model broke"); return end(); }
    if (said) { streaming = false; say(said); return end(); }
  }`

func repairFakeOmp() string { return strings.Replace(syncFakeOmp, "streaming = true;", repairHook, 1) }

func newRepairEnv(t *testing.T) *syncEnv {
	t.Helper()
	old := syncReconnectDelay
	// Registered first, so it runs after every task that reads it is gone.
	t.Cleanup(func() { syncReconnectDelay = old })
	syncReconnectDelay = 10 * time.Millisecond
	e := newLandEnv(t)
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, repairFakeOmp())
	host := filepath.Join(e.host.Dir, "ssh.real")
	script, err := os.ReadFile(host)
	if err != nil {
		t.Fatal(err)
	}
	script = regexp.MustCompile(`'OMP_BIN=[^']*'`).ReplaceAllLiteral(script, []byte(shellQuote("OMP_BIN="+omp)))
	if err := os.WriteFile(host, script, 0700); err != nil {
		t.Fatal(err)
	}
	return e
}

func (e *syncEnv) onRepair(script string) { e.hostFile("repair.sh", script) }

func (e *syncEnv) hostText(name string) string {
	data, _ := os.ReadFile(filepath.Join(e.host.Home, name))
	return strings.TrimSpace(string(data))
}

// repairPrompts are the turns that asked the author to fix its change.
func (e *syncEnv) repairPrompts() []string {
	var out []string
	for _, entry := range e.prompts() {
		if strings.Contains(entry["text"], "could not be landed") {
			out = append(out, entry["text"])
		}
	}
	return out
}

func (e *syncEnv) waitFile(name string) {
	e.t.Helper()
	e.until(name, func() bool { _, err := os.Stat(filepath.Join(e.host.Home, name)); return err == nil })
}

// handed checks a job whose landing was left to the parent session.
func (e *syncEnv) handed(job *Job, tries int, reason ...string) map[string]any {
	e.t.Helper()
	result := e.waits(job, reason...)
	view := landView(e.t, result)
	got, _ := view["tries"].(float64)
	if view["handed"] != true || int(got) != tries || view["since"] == "" {
		e.t.Fatalf("landing %v, want %d tries", view, tries)
	}
	return result
}

// conflicted starts a job whose change to shared.txt conflicts with a commit made while it worked.
func (e *syncEnv) conflicted() (job *Job, theirs string) {
	e.t.Helper()
	job = e.heldJob("[write shared.txt]")
	writeRepoFile(e.t, e.repo, "shared.txt", "theirs\n")
	theirs = commitAll(e.t, e.repo, "theirs")
	return job, theirs
}

func TestRepairThatSolvesAConflictLands(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, ".gitignore", "*.ign\n")
	writeRepoFile(t, e.repo, "shared.txt", "one\n")
	writeRepoFile(t, e.repo, "mine.txt", "one\n")
	commitAll(t, e.repo, "start")
	e.configure(map[string]any{"setup": `echo built > build.ign`})
	e.onRepair(`git symbolic-ref --short HEAD > "$HOME/on"
git rev-parse HEAD^2 > "$HOME/old-result"
grep -c '^<<<<<<<\|^>>>>>>>' shared.txt > "$HOME/markers"
cat build.ign > "$HOME/ignored"
printf 'theirs\nshared.txt\n' > shared.txt`)
	job, theirs := e.conflicted()
	writeRepoFile(t, e.repo, "mine.txt", "the user's\n")
	writeRepoFile(t, e.repo, "untracked.txt", "kept\n")
	status := e.git("status", "--porcelain")
	e.release(job)

	result := e.lands(job)
	if view := landView(t, result); view["tries"] != float64(1) || view["handed"] != nil {
		t.Fatalf("landing %v", view)
	}
	if e.git("rev-parse", "main^") != theirs || e.git("show", "main:shared.txt") != "theirs\nshared.txt" {
		t.Fatalf("main: %s", e.git("log", "-p", "-2", "main"))
	}
	if got := e.git("status", "--porcelain"); got != status {
		t.Fatalf("status %q, was %q", got, status)
	}
	if data, _ := os.ReadFile(filepath.Join(e.repo, "mine.txt")); string(data) != "the user's\n" {
		t.Fatalf("mine.txt holds %q", data)
	}
	if e.hostText("on") != "main" || e.hostText("markers") != "2" || e.hostText("ignored") != "built" {
		t.Fatalf("branch %q, %q marker lines, ignored file %q", e.hostText("on"), e.hostText("markers"), e.hostText("ignored"))
	}
	// The job's branch moves on with its history.
	branch := "supervisor/" + job.ID
	if syncOf(t, result)["branch"] != branch {
		t.Fatalf("branch %v", syncOf(t, result)["branch"])
	}
	e.git("merge-base", "--is-ancestor", e.hostText("old-result"), branch)
	prompt := e.repairPrompts()[0]
	for _, want := range []string{"main", "shared.txt", "CONFLICT", "Uncommitted edits the user had", "only your own change"} {
		if !strings.Contains(prompt, want) {
			t.Errorf("prompt lacks %q: %s", want, prompt)
		}
	}
}

func TestRepairThatSolvesAFailingCheckLands(t *testing.T) {
	e := newRepairEnv(t)
	e.configure(map[string]any{"check": `if [ -e new.txt ] && [ ! -e extra.txt ]; then echo needs-extra; exit 3; fi`})
	e.onRepair(`echo more > extra.txt`)
	job := e.run("[write new.txt]")
	result := e.lands(job)
	view := landView(t, result)
	if view["tries"] != float64(1) || view["verified"] != true {
		t.Fatalf("landing %v", view)
	}
	if files := e.git("diff-tree", "-r", "--name-only", "--no-commit-id", "main"); files != "extra.txt\nnew.txt" {
		t.Fatalf("committed %q", files)
	}
	prompt := e.repairPrompts()[0]
	for _, want := range []string{"exit code 3", "needs-extra", "[ ! -e extra.txt ]", "try 1 of 2"} {
		if !strings.Contains(prompt, want) {
			t.Errorf("prompt lacks %q: %s", want, prompt)
		}
	}
	e.checkCheckoutGone(job)
}

func TestRepairTriesEndWithTheParent(t *testing.T) {
	for name, c := range map[string]struct {
		keys  map[string]any
		tries int
		why   string
	}{
		"two by default": {nil, 2, "after 2 repair tries"},
		"configured":     {map[string]any{"repair_tries": 1}, 1, "after 1 repair tries"},
		"none":           {map[string]any{"repair_tries": 0}, 0, "exit code 3"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			keys := map[string]any{"check": `test ! -e new.txt || exit 3`}
			for key, value := range c.keys {
				keys[key] = value
			}
			e.configure(keys)
			e.onRepair(`echo again >> notes.txt`)
			tip := e.git("rev-parse", "main")
			job := e.run("[write new.txt]")
			e.handed(job, c.tries, c.why, "exit code 3")
			if e.git("rev-parse", "main") != tip || e.branchFile(job, "new.txt") != "new.txt" || len(e.repairPrompts()) != c.tries {
				t.Fatalf("%d repair prompts", len(e.repairPrompts()))
			}
			if c.tries == 2 && e.branchFile(job, "notes.txt") != "again\nagain" {
				t.Fatalf("notes %q", e.branchFile(job, "notes.txt"))
			}
		})
	}
}

func TestRepairThatLeavesTheConflictNeverLands(t *testing.T) {
	for name, c := range map[string]struct{ script, why string }{
		"untouched":    {``, "changed nothing"},
		"markers left": {`echo x >> notes.txt`, "conflict markers"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			writeRepoFile(t, e.repo, "shared.txt", "one\n")
			commitAll(t, e.repo, "start")
			e.onRepair(c.script)
			job, theirs := e.conflicted()
			e.release(job)
			e.handed(job, 2, c.why)
			if e.git("rev-parse", "main") != theirs {
				t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
			}
		})
	}
}

func TestCheckFailingWithoutTheJobsChangeUsesNoTry(t *testing.T) {
	e := newRepairEnv(t)
	e.configure(map[string]any{"check": landChecks + `echo broken-build; exit 4`})
	first := e.run("[write new.txt]")
	result := e.waits(first, "without the job's change", "exit code 4", "broken-build")
	if view := landView(t, result); view["tries"] != nil || view["handed"] != nil || len(e.repairPrompts()) != 0 {
		t.Fatalf("landing %v", view)
	}
	if e.lines("checks") != 2 {
		t.Fatalf("%d checks", e.lines("checks"))
	}
	e.checkCheckoutGone(first)
	// The answer for this tip is kept.
	e.waits(e.run("[write other.txt]"), "without the job's change")
	if e.lines("checks") != 3 {
		t.Fatalf("%d checks", e.lines("checks"))
	}
}

// repairHeld starts a job whose first landing fails its check and whose repair never ends.
func (e *syncEnv) repairHeld(script string) *Job {
	e.t.Helper()
	e.configure(map[string]any{"check": `test ! -e new.txt || test -e extra.txt || exit 3`})
	e.onRepair(`echo half > partial.txt; : > "$HOME/in-repair"; ` + script)
	job := e.run("[write new.txt]")
	e.waitFile("in-repair")
	return job
}

// keptAside checks that the job's branch holds its last complete result and the unfinished repair is
// an extra, also after the checkout was collected once more and removed.
func (e *syncEnv) keptAside(job *Job) {
	e.t.Helper()
	check := func() {
		e.t.Helper()
		files := e.git("ls-tree", "--name-only", "supervisor/"+job.ID)
		if !strings.Contains(files, "new.txt") || strings.Contains(files, "partial.txt") {
			e.t.Fatalf("the job's branch holds %q", files)
		}
		ref := "refs/omp-supervisor/" + job.ID + "/extra/1"
		if e.refs(ref) == "" || e.git("show", ref+":partial.txt") != "half" {
			e.t.Fatalf("the unfinished repair is not kept: %q", e.refs("refs/omp-supervisor/"+job.ID))
		}
	}
	check()
	e.awaitTasks()
	job.mu.Lock()
	job.Sync.Landed = true
	job.mu.Unlock()
	globalStore.cleanCheckouts()
	if _, err := os.Stat(e.hostCheckout(job.ID)); !os.IsNotExist(err) {
		job.mu.RLock()
		defer job.mu.RUnlock()
		e.t.Fatalf("the checkout stays: %s", job.Sync.Kept.Text)
	}
	check()
}

func TestRepairThatDoesNotFinishKeepsTheLastResult(t *testing.T) {
	for name, c := range map[string]struct{ script, why string }{
		"cost limit": {`exit 8`, "cost limit"},
		"deadline":   {`exit 9`, "deadline"},
		"error":      {`exit 7`, "the model broke"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			job := e.repairHeld(c.script)
			if name == "deadline" {
				job.mu.Lock()
				job.Deadline = time.Now().Add(50 * time.Millisecond)
				globalStore.armDeadlineLocked(job)
				job.mu.Unlock()
			}
			result := e.handed(job, 1, c.why, "exit code 3")
			if !strings.Contains(result["report"].(string), "finished") {
				t.Fatalf("report %q", result["report"])
			}
			e.keptAside(job)
		})
	}
}

func TestCancelDuringARepairKeepsTheLastResult(t *testing.T) {
	e := newRepairEnv(t)
	job := e.repairHeld(`exit 9`)
	_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	if status["status"] != "running" || syncOf(t, status)["phase"] != "repairing" {
		t.Fatalf("status: %v", status)
	}
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	result := e.final(job)
	view := landView(t, result)
	reason, _ := view["reason"].(string)
	if result["status"] != "canceled" || view["state"] != "waiting" || view["handed"] != nil || !strings.Contains(reason, "canceled during the repair") {
		t.Fatalf("result: %v", result)
	}
	e.keptAside(job)
}

func TestRepairThatCannotStartGoesToTheParent(t *testing.T) {
	const blocked = `if [ -e new.txt ]; then : > "$HOME/checking"; while [ ! -e "$HOME/go" ]; do sleep 0.02; done; exit 3; fi`
	for name, c := range map[string]struct {
		why string
		do  func(*syncEnv, *Job)
	}{
		"no session": {"no session", func(_ *syncEnv, job *Job) {
			job.mu.Lock()
			job.SessionID = ""
			job.mu.Unlock()
		}},
		"no time left": {"no time is left", func(_ *syncEnv, job *Job) {
			job.mu.Lock()
			job.Deadline = time.Now().Add(-time.Second)
			job.mu.Unlock()
		}},
		"checkout gone": {"could not be prepared", func(e *syncEnv, job *Job) {
			if err := os.RemoveAll(e.hostCheckout(job.ID)); err != nil {
				e.t.Fatal(err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			e.configure(map[string]any{"check": blocked})
			job := e.run("[write new.txt]")
			e.waitFile("checking")
			c.do(e, job)
			e.hostFile("go", "")
			e.handed(job, 0, c.why, "exit code 3")
			if len(e.repairPrompts()) != 0 || e.branchFile(job, "new.txt") != "new.txt" {
				t.Fatalf("%d repair prompts", len(e.repairPrompts()))
			}
		})
	}
}

func TestRepairOfAHostThatStaysAwayGoesToTheParent(t *testing.T) {
	old := syncReconnectLimit
	// Registered first, so it runs after every task that reads it is gone.
	t.Cleanup(func() { syncReconnectLimit = old })
	e := newRepairEnv(t)
	t.Setenv("SUPERVISOR_SYNC_RECONNECT_MINUTES", "")
	syncReconnectLimit = 2 * time.Second
	e.configure(map[string]any{"check": `test ! -e new.txt || exit 3`})
	e.cut("job_state", "connection reset")
	job := e.run("[write new.txt]")
	result := e.handed(job, 1, "did not come back", "exit code 3")
	if !strings.Contains(result["report"].(string), "finished") || len(e.repairPrompts()) != 0 {
		t.Fatalf("report %q", result["report"])
	}
	e.uncut("job_state")
}

func TestHubRestartDuringARepairDoesNotCountItTwice(t *testing.T) {
	e := newRepairEnv(t)
	e.configure(map[string]any{"check": `test ! -e new.txt || test -e extra.txt || exit 3`})
	e.onRepair(`echo more > extra.txt`)
	// The hub dies after the checkout was set and before the author was resumed.
	e.cut("job_state", "hang")
	job := e.run("[write new.txt]")
	e.until("the resume to start", func() bool { return e.ops("job_state") >= 1 })
	record := e.stop(job)
	e.uncut("job_state")
	reloaded := e.restart(record)
	result := e.lands(reloaded)
	if view := landView(t, result); view["tries"] != float64(1) {
		t.Fatalf("landing %v", view)
	}
	if prompts := e.repairPrompts(); len(prompts) != 1 || e.ops("sync_set") != 1 {
		t.Fatalf("%d repair prompts, %d checkouts set", len(prompts), e.ops("sync_set"))
	}
}

func TestRepairTriesAreTheUsersToSet(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, ".omp-supervisor.json", `{"repair_tries": 5}`)
	commitAll(t, e.repo, "config")
	for _, want := range []string{"committed file", "from 0 to 10"} {
		if res, out := callTool(t, handleRun, e.args("x")); !res.IsError || !strings.Contains(out["__error_text"].(string), want) {
			t.Fatalf("run: %v", out)
		}
		e.git("rm", "-q", "--ignore-unmatch", ".omp-supervisor.json")
		if want == "committed file" {
			commitAll(t, e.repo, "without")
			e.configure(map[string]any{"repair_tries": 11})
		}
	}
}

func TestRepairWhoseFilesMayNotBeSentGoesToTheParent(t *testing.T) {
	fakeGitleaks(t, leakingGitleaks)
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "shared.txt", "one\n")
	commitAll(t, e.repo, "start")
	writePrivateRepos(t, map[string]any{e.repo: map[string]any{"enabled": true, "secret_scan": true, "check": ""}})
	job := e.heldJob("[write shared.txt]")
	writeRepoFile(t, e.repo, "key", secretLine())
	writeRepoFile(t, e.repo, "shared.txt", "theirs\n")
	theirs := commitAll(t, e.repo, "theirs")
	e.release(job)
	result := e.handed(job, 0, "gitleaks found secrets", "shared.txt")
	if reason, _ := landView(t, result)["reason"].(string); strings.Contains(reason, scanSecret()) {
		t.Fatalf("reason %q", reason)
	}
	if e.ops("sync_set") != 0 || e.ops("sync_receive") != 1 || len(e.repairPrompts()) != 0 || e.git("rev-parse", "main") != theirs {
		t.Fatalf("%d checkouts set, %d transfers, %d prompts", e.ops("sync_set"), e.ops("sync_receive"), len(e.repairPrompts()))
	}
}

// binaryConflict starts a job whose change to a binary file conflicts, which leaves no markers.
func (e *syncEnv) binaryConflict() (job *Job, theirs string) {
	e.t.Helper()
	writeRepoFile(e.t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(e.t, e.repo, "data.bin", "one\n")
	commitAll(e.t, e.repo, "start")
	job = e.heldJob("[write data.bin]")
	writeRepoFile(e.t, e.repo, "data.bin", "theirs\n")
	theirs = commitAll(e.t, e.repo, "theirs")
	e.release(job)
	return job, theirs
}

func TestConflictWithoutMarkersLandsOnlyWhenTheFileWasDecided(t *testing.T) {
	t.Run("decided", func(t *testing.T) {
		e := newRepairEnv(t)
		e.onRepair(`echo both > data.bin`)
		job, _ := e.binaryConflict()
		e.lands(job)
		if got := e.git("show", "main:data.bin"); got != "both" {
			t.Fatalf("data.bin %q", got)
		}
		if prompt := e.repairPrompts()[0]; !strings.Contains(prompt, "left no markers in these files, which hold one side only: data.bin") {
			t.Fatalf("prompt: %s", prompt)
		}
	})
	t.Run("left as given", func(t *testing.T) {
		e := newRepairEnv(t)
		e.onRepair(`echo x >> notes.txt`)
		job, theirs := e.binaryConflict()
		e.handed(job, 2, "no markers", "data.bin")
		if e.git("rev-parse", "main") != theirs {
			t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
		}
		// Going on with the job does not decide it either.
		res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[write other.txt]"})
		if res.IsError {
			t.Fatalf("steer: %v", out)
		}
		e.handed(e.job(out), 2, "data.bin")
		if e.git("rev-parse", "main") != theirs {
			t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
		}
	})
}

func TestNoRepairOnceLandingIsTurnedOff(t *testing.T) {
	e := newRepairEnv(t)
	e.configure(map[string]any{"check": `if [ -e new.txt ]; then : > "$HOME/checking"; while [ ! -e "$HOME/go" ]; do sleep 0.02; done; exit 3; fi`})
	job := e.run("[write new.txt]")
	e.waitFile("checking")
	e.configure(map[string]any{"land": "branch"})
	e.hostFile("go", "")
	e.waits(job, "no repair was tried", "exit code 3")
	if len(e.repairPrompts()) != 0 || e.ops("sync_set") != 0 {
		t.Fatalf("%d repair prompts, %d checkouts set", len(e.repairPrompts()), e.ops("sync_set"))
	}
}

// loseSet starts a conflicted job whose checkout is set for a repair without the hub ever hearing so.
func (e *syncEnv) loseSet(start func() (*Job, string)) (*Job, string) {
	e.t.Helper()
	e.cut("sync_set", "lose")
	job, theirs := start()
	e.until("the checkout to be set", func() bool { return e.hung("sync_set") > 0 })
	return job, theirs
}

// cleaned collects the checkout once more and removes it.
func (e *syncEnv) cleaned(job *Job) {
	e.t.Helper()
	e.awaitTasks()
	job.mu.Lock()
	job.Sync.Landed = true
	job.mu.Unlock()
	globalStore.cleanCheckouts()
	if _, err := os.Stat(e.hostCheckout(job.ID)); !os.IsNotExist(err) {
		job.mu.RLock()
		defer job.mu.RUnlock()
		e.t.Fatalf("the checkout stays: %s", job.Sync.Kept.Text)
	}
}

func TestRestartBeforeARepairIsSavedKeepsTheBranch(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "shared.txt", "one\n")
	commitAll(t, e.repo, "start")
	job, _ := e.loseSet(func() (*Job, string) {
		job, theirs := e.conflicted()
		e.release(job)
		return job, theirs
	})
	record := e.stop(job)
	e.uncut("sync_set")
	e.configure(map[string]any{"land": "branch"})
	reloaded := e.restart(record)
	e.waits(reloaded, "branch")
	e.cleaned(reloaded)
	if got := e.branchFile(job, "shared.txt"); got != "shared.txt" {
		t.Fatalf("the job's branch moved to the unfinished repair: %q", got)
	}
}

func TestFinishedRepairCollectedLateReachesTheBranch(t *testing.T) {
	e := newRepairEnv(t)
	syncCollectLimit = 2 * time.Second
	e.configure(map[string]any{"check": `test ! -e new.txt || test -e extra.txt || exit 3`})
	cut := shellQuote(filepath.Join(e.host.Dir, "cut-sync_collect"))
	e.onRepair(`echo more > extra.txt; echo 'connection reset' > ` + cut)
	job := e.run("[write new.txt]")
	result := e.final(job)
	if reason, _ := landView(t, result)["reason"].(string); !strings.Contains(reason, "could not be collected") {
		t.Fatalf("result: %v", result)
	}
	e.awaitTasks()
	e.uncut("sync_collect")
	globalStore.cleanCheckouts()
	if files := e.git("ls-tree", "--name-only", "supervisor/"+job.ID); !strings.Contains(files, "extra.txt") {
		t.Fatalf("the job's branch holds %q", files)
	}
}

// binaryAndText starts a job that changes a binary file, which conflicts at once, and a text file.
func (e *syncEnv) binaryAndText() (job *Job, theirs string) {
	e.t.Helper()
	writeRepoFile(e.t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(e.t, e.repo, "data.bin", "one\n")
	writeRepoFile(e.t, e.repo, "shared.txt", "one\n")
	commitAll(e.t, e.repo, "start")
	job = e.heldJob("[write data.bin] [write shared.txt]")
	writeRepoFile(e.t, e.repo, "data.bin", "theirs\n")
	theirs = commitAll(e.t, e.repo, "theirs")
	e.release(job)
	return job, theirs
}

func TestASecondConflictKeepsTheUndecidedFile(t *testing.T) {
	e := newRepairEnv(t)
	repo := shellQuote(e.repo)
	// The first repair leaves the binary file, and the branch moves into a second conflict.
	e.onRepair(`if [ ! -e "$HOME/moved" ]; then : > "$HOME/moved"
printf 'again\n' > ` + repo + `/shared.txt; git -C ` + repo + ` commit -qam again; echo x >> notes.txt
else printf 'both\n' > shared.txt; fi`)
	job, _ := e.binaryAndText()
	e.handed(job, 2, "data.bin")
	if got := e.git("show", "main:shared.txt"); got != "again" {
		t.Fatalf("landed: shared.txt is %q", got)
	}
}

func TestACancelledRepairKeepsTheUndecidedFile(t *testing.T) {
	e := newRepairEnv(t)
	e.onRepair(`echo x >> notes.txt`)
	job, theirs := e.loseSet(e.binaryAndText)
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
	e.awaitTasks()
	e.uncut("sync_set")
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[write other.txt]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	e.handed(e.job(out), 2, "data.bin")
	if e.git("rev-parse", "main") != theirs {
		t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
	}
}

func TestAConflictedPathThatIsGoneIsNotUndecided(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "a.txt", "one\ntwo\nthree\n")
	commitAll(t, e.repo, "start")
	job := e.heldJob("[write new.txt]")
	job.mu.RLock()
	checkout := job.Sync.Checkout
	job.mu.RUnlock()
	syncRepoGit(t, checkout, "mv", "a.txt", "mine.txt")
	e.git("mv", "a.txt", "theirs.txt")
	commitAll(t, e.repo, "theirs")
	e.onRepair(`rm -f mine.txt; printf 'one\ntwo\nthree\nfour\n' > theirs.txt`)
	e.release(job)
	e.lands(job)
}

func TestAFileConfirmedAsGivenLands(t *testing.T) {
	for name, c := range map[string]struct {
		report string
		lands  bool
	}{
		"confirmed":            {"Checked it.\nKEEP AS GIVEN: data.bin\n", true},
		"another path":         {"KEEP AS GIVEN: shared.txt\nKEEP AS GIVEN: nothing.bin\n", false},
		"mentioned in passing": {"I would KEEP AS GIVEN: data.bin if asked.\n", false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
			writeRepoFile(t, e.repo, "data.bin", "one\n")
			commitAll(t, e.repo, "start")
			e.hostFile("report.txt", c.report)
			job := e.heldJob("[write data.bin] [write new.txt]")
			writeRepoFile(t, e.repo, "data.bin", "theirs\n")
			theirs := commitAll(t, e.repo, "theirs")
			e.release(job)
			if c.lands {
				e.lands(job)
				if e.git("show", "main:data.bin") != "theirs" || e.git("show", "main:new.txt") != "new.txt" {
					t.Fatalf("main: %s", e.git("log", "-p", "-1", "main"))
				}
			} else {
				e.handed(job, 2, "data.bin")
				if e.git("rev-parse", "main") != theirs {
					t.Fatal("main moved")
				}
			}
			if prompt := e.repairPrompts()[0]; !strings.Contains(prompt, "KEEP AS GIVEN: <path>") {
				t.Fatalf("prompt: %s", prompt)
			}
		})
	}
}

// Only what is said since the repair began confirms a file, and a repair that did not finish puts back
// what the job had.
func TestALineSaidBeforeARepairConfirmsNothing(t *testing.T) {
	for name, finishes := range map[string]bool{"repair done": true, "repair failed": false} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
			writeRepoFile(t, e.repo, "data.bin", "one\n")
			commitAll(t, e.repo, "start")
			e.hostFile("report.txt", "Checked it.\n")
			if !finishes {
				e.onRepair(`exit 7`)
			}
			job := e.heldJob("[write data.bin] [write new.txt]")
			job.mu.Lock()
			job.Added = "KEEP AS GIVEN: data.bin"
			job.mu.Unlock()
			writeRepoFile(t, e.repo, "data.bin", "theirs\n")
			theirs := commitAll(t, e.repo, "theirs")
			e.release(job)
			if finishes {
				e.handed(job, 2, "data.bin")
			} else {
				e.handed(job, 1, "the repair did not finish")
			}
			if e.git("rev-parse", "main") != theirs {
				t.Fatal("main moved")
			}
			job.mu.RLock()
			defer job.mu.RUnlock()
			if !finishes && job.Added != "KEEP AS GIVEN: data.bin" {
				t.Fatalf("added = %q", job.Added)
			}
		})
	}
}

// A repair that says nothing confirms nothing, and what was said before it stays for the user.
func TestASilentRepairConfirmsNothingAndLosesNothing(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(t, e.repo, "data.bin", "one\n")
	commitAll(t, e.repo, "start")
	e.onRepair(`exit 6`)
	job := e.heldJob("[write data.bin] [write new.txt]")
	writeRepoFile(t, e.repo, "data.bin", "theirs\n")
	theirs := commitAll(t, e.repo, "theirs")
	if res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "finish [keep]"}); res.IsError {
		t.Fatalf("steer: %v", out)
	}
	e.handed(job, 2, "data.bin")
	if e.git("rev-parse", "main") != theirs {
		t.Fatal("main moved")
	}
	if report, _ := job.getReport(1000); report != "KEEP AS GIVEN: data.bin" {
		t.Fatalf("report = %q", report)
	}
}

func TestARepairKeepsWhatWasAddedBeforeIt(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(t, e.repo, "data.bin", "one\n")
	commitAll(t, e.repo, "start")
	e.hostFile("report.txt", "KEEP AS GIVEN: data.bin")
	job := e.heldJob("[write data.bin] [write new.txt]")
	job.mu.Lock()
	job.Added = "the earlier addition"
	job.mu.Unlock()
	writeRepoFile(t, e.repo, "data.bin", "theirs\n")
	commitAll(t, e.repo, "theirs")
	e.release(job)
	e.lands(job)
	job.mu.RLock()
	defer job.mu.RUnlock()
	if job.Added != "the earlier addition" || job.Report != "KEEP AS GIVEN: data.bin" {
		t.Fatalf("report = %q, added = %q", job.Report, job.Added)
	}
}

func TestAnUnfinishedRepairKeepsTheEndOfTheCheckOutput(t *testing.T) {
	e := newRepairEnv(t)
	e.configure(map[string]any{"check": `test ! -e new.txt && exit 0; i=0; while [ $i -lt 100 ]; do echo "line $i of the output"; i=$((i+1)); done; echo last words; exit 3`})
	e.hostFile("report.txt", strings.Repeat("the model broke ", 100))
	e.onRepair(`exit 7`)
	e.handed(e.run("[write new.txt]"), 1, "the model broke", "exit code 3", "last words")
}

func TestRepairTriesAreReadAgainBeforeARepair(t *testing.T) {
	e := newRepairEnv(t)
	check := `if [ -e new.txt ]; then : > "$HOME/checking"; while [ ! -e "$HOME/go" ]; do sleep 0.02; done; exit 3; fi`
	e.configure(map[string]any{"check": check})
	job := e.run("[write new.txt]")
	e.waitFile("checking")
	e.configure(map[string]any{"check": check, "repair_tries": 0})
	e.hostFile("go", "")
	e.handed(job, 0, "exit code 3")
	if len(e.repairPrompts()) != 0 {
		t.Fatalf("%d repair prompts", len(e.repairPrompts()))
	}
}

func TestAContinuationAfterARepairRepairsItsOwnConflict(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "mine.txt", "one\n")
	commitAll(t, e.repo, "start")
	writeRepoFile(t, e.repo, "mine.txt", "uncommitted\n")
	e.configure(map[string]any{"check": `test ! -e new.txt || test -e extra.txt || exit 3`})
	e.onRepair(`if grep -q '^<<<<<<<' mine.txt; then echo resolved > mine.txt; else echo more > extra.txt; fi`)
	first := e.run("[write new.txt]")
	e.lands(first)
	res, out := callTool(t, handleSteer, map[string]any{"job_id": first.ID, "text": "[write mine.txt] [hold]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	next := e.job(out)
	e.held(next, 3)
	writeRepoFile(t, e.repo, "mine.txt", "theirs\n")
	e.git("commit", "-qm", "theirs", "mine.txt")
	e.release(next)
	e.lands(next)
	if got := e.git("show", "main:mine.txt"); got != "resolved" {
		t.Fatalf("mine.txt %q", got)
	}
}

func TestTipCheckAnswersAreBounded(t *testing.T) {
	for i := range maxTipChecks * 3 {
		keepTipCheck(t.Name()+strconv.Itoa(i), checkFailure{why: "broken"})
	}
	kept := 0
	tipChecks.Range(func(any, any) bool { kept++; return true })
	if kept > maxTipChecks {
		t.Fatalf("%d answers kept", kept)
	}
}

func TestRepairAfterAFailedSetupIsGivenTheSetupCommand(t *testing.T) {
	e := newRepairEnv(t)
	setup := `test ! -e new.txt || test -e extra.txt || exit 3`
	e.configure(map[string]any{"setup": setup, "check": "true"})
	e.onRepair(`echo more > extra.txt`)

	job := e.run("[write new.txt]")
	e.lands(job)

	prompt := e.repairPrompts()[0]
	if !strings.Contains(prompt, "The setup of the check is this command:\n"+setup+"\n") || strings.Contains(prompt, "The check is this command") {
		t.Fatalf("repair prompt: %s", prompt)
	}
}
