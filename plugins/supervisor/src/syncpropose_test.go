package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// proposeHook makes the stand-in omp run ~/propose.sh in its checkout when it is asked to work out
// commands. Exit code 9 keeps the turn open.
const proposeHook = `streaming = true;
  if (text.includes("omp-supervisor-proposal.json")) {
    fs.appendFileSync(path.join(os.homedir(), "proposals-asked"), "asked\n");
    const run = require("child_process").spawnSync("sh", [path.join(os.homedir(), "propose.sh")], { stdio: "ignore" });
    if (run.status === 9) return;
    if (run.status === 7) { streaming = false; say("", "error", "the model broke"); return end(); }
  }`

const (
	proposedSetup = `: > built`
	proposedCheck = `test -e built && test ! -e broken && echo run >> "$HOME/checks"`
	heldCheck     = `: > "$HOME/checking"; while [ ! -e "$HOME/go" ]; do sleep 0.02; done; test ! -e broken`
)

func newProposeEnv(t *testing.T) *syncEnv {
	t.Helper()
	e := newLandEnv(t)
	omp := filepath.Join(t.TempDir(), "omp")
	writeFake(t, omp, strings.Replace(syncFakeOmp, "streaming = true;", proposeHook, 1))
	host := filepath.Join(e.host.Dir, "ssh.real")
	script, err := os.ReadFile(host)
	if err != nil {
		t.Fatal(err)
	}
	script = regexp.MustCompile(`'OMP_BIN=[^']*'`).ReplaceAllLiteral(script, []byte(shellQuote("OMP_BIN="+omp)))
	if err := os.WriteFile(host, script, 0700); err != nil {
		t.Fatal(err)
	}
	e.silent(map[string]any{})
	return e
}

// silent turns the repository on with these keys and says nothing about a check unless they do.
func (e *syncEnv) silent(keys map[string]any) {
	e.t.Helper()
	keys["enabled"], keys["secret_scan"] = true, false
	writePrivateRepos(e.t, map[string]any{e.repo: keys})
}

func (e *syncEnv) proposes(setup, check string, then ...string) {
	e.t.Helper()
	answer, _ := json.Marshal(map[string]string{"setup": setup, "check": check})
	e.hostFile("propose.sh", fmt.Sprintf("cat > %s <<'EOF'\n%s\nEOF\necho junk > junk.txt\n%s\n", proposalFile, answer, strings.Join(then, "\n")))
}

func proposalJobs() []*Job {
	globalStore.mu.RLock()
	defer globalStore.mu.RUnlock()
	var out []*Job
	for _, j := range globalStore.jobs {
		j.mu.RLock()
		if j.Sync != nil && j.Sync.Proposal != nil {
			out = append(out, j)
		}
		j.mu.RUnlock()
	}
	return out
}

func proposalOf(j *Job) proposalState {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return *j.Sync.Proposal
}

// proposed waits for count proposal jobs and returns the newest.
func (e *syncEnv) proposed(count int) *Job {
	e.t.Helper()
	e.until(fmt.Sprintf("%d proposals", count), func() bool { return len(proposalJobs()) == count })
	newest := proposalJobs()[0]
	for _, j := range proposalJobs() {
		if j.StartTime.After(newest.StartTime) {
			newest = j
		}
	}
	return newest
}

func (e *syncEnv) decided(j *Job, state string, reason ...string) proposalState {
	e.t.Helper()
	e.until("the proposal to be decided", func() bool { return proposalOf(j).State != "" })
	// The checkouts go after the decision is recorded.
	e.awaitTasks()
	p := proposalOf(j)
	if p.State != state {
		e.t.Fatalf("proposal %+v, want %s", p, state)
	}
	for _, want := range reason {
		if !strings.Contains(p.Reason.Text, want) {
			e.t.Fatalf("reason %q lacks %q", p.Reason, want)
		}
	}
	return p
}

// landsUnverified runs a job that lands without a check.
func (e *syncEnv) landsUnverified(prompt string) {
	e.t.Helper()
	if view := landView(e.t, e.lands(e.run(prompt))); view["verified"] != false {
		e.t.Fatalf("landing: %v", view)
	}
}

// unverified is landsUnverified that also waits for all the landing started.
func (e *syncEnv) unverified(prompt string) {
	e.t.Helper()
	e.landsUnverified(prompt)
	e.awaitTasks()
}

func privateFile(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(reposFile())
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func (e *syncEnv) entry() map[string]any {
	e.t.Helper()
	var entries map[string]map[string]any
	if err := json.Unmarshal([]byte(privateFile(e.t)), &entries); err != nil {
		e.t.Fatal(err)
	}
	return entries[e.repo]
}

func command(entry map[string]any, key string) string {
	commands, _ := entry[key].(map[string]any)
	text, _ := commands["linux"].(string)
	return text
}

func record(entry map[string]any) map[string]any {
	records, _ := entry["proposals"].(map[string]any)
	linux, _ := records["linux"].(map[string]any)
	return linux
}

// parentSession registers the session that launches, and returns what it was sent.
func (e *syncEnv) parentSession() (sent func() string) {
	e.t.Helper()
	old := globalAgents
	e.t.Setenv("SUPERVISOR_REGISTRY_TOKEN", testEnrollToken)
	registry, srv := newTestRegistry(e.t, testEnrollToken)
	globalAgents = registry
	e.t.Cleanup(func() { globalAgents = old })
	id, _ := registerTestAgent(e.t, srv, map[string]any{"machine": "hub-test", "session_id": "sess-parent"})
	return func() string {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		var texts []string
		for _, delivery := range registry.agents[id].Queue {
			texts = append(texts, delivery.Text)
		}
		return strings.Join(texts, "\n")
	}
}

func (e *syncEnv) runFor(prompt string) *Job {
	e.t.Helper()
	args := e.args(prompt)
	args["model"], args["parent_session_id"] = "anthropic/claude-haiku-5-5", "sess-parent"
	res, receipt := callTool(e.t, handleRun, args)
	if res.IsError {
		e.t.Fatalf("run: %v", receipt)
	}
	return e.job(receipt)
}

func TestProposedCommandsAreSavedOnceTheyPassAndTheUserIsTold(t *testing.T) {
	e := newProposeEnv(t)
	sent := e.parentSession()
	e.silent(map[string]any{"max_new_mb": 7})
	if err := os.Chmod(reposFile(), 0640); err != nil {
		t.Fatal(err)
	}
	e.proposes(proposedSetup, proposedCheck)
	tip := e.git("rev-parse", "main")
	job := e.runFor("[write new.txt]")
	if view := landView(t, e.lands(job)); view["verified"] != false {
		t.Fatalf("landing: %v", view)
	}
	proposal := e.proposed(1)
	e.decided(proposal, proposalSaved)

	proposal.mu.RLock()
	title, cost, limit, from, base, model, machine := proposal.Title, proposal.MaxCost, proposal.MaxTime, proposal.Sync.From, proposal.Sync.Base, proposal.ModelRequested, proposal.Machine
	proposal.mu.RUnlock()
	if !strings.HasPrefix(title, "Propose setup and check commands for ") || cost != "1" || limit != "30m" {
		t.Fatalf("title %q, cost %q, time %q", title, cost, limit)
	}
	if from != "commit" || base != tip || model != "anthropic/claude-haiku-5-5" || machine != job.Machine {
		t.Fatalf("from %s at %s (tip %s) with %s on %s", from, base, tip, model, machine)
	}
	_, listed := callTool(t, handleJobs, map[string]any{})
	if data, _ := json.Marshal(listed); !strings.Contains(string(data), `"title":"`+title+`"`) {
		t.Fatalf("jobs: %s", data)
	}

	entry := e.entry()
	if command(entry, "setup") != proposedSetup || command(entry, "check") != proposedCheck || entry["proposed"] != true || record(entry)["check"] != proposedCheck {
		t.Fatalf("entry: %v", entry)
	}
	if entry["enabled"] != true || entry["max_new_mb"] != float64(7) {
		t.Fatalf("the entry's own keys: %v", entry)
	}
	if !strings.Contains(privateFile(t), "&&") {
		t.Fatalf("the commands were escaped: %s", privateFile(t))
	}
	if info, err := os.Stat(reposFile()); err != nil || info.Mode().Perm() != 0640 {
		t.Fatalf("mode: %v %v", info.Mode(), err)
	}
	for _, want := range []string{"worked one out", proposedCheck, proposedSetup, reposFile(), e.repo} {
		if !strings.Contains(sent(), want) {
			t.Fatalf("the parent was sent %q, without %q", sent(), want)
		}
	}
	if warnings := fmt.Sprint(syncOf(t, e.final(job))["warnings"]); !strings.Contains(warnings, "worked one out") {
		t.Fatalf("warnings of the launching job: %s", warnings)
	}

	if refs := e.refs("refs/omp-supervisor/"+proposal.ID) + e.refs("refs/omp-supervisor/land-"+proposal.ID) + e.refs("refs/heads/supervisor/"+proposal.ID); refs != "" {
		t.Fatalf("the proposal left %s", refs)
	}
	if files := e.git("ls-tree", "--name-only", "main"); strings.Contains(files, "junk.txt") || strings.Contains(files, proposalFile) {
		t.Fatalf("main holds %s", files)
	}
	if _, err := os.Stat(e.hostCheckout(proposal.ID)); !os.IsNotExist(err) {
		t.Fatalf("its checkout stays: %v", err)
	}
	e.checkCheckoutGone(proposal)

	before := e.lines("checks")
	if view := landView(t, e.lands(e.run("[write two.txt]"))); view["verified"] != true || e.lines("checks") != before+1 {
		t.Fatalf("landing: %v, %d checks after %d", view, e.lines("checks"), before)
	}
	e.awaitTasks()
	if e.lines("proposals-asked") != 1 {
		t.Fatalf("%d proposals", e.lines("proposals-asked"))
	}
}

func TestOneProposalPerRepositoryAndNoLandingWaitsForIt(t *testing.T) {
	e := newProposeEnv(t)
	e.proposes("", "test ! -e broken", "exit 9")
	e.unverified("[write one.txt]")
	proposal := e.proposed(1)
	e.unverified("[write two.txt]")
	if status, _ := syncState(proposal); status != "running" || len(proposalJobs()) != 1 || e.lines("proposals-asked") != 1 {
		t.Fatalf("%s, %d proposals, %d asked", status, len(proposalJobs()), e.lines("proposals-asked"))
	}
}

func TestFailedProposalIsRememberedUntilSomethingChanges(t *testing.T) {
	e := newProposeEnv(t)
	e.proposes("", "test -e nothing-makes-this")
	file := privateFile(t)
	e.unverified("[write one.txt]")
	first := e.proposed(1)
	e.decided(first, proposalFailed, "failed with exit code 1")
	if privateFile(t) != file {
		t.Fatalf("the file changed: %s", privateFile(t))
	}
	if refs := e.refs("refs/heads/supervisor/" + first.ID); refs != "" {
		t.Fatalf("branch %s", refs)
	}
	e.unverified("[write two.txt]")
	if len(proposalJobs()) != 1 {
		t.Fatalf("%d proposals", len(proposalJobs()))
	}

	e.restart(first)
	e.unverified("[write three.txt]")
	if len(proposalJobs()) != 1 {
		t.Fatalf("after a restart, %d proposals", len(proposalJobs()))
	}

	e.silent(map[string]any{"needs": []string{"node"}})
	e.unverified("[write four.txt]")
	changed := e.proposed(2)
	e.decided(changed, proposalFailed)

	writeRepoFile(t, e.repo, committedConfigName, `{"max_new_mb": 50}`)
	commitAll(t, e.repo, "config")
	e.unverified("[write five.txt]")
	committed := e.proposed(3)
	e.decided(committed, proposalFailed)

	age := func(j *Job, by time.Duration) {
		j.mu.Lock()
		j.Sync.Proposal.At = j.Sync.Proposal.At.Add(-by)
		j.mu.Unlock()
	}
	for _, j := range proposalJobs() {
		age(j, 7*24*time.Hour-time.Hour)
	}
	e.unverified("[write six.txt]")
	if len(proposalJobs()) != 3 {
		t.Fatalf("before seven days, %d proposals", len(proposalJobs()))
	}
	for _, j := range proposalJobs() {
		age(j, 2*time.Hour)
	}
	e.unverified("[write seven.txt]")
	late := e.proposed(4)
	e.decided(late, proposalFailed)

	// What failed on one platform says nothing about another.
	for _, j := range proposalJobs() {
		j.mu.Lock()
		j.Sync.Proposal.Platform = "win32"
		j.mu.Unlock()
	}
	e.unverified("[write eight.txt]")
	e.decided(e.proposed(5), proposalFailed)
}

func TestProposalThatGivesNothingToSave(t *testing.T) {
	for name, c := range map[string]struct{ script, reason string }{
		"no file":            {"true", "wrote no " + proposalFile},
		"not the object":     {"echo tests > " + proposalFile, "not the JSON object"},
		"a check of nothing": {`echo '{"check": "true"}' > ` + proposalFile, "can only succeed"},
		"a masked check":     {`echo '{"check": "test -e x || true"}' > ` + proposalFile, "can only succeed"},
		"no check":           {`echo '{"setup": "make"}' > ` + proposalFile, "can only succeed"},
		"the setup fails":    {`echo '{"setup": "exit 3", "check": "test -e x"}' > ` + proposalFile, "setup of the check failed with exit code 3"},
		"too large":          {`head -c 20000 /dev/zero | tr '\0' ' ' > ` + proposalFile, "larger than"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			e.hostFile("propose.sh", c.script)
			file := privateFile(t)
			e.unverified("[write one.txt]")
			proposal := e.proposed(1)
			e.decided(proposal, proposalFailed, c.reason)
			if privateFile(t) != file {
				t.Fatalf("the file changed: %s", privateFile(t))
			}
			if refs := e.refs("refs/omp-supervisor/"+proposal.ID) + e.refs("refs/heads/supervisor/"+proposal.ID); refs != "" {
				t.Fatalf("the proposal left %s", refs)
			}
		})
	}
}

func TestProposedCheckThatCannotFailIsToldApart(t *testing.T) {
	for _, command := range []string{
		"true", ":", "exit 0", "echo ok", "echo a && true", "make test || true", "make test||:", "make test || exit 0;",
		"make test || echo failed", "true\necho done\n", "exit /b 0", "make test; true", "npm test; exit 0", "make; echo done", "make test\ntrue",
		"make test & exit /b 0", "make || echo x && true", "make || true && true", "@echo off\nrem nothing", "# tests\ntrue", "printf ok",
	} {
		if !cannotFail(command) {
			t.Errorf("accepted %q", command)
		}
	}
	for _, command := range []string{
		"go test ./...", "true && go test", "echo start && make", "echo x | grep y", "echo $(go test)",
		"set -e; go vet; echo ok", "go test || exit 1", "exit 1", "test ! -e broken", "npm run true", "echo x > out; diff out want",
		"make test || true\nmake lint",
		"set -e; make; true", "set -euo pipefail\nmake\necho ok", "make &&\ntrue", "make ||\nexit 1", "make\n# done", "a || make && true",
		"make test 2>&1", "make && exit 0",
	} {
		if cannotFail(command) {
			t.Errorf("refused %q", command)
		}
	}
}

func TestNoProposalWhereTheRepositorySaysHowToCheckOrNeverLands(t *testing.T) {
	for name, set := range map[string]func(e *syncEnv){
		"check set to none": func(e *syncEnv) { e.silent(map[string]any{"check": ""}) },
		"check for another platform": func(e *syncEnv) {
			e.silent(map[string]any{"check": map[string]any{"win32": "make"}})
		},
		"committed check": func(e *syncEnv) {
			writeRepoFile(e.t, e.repo, committedConfigName, `{"check": ""}`)
			commitAll(e.t, e.repo, "config")
		},
		"land is branch": func(e *syncEnv) { e.silent(map[string]any{"land": "branch"}) },
	} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			e.proposes("", "test ! -e broken")
			set(e)
			e.final(e.run("[write one.txt]"))
			e.awaitTasks()
			if len(proposalJobs()) != 0 {
				t.Fatalf("%d proposals", len(proposalJobs()))
			}
		})
	}
}

func TestProposalUsesAndKeepsTheUsersSetup(t *testing.T) {
	e := newProposeEnv(t)
	mine := `echo mine >> "$HOME/setups" && : > built`
	e.silent(map[string]any{"setup": mine})
	e.proposes("exit 3", proposedCheck)
	e.unverified("[write one.txt]")
	e.decided(e.proposed(1), proposalSaved)
	entry := e.entry()
	if entry["setup"] != mine || command(entry, "check") != proposedCheck || record(entry)["setup"] != nil {
		t.Fatalf("entry: %v", entry)
	}
}

func TestUsersEditWhileAProposalRunsWins(t *testing.T) {
	for name, keys := range map[string]map[string]any{
		"a check":   {"check": "make mine"},
		"a setup":   {"setup": "make deps"},
		"turned no": {"check": ""},
	} {
		t.Run("while the agent works, "+name, func(t *testing.T) {
			e := newProposeEnv(t)
			e.proposes("", `echo run >> "$HOME/checks"; test ! -e broken`, "exit 9")
			e.unverified("[write one.txt]")
			proposal := e.proposed(1)
			e.until("the agent's turn", func() bool { return e.lines("proposals-asked") == 1 })
			e.silent(keys)
			file := privateFile(t)
			e.release(proposal)
			e.decided(proposal, proposalDropped)
			if privateFile(t) != file || e.lines("checks") != 0 {
				t.Fatalf("file %s, %d checks", privateFile(t), e.lines("checks"))
			}
		})
	}
	t.Run("while the commands are checked", func(t *testing.T) {
		e := newProposeEnv(t)
		e.proposes("", heldCheck)
		e.unverified("[write one.txt]")
		proposal := e.proposed(1)
		e.waitFile("checking")
		e.silent(map[string]any{"check": "make mine"})
		file := privateFile(t)
		e.hostFile("go", "")
		e.decided(proposal, proposalDropped)
		if privateFile(t) != file {
			t.Fatalf("file %s", privateFile(t))
		}
	})
}

func TestProposalOfAHubThatRestarts(t *testing.T) {
	t.Run("while the commands are checked", func(t *testing.T) {
		e := newProposeEnv(t)
		e.proposes("", heldCheck)
		// The first hub's check never reaches the host.
		e.cut("exec", "hang")
		e.landsUnverified("[write one.txt]")
		proposal := e.proposed(1)
		e.until("the check", func() bool { return e.hung("exec") > 0 })
		old := e.hung("exec")
		e.uncut("exec")
		reloaded := e.restart(proposal)
		e.waitFile("checking")
		job := e.run("[write two.txt]")
		e.lands(job)
		if len(proposalJobs()) != 1 {
			t.Fatalf("%d proposals", len(proposalJobs()))
		}
		e.hostFile("go", "")
		e.until("the commands to be saved", func() bool { return proposalOf(reloaded).State == proposalSaved })
		if command(e.entry(), "check") != heldCheck || e.lines("proposals-asked") != 1 {
			t.Fatalf("entry %v, %d asked", e.entry(), e.lines("proposals-asked"))
		}
		killProcessGroup(old)
	})
	t.Run("before its agent ran", func(t *testing.T) {
		e := newProposeEnv(t)
		e.proposes("", "test ! -e broken")
		job := e.heldJob("[write one.txt]")
		e.cut("sync_receive", "hang")
		e.release(job)
		e.lands(job)
		proposal := e.proposed(1)
		e.until("the transfer", func() bool { return e.hung("sync_receive") > 0 })
		old := e.hung("sync_receive")
		e.uncut("sync_receive")
		reloaded := e.restart(proposal)
		e.until("the decision", func() bool { return proposalOf(reloaded).State == proposalDropped })
		killProcessGroup(old)
		e.unverified("[write two.txt]")
		e.decided(e.proposed(2), proposalSaved)
	})
}

func TestCleanerRemovesAProposalsCheckoutWithoutBringingItsWorkBack(t *testing.T) {
	e := newProposeEnv(t)
	e.proposes("", "test ! -e broken")
	// Refused, so no removal has begun.
	e.cut("sync_remove", `{"type":"error","op":"sync_remove","code":"busy","message":"the checkout is busy"}`)
	e.unverified("[write one.txt]")
	proposal := e.proposed(1)
	e.decided(proposal, proposalSaved)
	e.uncut("sync_remove")
	globalStore.cleanCheckouts()
	if _, err := os.Stat(e.hostCheckout(proposal.ID)); !os.IsNotExist(err) {
		t.Fatalf("its checkout stays: %v, %s", err, keptReason(proposal))
	}
	if refs := e.refs("refs/omp-supervisor/"+proposal.ID) + e.refs("refs/heads/supervisor/"+proposal.ID); refs != "" {
		t.Fatalf("its work came back: %s", refs)
	}
}

// breaks commits a broken file to the branch while the job works, then lets the job end.
func (e *syncEnv) breaks(job *Job) {
	e.t.Helper()
	e.held(job, 1)
	writeRepoFile(e.t, e.repo, "broken", "x\n")
	commitAll(e.t, e.repo, "broken")
	e.release(job)
}

func proposedEntry(setup, check string, record map[string]any) map[string]any {
	keys := map[string]any{"check": map[string]any{"linux": check}, "proposed": true, "proposals": map[string]any{"linux": record}}
	if setup != "" {
		keys["setup"] = map[string]any{"linux": setup}
	}
	return keys
}

func TestSavedProposalThatFailsOnUnchangedCodeIsNotTrusted(t *testing.T) {
	const setup, check = `echo set >> "$HOME/setups"`, `echo run >> "$HOME/checks"; test ! -e broken`
	for name, c := range map[string]struct{ setup, check string }{
		"the check": {setup, check},
		"the setup": {setup + `; test ! -e broken`, `echo run >> "$HOME/checks"`},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			sent := e.parentSession()
			e.silent(proposedEntry(c.setup, c.check, map[string]any{"setup": c.setup, "check": c.check}))
			job := e.runFor("[write one.txt] [hold]")
			e.breaks(job)
			result := e.lands(job)
			if landView(t, result)["verified"] != false || !strings.Contains(e.git("log", "-1", "--format=%B", "main"), "Checks: none (unverified)") {
				t.Fatalf("result: %v", result)
			}
			entry := e.entry()
			if record(entry)["trusted"] != false || command(entry, "check") != c.check || command(entry, "setup") != c.setup {
				t.Fatalf("entry: %v", entry)
			}
			for _, told := range []string{sent(), fmt.Sprint(syncOf(t, result)["warnings"])} {
				if !strings.Contains(told, "no longer trusted") || !strings.Contains(told, reposFile()) {
					t.Fatalf("the user was told %q", told)
				}
			}
			e.awaitTasks()
			setups, checks := e.lines("setups"), e.lines("checks")
			e.unverified("[write two.txt]")
			if e.lines("setups") != setups || e.lines("checks") != checks || len(proposalJobs()) != 0 {
				t.Fatalf("setups %d->%d, checks %d->%d, %d proposals", setups, e.lines("setups"), checks, e.lines("checks"), len(proposalJobs()))
			}
		})
	}
}

func TestCommandTheUserWroteIsNeverMarkedAsAProposalIs(t *testing.T) {
	const check = `test ! -e broken`
	for name, keys := range map[string]map[string]any{
		"written":                  {"check": check},
		"edited":                   proposedEntry("", check, map[string]any{"check": "test ! -e other"}),
		"beside a proposed setup":  proposedEntry(`: > built`, check, map[string]any{"setup": `: > built`}),
		"setup beside a proposal":  proposedEntry(`test ! -e broken`, "true && test -d .", map[string]any{"check": "true && test -d ."}),
		"proposed for another one": {"check": check, "proposals": map[string]any{"win32": map[string]any{"check": check}}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			e.silent(keys)
			file := privateFile(t)
			job := e.heldJob("[write one.txt]")
			e.breaks(job)
			e.waits(job, "fails without the job's change too")
			if privateFile(t) != file {
				t.Fatalf("the file changed: %s", privateFile(t))
			}
		})
	}
}

func TestMarkOfAnEditedProposalIsIgnored(t *testing.T) {
	e := newProposeEnv(t)
	e.silent(proposedEntry("", `echo run >> "$HOME/checks"; test -e one.txt`, map[string]any{"check": "test -e old", "trusted": false}))
	if view := landView(t, e.lands(e.run("[write one.txt]"))); view["verified"] != true || e.lines("checks") != 1 {
		t.Fatalf("landing: %v, %d checks", view, e.lines("checks"))
	}
}

func TestProposalsKeysAreThePrivateFilesAlone(t *testing.T) {
	for _, committed := range []string{`{"proposed": true}`, `{"proposals": {}}`} {
		if _, err := parseConfigKeys([]byte(committed), "committed", true); err == nil {
			t.Errorf("accepted %s", committed)
		}
	}
}

func TestRepoConfigIsRewrittenUnderTheLockThePluginTakes(t *testing.T) {
	e := newLandEnv(t)
	other := filepath.Join(t.TempDir(), "other")
	folder := filepath.Dir(reposFile())
	real := filepath.Join(folder, "real.json")
	data, _ := json.Marshal(map[string]any{e.repo: map[string]any{"enabled": true}, other: map[string]any{"enabled": false, "setup": "a && b"}})
	if err := os.WriteFile(real, data, 0604); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(real, 0604); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(folder, "linked.json")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_REPOS_FILE", link)
	edit := func() error {
		_, err := editRepoEntry(filepath.Join(e.repo, ".git"), func(_ *configKeys, entry map[string]json.RawMessage) (bool, error) {
			return true, setEntryKey(entry, "check", "make")
		})
		return err
	}

	if err := os.WriteFile(link+".lock", nil, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- edit() }()
	select {
	case err := <-done:
		t.Fatalf("written while the lock was held: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := os.Remove(link + ".lock"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if target, err := os.Readlink(link); err != nil || target != real {
		t.Fatalf("the link: %q %v", target, err)
	}
	info, err := os.Stat(real)
	if err != nil || info.Mode().Perm() != 0604 {
		t.Fatalf("mode: %v %v", info, err)
	}
	var entries map[string]map[string]any
	written, _ := os.ReadFile(real)
	if err := json.Unmarshal(written, &entries); err != nil {
		t.Fatal(err)
	}
	if entries[e.repo]["check"] != "make" || entries[e.repo]["enabled"] != true || entries[other]["setup"] != "a && b" {
		t.Fatalf("written: %s", written)
	}

	// A killed writer's lock is taken over.
	if err := os.WriteFile(link+".lock", nil, 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(link+".lock", old, old); err != nil {
		t.Fatal(err)
	}
	if err := edit(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(link + ".lock"); !os.IsNotExist(err) {
		t.Fatalf("the lock stays: %v", err)
	}
}

func TestProposalThatCouldNotBeTriedIsNotRemembered(t *testing.T) {
	for name, c := range map[string]struct {
		keys   map[string]any
		script string
		// meanwhile runs while the proposal's agent holds its turn.
		meanwhile func(e *syncEnv, proposal *Job)
		reason    string
	}{
		"the provider failed": {nil, "exit 7", nil, "ended as error"},
		"the job was canceled": {nil, "exit 9", func(e *syncEnv, proposal *Job) {
			e.until("the agent's turn", func() bool { return e.lines("proposals-asked") == 1 })
			globalStore.cancelSyncJob(proposal)
		}, "ended as canceled"},
		"the check could not be run": {nil, "exit 9", func(e *syncEnv, proposal *Job) {
			e.until("the agent's turn", func() bool { return e.lines("proposals-asked") == 1 })
			e.cut("exec", `{"type":"error","op":"exec","code":"exec_failed","message":"no shell","final":true}`)
			e.release(proposal)
		}, "could not run"},
		"the user's own setup failed": {
			// Fails once, in the hub's own run.
			map[string]any{"setup": `echo >> "$HOME/setups"; test $(wc -l < "$HOME/setups") -ne 3`}, "", nil,
			"setup of the check failed",
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			if c.keys != nil {
				e.silent(c.keys)
			}
			e.proposes("", "test ! -e broken", c.script)
			file := privateFile(t)
			e.landsUnverified("[write one.txt]")
			proposal := e.proposed(1)
			if c.meanwhile != nil {
				c.meanwhile(e, proposal)
			}
			e.decided(proposal, proposalDropped, c.reason)
			e.uncut("exec")
			if privateFile(t) != file {
				t.Fatalf("the file changed: %s", privateFile(t))
			}
			// The next landing tries again.
			e.proposes("", "test ! -e broken")
			e.unverified("[write two.txt]")
			e.decided(e.proposed(2), proposalSaved)
		})
	}
}

func TestProposalRunsUnderTheCallersToolLimit(t *testing.T) {
	for name, c := range map[string]struct {
		tools    []any
		proposes bool
	}{
		"may run commands": {[]any{"read", "bash"}, true},
		"may only read":    {[]any{"read", "grep"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			e.proposes("", "test ! -e broken")
			args := e.args("[write one.txt]")
			args["tools"] = c.tools
			res, receipt := callTool(t, handleRun, args)
			if res.IsError {
				t.Fatalf("run: %v", receipt)
			}
			e.lands(e.job(receipt))
			e.awaitTasks()
			if !c.proposes {
				if n := len(proposalJobs()); n != 0 {
					t.Fatalf("%d proposals", n)
				}
				return
			}
			proposal := e.proposed(1)
			e.decided(proposal, proposalSaved)
			proposal.mu.RLock()
			defer proposal.mu.RUnlock()
			if got := strings.Join(proposal.Tools, ","); got != "read,bash" {
				t.Fatalf("tools %q", got)
			}
		})
	}
}

// keptProposal is a decided proposal whose checkout the host still holds.
func (e *syncEnv) keptProposal() *Job {
	e.t.Helper()
	e.proposes("", "test ! -e broken")
	e.cut("sync_remove", `{"type":"error","op":"sync_remove","code":"busy","message":"the checkout is busy"}`)
	e.unverified("[write one.txt]")
	proposal := e.proposed(1)
	e.decided(proposal, proposalSaved)
	e.uncut("sync_remove")
	return proposal
}

func TestProposalJobCannotBeContinued(t *testing.T) {
	e := newProposeEnv(t)
	proposal := e.keptProposal()
	res, out := callTool(t, handleSteer, map[string]any{"job_id": proposal.ID, "text": "also add a linter"})
	if !res.IsError || !strings.Contains(fmt.Sprint(out), "cannot be continued") {
		t.Fatalf("steer: %v", out)
	}
}

func TestCleanerStopsWhatAProposalLeftRunning(t *testing.T) {
	e := newProposeEnv(t)
	proposal := e.keptProposal()
	listed, _ := json.Marshal(map[string]any{"type": "sync_list", "checkouts": []map[string]any{{"job_id": proposal.ID, "running": true}}})
	if err := os.WriteFile(filepath.Join(e.host.Dir, "say-sync_list"), listed, 0600); err != nil {
		t.Fatal(err)
	}
	stops := e.ops("job_stop")
	globalStore.cleanCheckouts()
	if _, err := os.Stat(e.hostCheckout(proposal.ID)); !os.IsNotExist(err) || e.ops("job_stop") == stops {
		t.Fatalf("its checkout stays: %v, %s, %d stops", err, keptReason(proposal), e.ops("job_stop")-stops)
	}
}

func TestRepoConfigTheHubWouldRefuseIsNotWritten(t *testing.T) {
	e := newLandEnv(t)
	file := privateFile(t)
	_, err := editRepoEntry(filepath.Join(e.repo, ".git"), func(_ *configKeys, entry map[string]json.RawMessage) (bool, error) {
		return true, setEntryKey(entry, "check", map[string]string{"": "make"})
	})
	if err == nil || !strings.Contains(err.Error(), "unknown platform") || privateFile(t) != file {
		t.Fatalf("%v, file %s", err, privateFile(t))
	}
}

func TestRepoConfigStaleLockIsNotTakenWhileAnotherTakesIt(t *testing.T) {
	e := newLandEnv(t)
	lock := reposFile() + ".lock"
	old := time.Now().Add(-time.Minute)
	for _, path := range []string{lock, lock + ".break"} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chtimes(lock, old, old); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := editRepoEntry(filepath.Join(e.repo, ".git"), func(*configKeys, map[string]json.RawMessage) (bool, error) { return false, nil })
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the lock was taken beside another breaker: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := os.Remove(lock + ".break"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRepoConfigInAReadOnlyFolderIsNotCalledLocked(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes a read-only folder")
	}
	e := newLandEnv(t)
	folder := filepath.Dir(reposFile())
	if err := os.Chmod(folder, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(folder, 0700) })
	started := time.Now()
	_, err := editRepoEntry(filepath.Join(e.repo, ".git"), func(*configKeys, map[string]json.RawMessage) (bool, error) { return false, nil })
	if !errors.Is(err, os.ErrPermission) || strings.Contains(err.Error(), "is held") || time.Since(started) > reposLockWait/2 {
		t.Fatalf("after %s: %v", time.Since(started), err)
	}
}

func TestTheUsersCheckRunsWithoutAProposedSetupThatIsDistrusted(t *testing.T) {
	const setup, check = `test ! -e broken`, `echo run >> "$HOME/checks"`
	for name, marked := range map[string]bool{"it fails on the branch": false, "it was marked while the job worked": true} {
		t.Run(name, func(t *testing.T) {
			e := newProposeEnv(t)
			e.silent(proposedEntry(setup, check, map[string]any{"setup": setup}))
			job := e.runFor("[write one.txt] [hold]")
			e.held(job, 1)
			if marked {
				e.silent(proposedEntry(setup, check, map[string]any{"setup": setup, "trusted": false}))
			}
			writeRepoFile(t, e.repo, "broken", "x\n")
			commitAll(t, e.repo, "broken")
			e.release(job)
			result := e.lands(job)
			if landView(t, result)["verified"] != true || e.lines("checks") == 0 {
				t.Fatalf("result: %v, %d checks", result, e.lines("checks"))
			}
		})
	}
}
