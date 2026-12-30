package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fastOverlaps(t *testing.T) {
	old := teamOverlapEvery
	teamOverlapEvery = 30 * time.Millisecond
	// Registered first, so it runs after the watch is gone.
	t.Cleanup(func() { teamOverlapEvery = old })
}

// notices are the hub's messages to the named job that hold the text.
func (e teamEnv) notices(name, holding string) []string {
	var out []string
	for _, message := range e.received(name) {
		if strings.Contains(message, "Supervisor hub") && strings.Contains(message, holding) {
			out = append(out, message)
		}
	}
	return out
}

func (e teamEnv) rounds(n int) {
	e.t.Helper()
	before := e.ops("changed_files")
	e.until("more comparisons", func() bool { return e.ops("changed_files") >= before+n })
}

func TestTeamWarnsBothJobsAboutAFileOnceAndOnlyForIt(t *testing.T) {
	fastOverlaps(t)
	e := newTeamEnv(t)
	one := e.startWith("one", "[write shared.txt] [write one.txt]", nil)
	two := e.startWith("two", "[write shared.txt] [write two.txt]", nil)
	e.until("both notices", func() bool { return len(e.notices("one", "shared.txt")) > 0 && len(e.notices("two", "shared.txt")) > 0 })
	e.rounds(6)
	for name, other := range map[string]*Job{"one": two, "two": one} {
		got := e.notices(name, "shared.txt")
		if len(got) != 1 || !strings.Contains(got[0], other.ID) || strings.Contains(got[0], "one.txt") || strings.Contains(got[0], "two.txt") {
			t.Errorf("%s was told %q", name, got)
		}
	}
	for _, entry := range e.records("frames.jsonl") {
		command := entry["command"].(map[string]any)
		if behavior, ok := command["streamingBehavior"]; ok && behavior != "followUp" {
			t.Errorf("a notice interrupts: %v", command)
		}
	}
}

func TestTeamWarnsJobsOfAnotherSessionAndNamesTheSessions(t *testing.T) {
	fastOverlaps(t)
	e := newTeamEnv(t)
	parent := e.parent("aside")
	if _, _, err := globalAgents.register(registration{Name: "second window", SessionID: "root-session-2", Machine: "hub-test"}, "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	one := e.startWith("one", "[write shared.txt]", nil)
	other := e.startWith("other", "[write shared.txt]", map[string]any{"root_session_id": "root-session-2", "parent_session_id": "root-session-2"})
	e.until("both notices", func() bool {
		return len(e.notices("one", "shared.txt")) == 1 && len(e.notices("other", "shared.txt")) == 1
	})
	got := e.notices("one", "shared.txt")[0]
	if !strings.Contains(got, `job `+other.ID+` ("other")`) || !strings.Contains(got, `session "second window"`) {
		t.Errorf("one was told %q", got)
	}
	if text, failed := e.call("one", map[string]any{"op": "send", "to": other.ID, "message": "hi"}); !failed {
		t.Errorf("a job of another session was messaged: %s", text)
	}
	if err := os.WriteFile(filepath.Join(e.repo, "shared.txt"), []byte("the user's\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e.until("the folder's notice", func() bool { return len(e.notices("one", "uncommitted")) == 1 })
	if got := e.notices("one", "uncommitted")[0]; !strings.Contains(got, `session "parent"`) {
		t.Errorf("one was told %q", got)
	}
	var told []*Delivery
	e.until("the session's notice", func() bool {
		told = append(told, globalAgents.claimQueue(parent)...)
		return len(told) == 1
	})
	if !strings.Contains(told[0].Text, one.ID) {
		t.Errorf("the session was told %q", told[0].Text)
	}
}

func TestTeamComparesEachJobWithTheWorktreeItCameFrom(t *testing.T) {
	fastOverlaps(t)
	e := newTeamEnv(t)
	tree := filepath.Join(t.TempDir(), "tree")
	syncRepoGit(t, e.repo, "worktree", "add", "-q", "-b", "side", tree)
	e.startWith("one", "[write shared.txt]", nil)
	e.startWith("two", "[write shared.txt]", map[string]any{"cwd": tree})
	if err := os.WriteFile(filepath.Join(tree, "shared.txt"), []byte("the user's\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e.until("the notice", func() bool { return len(e.notices("two", "uncommitted")) == 1 })
	e.rounds(4)
	if got := e.notices("one", "uncommitted"); len(got) != 0 {
		t.Errorf("a job from another worktree was told %q", got)
	}
}

func TestTeamCountsTheUsersOwnEditsInTheFolder(t *testing.T) {
	fastOverlaps(t)
	e := newTeamEnv(t)
	parent := e.parent("aside")
	// Edited before the snapshot and not since: the jobs already have it.
	old := filepath.Join(e.repo, "before.txt")
	if err := os.WriteFile(old, []byte("before\n"), 0600); err != nil {
		t.Fatal(err)
	}
	one := e.startWith("one", "[write mine.txt] [write before.txt]", nil)
	e.startWith("two", "[write other.txt]", nil)
	if err := os.WriteFile(filepath.Join(e.repo, "mine.txt"), []byte("the user's\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e.until("the job's notice", func() bool { return len(e.notices("one", "mine.txt")) > 0 })
	var told []*Delivery
	e.until("the session's notice", func() bool {
		told = append(told, globalAgents.claimQueue(parent)...)
		return len(told) > 0
	})
	e.rounds(6)
	told = append(told, globalAgents.claimQueue(parent)...)
	if len(told) != 1 || told[0].Mode != "aside" || !strings.Contains(told[0].Text, one.ID) || !strings.Contains(told[0].Text, "mine.txt") || strings.Contains(told[0].Text, "before.txt") {
		t.Fatalf("the session was told %+v", told)
	}
	if got := e.notices("one", "mine.txt"); len(got) != 1 || strings.Contains(got[0], "before.txt") {
		t.Errorf("the job was told %q", got)
	}
	if got := e.notices("two", "mine.txt"); len(got) != 0 {
		t.Errorf("a job that does not change the file was told %q", got)
	}
}

func TestTeamComparesNothingForOneJobOrJobsThatDoNotShare(t *testing.T) {
	fastOverlaps(t)
	e := newTeamEnv(t)
	e.startWith("one", "[write shared.txt]", nil)
	time.Sleep(300 * time.Millisecond)
	if n := e.ops("changed_files"); n != 0 {
		t.Fatalf("the hosts were asked %d times", n)
	}
	two := e.startWith("two", "[write shared.txt]", nil)
	e.until("the notice", func() bool { return len(e.notices("two", "shared.txt")) == 1 })
	e.flag("end-two")
	e.final(two)
	time.Sleep(100 * time.Millisecond)
	before := e.ops("changed_files")
	time.Sleep(300 * time.Millisecond)
	if after := e.ops("changed_files"); after != before {
		t.Fatalf("one job left and the hosts are still asked: %d then %d", before, after)
	}
}

func TestTeamAsksALauncherOnlyForWhatItKnows(t *testing.T) {
	fastOverlaps(t)
	e := newTeamEnv(t)
	launcher, err := os.ReadFile(filepath.Join("client", "omp-rpc-host.mjs"))
	if err != nil {
		t.Fatal(err)
	}
	// A launcher that does not know the op would take the request for a launch.
	feature := []byte(`, "changed_files"]`)
	if !bytes.Contains(launcher, feature) {
		t.Fatal("the launcher's hello no longer lists the changed_files feature")
	}
	old := filepath.Join(t.TempDir(), "omp-rpc-host.mjs")
	if err := os.WriteFile(old, bytes.Replace(launcher, feature, []byte("]"), 1), 0700); err != nil {
		t.Fatal(err)
	}
	onHost(t, e.syncEnv, `'[^']*/omp-rpc-host\.mjs'`, shellQuote(old))
	e.startWith("one", "[write shared.txt]", nil)
	e.startWith("two", "[write shared.txt]", nil)
	time.Sleep(500 * time.Millisecond)
	if n := e.ops("changed_files"); n != 0 {
		t.Fatalf("an old launcher was asked %d times", n)
	}
}

func TestTeamLeavesTheFolderAloneWhileAJobLands(t *testing.T) {
	old := teamOverlapEvery
	teamOverlapEvery = time.Hour
	t.Cleanup(func() { teamOverlapEvery = old })
	e := newTeamEnv(t)
	parent := e.parent("aside")
	one := e.startWith("one", "[write mine.txt]", nil)
	e.startWith("two", "[write other.txt]", nil)
	// A third job is really landing: its check is held.
	gate := filepath.Join(e.host.Home, "check-done")
	entry, _ := json.Marshal(map[string]any{e.repo: map[string]any{"enabled": true, "secret_scan": false,
		"check": "while [ ! -e " + gate + " ]; do sleep 0.02; done"}})
	if err := os.WriteFile(os.Getenv("SUPERVISOR_REPOS_FILE"), entry, 0600); err != nil {
		t.Fatal(err)
	}
	third := e.startWith("third", "[write land.txt]", nil)
	e.flag("end-third")
	e.until("the landing", func() bool { _, phase := syncState(third); return phase == syncLanding })
	if err := os.WriteFile(filepath.Join(e.repo, "mine.txt"), []byte("moved by the hub\n"), 0600); err != nil {
		t.Fatal(err)
	}
	globalStore.teamHub().checkOverlaps(context.Background())
	if got := globalAgents.claimQueue(parent); len(got) != 0 {
		t.Fatalf("warned about files in motion: %+v", got[0].Text)
	}
	e.flag("check-done")
	e.final(third)
	globalStore.teamHub().checkOverlaps(context.Background())
	if got := globalAgents.claimQueue(parent); len(got) != 1 || !strings.Contains(got[0].Text, one.ID) {
		t.Fatalf("after the landing the session was told %d times", len(got))
	}
}

func TestTeamGroupsAreJobsOfOneRepositoryAndCaller(t *testing.T) {
	job := func(id, repo, status, caller, root string) *Job {
		return &Job{ID: id, Status: status, Caller: caller, RootSessionID: root, Sync: &jobSync{CommonDir: repo}}
	}
	store := &JobStore{jobs: map[string]*Job{
		"a": job("a", "/r1", "running", "", "s1"), "b": job("b", "/r2", "running", "", "s1"),
		"c": job("c", "/r1", "done", "", "s1"), "other caller": job("e", "/r1", "running", "bot", "s1"),
	}}
	if groups := store.teamGroups(); len(groups) != 0 {
		t.Fatalf("groups = %v", groups)
	}
	store.jobs["d"] = job("d", "/r2", "running", "", "s2")
	if groups := store.teamGroups(); len(groups) != 1 {
		t.Fatalf("groups = %v", groups)
	}
}
