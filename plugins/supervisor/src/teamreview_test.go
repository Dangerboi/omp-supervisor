package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTeamMessageAnswerNeverReplacesTheReport(t *testing.T) {
	for _, from := range []string{"sibling", "parent"} {
		t.Run(from, func(t *testing.T) {
			e := newTeamEnv(t)
			e.start("one", nil)
			two := e.start("two", nil)
			e.flag("reply-two")
			if from == "sibling" {
				if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": "fyi"}); failed {
					t.Fatal(text)
				}
			} else {
				e.steer(two, "one more thing")
			}
			report, _ := e.final(two)["report"].(string)
			switch {
			case from == "parent" && report != "Noted.":
				t.Fatalf("a prompt of the parent did not give the report: %q", report)
			case from == "sibling" && (!strings.HasPrefix(report, "task report of two\n\n"+teamAsideLine) || !strings.HasSuffix(report, "Noted.")):
				t.Fatalf("report = %q", report)
			}
		})
	}
}

func TestTeamMailIsBoundedAndOnlyCountedOutsideTheResult(t *testing.T) {
	e := newTeamEnv(t)
	one := e.start("one", nil)
	big := strings.Repeat("x", 20000)
	if text, failed := e.call("one", map[string]any{"op": "send", "to": "parent", "message": big}); failed {
		t.Fatal(text)
	}
	if text, failed := e.call("one", map[string]any{"op": "send", "to": "parent", "message": big}); !failed || !strings.Contains(text, "32768 bytes") {
		t.Fatalf("%.200q %v", text, failed)
	}
	_, status := callTool(t, handleStatus, map[string]any{"job_id": one.ID})
	view := status["sync"].(map[string]any)
	if view["messages"] != nil || view["message_count"] != 2.0 {
		t.Fatalf("status shows %.200v", view)
	}
	_, result := callTool(t, handleResult, map[string]any{"job_id": one.ID})
	messages := result["sync"].(map[string]any)["messages"].([]any)
	if len(messages) != 2 || !strings.Contains(messages[1].(string), "1 more") {
		t.Fatalf("result shows %d messages, last %.200v", len(messages), messages[len(messages)-1])
	}
}

func TestTeamMailThatCouldNotBeSavedIsNotKept(t *testing.T) {
	e := newTeamEnv(t)
	one := e.start("one", nil)
	persistJobHook = func(j *Job) error {
		if j.ID == one.ID {
			return errors.New("disk full")
		}
		return nil
	}
	t.Cleanup(func() { persistJobHook = nil })
	text, failed := e.call("one", map[string]any{"op": "send", "to": "parent", "message": "once"})
	persistJobHook = nil
	if !failed || !strings.Contains(text, "disk full") {
		t.Fatalf("%q %v", text, failed)
	}
	if text, failed := e.call("one", map[string]any{"op": "send", "to": "parent", "message": "once"}); failed {
		t.Fatal(text)
	}
	one.mu.RLock()
	defer one.mu.RUnlock()
	if len(one.Sync.Mail) != 1 {
		t.Fatalf("kept %d times", len(one.Sync.Mail))
	}
}

func TestTeamFullSizeMessageReachesARegisteredParent(t *testing.T) {
	e := newTeamEnv(t)
	parent := e.parent("aside", "peer_reply_v1")
	e.start("one", nil)
	message := strings.Repeat("x\n", maxDeliveryTextBytes/2)
	text, failed := e.call("one", map[string]any{"op": "send", "to": "parent", "message": message})
	if failed || !strings.Contains(text, "sent to the parent session") {
		t.Fatalf("%q %v", text, failed)
	}
	if queued := globalAgents.claimQueue(parent); len(queued) != 1 {
		t.Fatalf("queued = %d", len(queued))
	}
	for range maxQueuedDeliveries {
		if _, err := globalAgents.enqueue(parent.ID, "filler", "steer", "", nil); err != nil {
			t.Fatal(err)
		}
	}
	text, _ = e.call("one", map[string]any{"op": "send", "to": "parent", "message": "full queue"})
	if strings.Contains(text, "not registered") || !strings.Contains(text, "queued prompts") {
		t.Fatalf("the reason given is %q", text)
	}
}

func TestTeamAsksOnlyJobsThatCanAnswer(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	e.start("plain", map[string]any{"sync": nil})
	e.flag("no-host-tools")
	e.start("old", nil)
	list, _ := e.call("one", map[string]any{"op": "list"})
	for _, name := range []string{"plain", "old"} {
		for _, line := range strings.Split(list, "\n") {
			if strings.Contains(line, `"`+name+`"`) && !strings.Contains(line, "cannot be asked") {
				t.Errorf("list says %q", line)
			}
		}
		text, failed := e.call("one", map[string]any{"op": "ask", "to": name, "message": "?", "wait_seconds": 1})
		if !failed || !strings.Contains(text, "no team tool") {
			t.Errorf("ask %s = %q %v", name, text, failed)
		}
	}
}

func TestTeamQuestionToAJobThatTurnsOutToHaveNoToolIsSettled(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	two, release := e.gatedSetup("two")
	e.flag("no-host-tools")
	asked := e.begin("one", map[string]any{"op": "ask", "to": "two", "message": "?", "wait_seconds": 60})
	e.until("the question", func() bool {
		h := globalStore.teamHub()
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.waitingLocked(two.ID) == 1
	})
	release()
	if text, _ := e.answer(asked); !strings.Contains(text, "no team tool") {
		t.Fatalf("answer = %q", text)
	}
}

func TestTeamQuestionIsSettledAfterItsAskerStoppedWaiting(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	two := e.start("two", nil)
	old := teamSecond
	teamSecond = 5 * time.Millisecond
	t.Cleanup(func() { teamSecond = old })
	asked := e.begin("one", map[string]any{"op": "ask", "to": "two", "message": "?", "wait_seconds": 200})
	e.questionSentTo("two")
	e.cut("sync_collect", "gone")
	e.flag("end-two")
	e.until("the collection", func() bool { _, phase := syncState(two); return phase == syncCollecting })
	if text, _ := e.answer(asked); !strings.Contains(text, "No answer within") {
		t.Fatalf("answer = %q", text)
	}
	e.uncut("sync_collect")
	e.final(two)
	e.until("the notice", func() bool {
		got := e.received("one")
		return len(got) == 1 && strings.Contains(got[0], "finished without answering") && strings.Contains(got[0], "status: done")
	})
}

func TestTeamSlowAcknowledgementDoesNotSendAgain(t *testing.T) {
	old := teamAckTimeout
	teamAckTimeout = 100 * time.Millisecond
	t.Cleanup(func() { teamAckTimeout = old })
	e := newTeamEnv(t)
	e.start("one", nil)
	e.start("two", nil)
	e.flag("slow-two")
	for n, message := range []string{"first", "second"} {
		if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": message}); failed {
			t.Fatal(text)
		}
		e.until("the send", func() bool { return len(e.received("two")) > n })
		time.Sleep(200 * time.Millisecond)
	}
	if err := os.Remove(filepath.Join(e.host.Home, "slow-two")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	got := e.received("two")
	if len(got) != 2 || !strings.HasSuffix(got[0], "> first") || !strings.HasSuffix(got[1], "> second") {
		t.Fatalf("delivered = %q", got)
	}
}

func TestTeamRepairKeepsLimitsAndWarnings(t *testing.T) {
	t.Setenv("SUPERVISOR_TEAM_LIMIT", "1/1")
	fastOverlaps(t)
	e := newTeamEnv(t)
	e.startWith("one", "[write shared.txt]", nil)
	// The check fails once, on the job's work only, so the job is repaired.
	seen, fail := filepath.Join(e.host.Home, "check-seen"), filepath.Join(e.host.Home, "check-fail")
	entry, _ := json.Marshal(map[string]any{e.repo: map[string]any{"enabled": true, "secret_scan": false,
		"check": "if [ -e land.txt ] && [ ! -e " + seen + " ]; then while [ ! -e " + fail + " ]; do sleep 0.02; done; touch " + seen + "; exit 1; fi"}})
	if err := os.WriteFile(os.Getenv("SUPERVISOR_REPOS_FILE"), entry, 0600); err != nil {
		t.Fatal(err)
	}
	two := e.startWith("two", "[write shared.txt] [write land.txt]", nil)
	e.until("the notice", func() bool { return len(e.notices("two", "shared.txt")) == 1 })
	if text, failed := e.call("two", map[string]any{"op": "send", "to": "one", "message": "m"}); failed {
		t.Fatal(text)
	}
	e.flag("end-two")
	e.until("the landing", func() bool { _, phase := syncState(two); return phase == syncLanding })
	if err := os.Remove(filepath.Join(e.host.Home, "end-two")); err != nil {
		t.Fatal(err)
	}
	e.flag("check-fail")
	e.until("the repair", func() bool { return e.started("two") == 2 && two.teamReachable() })
	text, failed := e.call("two", map[string]any{"op": "send", "to": "one", "message": "m"})
	if !failed || !strings.Contains(text, "free again at ") {
		t.Errorf("the limit was forgotten: %q %v", text, failed)
	}
	e.rounds(6)
	if got := e.notices("two", "shared.txt"); len(got) != 1 {
		t.Errorf("warned %d times about one file", len(got))
	}
}

func TestTeamNoticeThatDidNotFitIsNotCountedAsGiven(t *testing.T) {
	t.Setenv("SUPERVISOR_TEAM_LIMIT", "100/10")
	old := teamOverlapEvery
	teamOverlapEvery = time.Hour
	t.Cleanup(func() { teamOverlapEvery = old })
	e := newTeamEnv(t)
	e.startWith("one", "[write shared.txt]", nil)
	two := e.startWith("two", "[write shared.txt]", nil)
	// omp has them queued and has not taken them up.
	e.flag("swallow-two")
	for range teamKeptPerReceiver {
		if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": "m"}); failed {
			t.Fatal(text)
		}
	}
	e.until("the sends", func() bool { return len(e.received("two")) == teamKeptPerReceiver })
	h := globalStore.teamHub()
	h.checkOverlaps(context.Background())
	_ = os.Remove(filepath.Join(e.host.Home, "swallow-two"))
	e.drop(two)
	e.until("the messages to be read", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.waitingLocked(two.ID) == 0 && two.teamReachable()
	})
	h.checkOverlaps(context.Background())
	e.until("the notice", func() bool { return len(e.notices("two", "shared.txt")) == 1 })
}

func TestTeamSavesNothingWhenThereIsNoNews(t *testing.T) {
	old := teamOverlapEvery
	teamOverlapEvery = time.Hour
	t.Cleanup(func() { teamOverlapEvery = old })
	e := newTeamEnv(t)
	e.startWith("one", "[write shared.txt]", nil)
	e.startWith("two", "[write shared.txt]", nil)
	h := globalStore.teamHub()
	h.checkOverlaps(context.Background())
	e.until("the notices to be read", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.st.Messages) == 0 && len(e.notices("one", "shared.txt")) == 1
	})
	before, err := os.Stat(h.path)
	if err != nil {
		t.Fatal(err)
	}
	h.checkOverlaps(context.Background())
	after, err := os.Stat(h.path)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("the state was written again: %v", err)
	}
}

func TestTeamEditsFromBeforeTheSnapshotAreNotNew(t *testing.T) {
	repo := newTestRepo(t)
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("kept.txt", "before")
	write("target.txt", "target")
	if err := os.Symlink("target.txt", filepath.Join(repo, "link")); err != nil {
		t.Skip(err)
	}
	syncRepoGit(t, repo, "add", "-A")
	syncRepoGit(t, repo, "commit", "-qm", "snapshot")
	snapshot := syncRepoGit(t, repo, "rev-parse", "HEAD")
	write("new.txt", "new")
	files := []string{"kept.txt", "link", "gone.txt", "new.txt"}
	if got := differing(context.Background(), repo, snapshot, files); len(got) != 1 || got[0] != "new.txt" {
		t.Fatalf("differing = %q", got)
	}
}

func TestTeamAnswerStaysBelowAReportReadFromTheHostsRecord(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	two := e.start("two", nil)
	e.flag("reply-two")
	e.flag("open-two")
	if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": "fyi"}); failed {
		t.Fatal(text)
	}
	e.until("the answer", func() bool {
		two.mu.RLock()
		defer two.mu.RUnlock()
		return strings.HasSuffix(two.Report, "Noted.")
	})
	// The connection goes, and the turn ends where the hub cannot hear it.
	if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte("hold"), 0600); err != nil {
		t.Fatal(err)
	}
	e.drop(two)
	e.flag("end-two")
	report, _ := e.final(two)["report"].(string)
	if !strings.HasPrefix(report, "task report of two\n\n"+teamAsideLine) || e.started("two") != 1 {
		t.Fatalf("report = %q after %d starts", report, e.started("two"))
	}
}
