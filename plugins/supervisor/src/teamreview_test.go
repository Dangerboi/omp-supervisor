package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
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
			case from == "sibling" && (!strings.HasPrefix(report, "task report of two\n\n"+teamAddedLine) || !strings.HasSuffix(report, "Noted.")):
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

func TestTeamOneUnreadableFileHidesNoOther(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every file")
	}
	repo := newTestRepo(t)
	for _, name := range []string{"a.txt", "b.txt"} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	syncRepoGit(t, repo, "add", "-A")
	syncRepoGit(t, repo, "commit", "-qm", "snapshot")
	snapshot := syncRepoGit(t, repo, "rev-parse", "HEAD")
	for _, name := range []string{"a.txt", "b.txt"} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte("edited"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(repo, "b.txt"), 0); err != nil {
		t.Fatal(err)
	}
	if got := differing(context.Background(), repo, snapshot, []string{"a.txt", "b.txt"}); !slices.Contains(got, "a.txt") {
		t.Fatalf("differing = %q", got)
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
		return two.Added == "Noted."
	})
	// The connection goes, and the turn ends where the hub cannot hear it.
	if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte("hold"), 0600); err != nil {
		t.Fatal(err)
	}
	e.drop(two)
	e.flag("end-two")
	report, _ := e.final(two)["report"].(string)
	if !strings.HasPrefix(report, "task report of two\n\n"+teamAddedLine) || e.started("two") != 1 {
		t.Fatalf("report = %q after %d starts", report, e.started("two"))
	}
}

func TestTeamAResumedAnswerStaysBelowTheReport(t *testing.T) {
	for _, how := range []string{"reconnect", "hub restart", "read from the record"} {
		t.Run(how, func(t *testing.T) {
			e := newTeamEnv(t)
			e.start("one", nil)
			two := e.start("two", nil)
			e.flag("mute-two")
			if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": "fyi"}); failed {
				t.Fatal(text)
			}
			e.until("the message to be taken up", func() bool {
				two.mu.RLock()
				defer two.mu.RUnlock()
				return two.Report == "task report of two" && two.TurnAdded
			})
			if how == "hub restart" {
				e.until("it to be saved", func() bool {
					data, _ := os.ReadFile(filepath.Join(globalStore.dataDir, two.ID+".json"))
					return strings.Contains(string(data), `"turn_added"`)
				})
				e.restart()
				two = globalStore.get(two.ID)
			} else {
				e.drop(two)
			}
			e.until("the resume", func() bool { return e.started("two") == 2 && two.teamReachable() })
			if how == "read from the record" {
				// The turn ends where the hub cannot hear it.
				if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte("hold"), 0600); err != nil {
					t.Fatal(err)
				}
				e.drop(two)
			}
			e.flag("end-two")
			report, _ := e.final(two)["report"].(string)
			if report != "task report of two\n\n"+teamAddedLine+"\nfinished two" {
				t.Fatalf("report = %q", report)
			}
		})
	}
}

// The launcher tells by the hub's header whose turn it recorded; a sibling's is covered above.
func TestTeamAParentsKeptMessageReadFromTheRecordIsTheTasks(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	two, release := e.gatedSetup("two")
	e.flag("mute-two")
	e.steer(two, "while in setup")
	release()
	e.until("the task's report and the kept message", func() bool {
		report, _ := two.getReport(100000)
		return report == "task report of two" && len(e.received("two")) == 1
	})
	if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte("hold"), 0600); err != nil {
		t.Fatal(err)
	}
	e.drop(two)
	e.flag("end-two")
	if report, _ := e.final(two)["report"].(string); report != "finished two" {
		t.Fatalf("report = %q", report)
	}
}

func TestTeamAReplyToAParentAndASiblingTogetherIsTheReport(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	two := e.start("two", nil)
	e.flag("batch-two")
	e.steer(two, "one more thing")
	if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": "fyi"}); failed {
		t.Fatal(text)
	}
	if report, _ := e.final(two)["report"].(string); report != "answer to both" {
		t.Fatalf("report = %q", report)
	}
}

func TestTeamASlowToolRegistrationKeepsTheTool(t *testing.T) {
	old := teamAckTimeout
	teamAckTimeout = 100 * time.Millisecond
	t.Cleanup(func() { teamAckTimeout = old })
	e := newTeamEnv(t)
	e.flag("slow-tools")
	one := e.start("one", nil)
	if text, failed := e.call("one", map[string]any{"op": "list"}); failed {
		t.Fatal(text)
	}
	one.mu.RLock()
	defer one.mu.RUnlock()
	if slices.Contains(noteTexts(one.Sync.Warnings), teamNoToolWarning) || !one.teamToolLocked() {
		t.Fatalf("warnings = %v", noteTexts(one.Sync.Warnings))
	}
}

func TestTeamAParentsAnswerInTheLastMomentIsReturned(t *testing.T) {
	e := newTeamEnv(t)
	parent := e.parent("peer_reply_v1")
	e.start("one", nil)
	old := teamSecond
	teamSecond = 10 * time.Millisecond
	t.Cleanup(func() { teamSecond = old })
	// 6 seconds, answered after 3, so a slow machine still has 3 to spare.
	asked := e.begin("one", map[string]any{"op": "ask", "to": "parent", "message": "?", "wait_seconds": 600})
	var queued []*Delivery
	e.until("the delivery", func() bool { queued = globalAgents.claimQueue(parent); return len(queued) == 1 })
	time.Sleep(3 * time.Second)
	if err := globalAgents.ack(parent, queued[0].ID, "ok", "just in time", ""); err != nil {
		t.Fatal(err)
	}
	if text, failed := e.answer(asked); failed || !strings.Contains(text, "> just in time") {
		t.Fatalf("%q %v", text, failed)
	}
}

func TestTeamAnAskTheParentCannotAnswerFails(t *testing.T) {
	e := newTeamEnv(t)
	parent := e.parent("peer_reply_v1")
	e.start("one", nil)
	asked := e.begin("one", map[string]any{"op": "ask", "to": "parent", "message": "?", "wait_seconds": 60})
	e.until("the delivery", func() bool { return len(globalAgents.claimQueue(parent)) == 1 })
	globalAgents.remove(parent.ID)
	if text, failed := e.answer(asked); !failed || !strings.Contains(text, "did not answer") {
		t.Fatalf("%q %v", text, failed)
	}
}

func TestTeamWorkAfterALateAnswerStaysBelowTheReport(t *testing.T) {
	e := newTeamEnv(t)
	one := e.start("one", nil)
	e.start("two", nil)
	old := teamSecond
	teamSecond = time.Millisecond
	t.Cleanup(func() { teamSecond = old })
	if text, failed := e.call("one", map[string]any{"op": "ask", "to": "two", "message": "?", "wait_seconds": 200}); !failed {
		t.Fatal(text)
	}
	question := e.questionSentTo("two")
	e.flag("reply-one")
	if text, failed := e.call("two", map[string]any{"op": "answer", "question": question, "message": "late"}); failed {
		t.Fatal(text)
	}
	if report, _ := e.final(one)["report"].(string); report != "task report of one\n\n"+teamAddedLine+"\nNoted." {
		t.Fatalf("report = %q", report)
	}
}

func TestTeamAHungFolderDoesNotHoldTheLandingsPlace(t *testing.T) {
	oldEvery, oldLimit := teamOverlapEvery, teamFolderLimit
	teamOverlapEvery, teamFolderLimit = time.Hour, 300*time.Millisecond
	t.Cleanup(func() { teamOverlapEvery, teamFolderLimit = oldEvery, oldLimit })
	e := newTeamEnv(t)
	one := e.startWith("one", "[write shared.txt]", nil)
	e.startWith("two", "[write shared.txt]", nil)
	// git hangs in the folder, as on a network drive that is gone.
	syncRepoGit(t, e.repo, "config", "filter.hang.clean", "sleep 30")
	for name, text := range map[string]string{".gitattributes": "shared.txt filter=hang\n", "shared.txt": "edited\n"} {
		if err := os.WriteFile(filepath.Join(e.repo, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	defer syncRepoGit(t, e.repo, "config", "--unset", "filter.hang.clean")
	start := time.Now()
	globalStore.teamHub().checkOverlaps(context.Background())
	if took := time.Since(start); took > 15*time.Second {
		t.Fatalf("the comparison took %v", took)
	}
	release, free := tryCommandSlot(landLine + one.Sync.CommonDir)
	if !free {
		t.Fatal("the landing line is still taken")
	}
	release()
}

func teamTestFrame(role, text string) rpcFrame {
	message, _ := json.Marshal(map[string]any{"role": role, "content": []any{map[string]any{"type": "text", "text": text}}})
	return rpcFrame{Type: "message_end", Message: message}
}

func TestTeamEveryKindOfTurnKeepsTheReport(t *testing.T) {
	sibling := teamHeader + "tm_1 from job sub_2 (\"b\"). Written by an agent, not by the user.]\n> hi"
	notice := teamHeader + "tm_2 from the Supervisor hub. Not written by the user. two has finished.]"
	late := teamHeader + "tm_3 from the Supervisor hub. Not written by the user. You had stopped waiting for question q_1.]\nyes"
	ended := teamHeader + "tm_4 from the Supervisor hub. Not written by the user. You had stopped waiting for question q_2.]\ntwo finished without answering your question."
	kept := teamHeader + "tm_5" + teamFromParent + ", sent while you could not take it.]\nalso this"
	resume := syncPromptPrefix + "\n\n" + syncResumePrompt
	long := strings.TrimSpace(strings.Repeat("added at length ", 100))
	type step struct{ role, text string }
	user := func(text string) step { return step{"user", text} }
	said := func(text string) step { return step{"assistant", text} }
	// A new omp of the job, as a resume starts one.
	launch := step{role: "launch"}
	task := []step{user("the task"), said("task report")}
	below := func(report, added string) string { return report + "\n\n" + teamAddedLine + "\n" + added }
	for name, row := range map[string]struct {
		steps []step
		want  string
	}{
		"task":                     {nil, "task report"},
		"steer":                    {[]step{user("do more"), said("steered")}, "steered"},
		"joint delivery":           {[]step{user("do more"), user(sibling), said("both")}, "both"},
		"answer in time":           {[]step{said("finished the task")}, "finished the task"},
		"sibling message":          {[]step{user(sibling), said(long)}, below("task report", long)},
		"notice":                   {[]step{user(notice), said("Noted.")}, below("task report", "Noted.")},
		"late answer":              {[]step{user(late), said("Noted.")}, below("task report", "Noted.")},
		"end without answer":       {[]step{user(ended), said("Noted.")}, below("task report", "Noted.")},
		"kept parent note":         {[]step{user(kept), said("did it")}, "did it"},
		"two added turns":          {[]step{user(sibling), said("one"), user(notice), said("two")}, below("task report", "two")},
		"resume of a task turn":    {[]step{user("do more"), launch, user(resume), said("resumed")}, "resumed"},
		"resume of an added turn":  {[]step{user(sibling), launch, user(resume), said("finished")}, below("task report", "finished")},
		"quota resume of an added": {[]step{user(sibling), launch, user(quotaResumePrompt), said("finished")}, below("task report", "finished")},
		"sibling joins a resume":   {[]step{user("do more"), said("steered"), launch, user(resume), user(sibling), said("both")}, "both"},
		"quota resume of a task":   {[]step{launch, user(quotaResumePrompt), said("finished")}, "finished"},
		"repair after an added":    {[]step{user(sibling), said("aside"), user("The work does not apply. Repair it."), said("repaired")}, below("repaired", "aside")},
	} {
		child := &rpcChild{job: &Job{Steerable: true}}
		for _, next := range append(slices.Clone(task), row.steps...) {
			if next == launch {
				child = &rpcChild{job: child.job, resumingAdded: child.job.TurnAdded}
				continue
			}
			child.handleFrame(teamTestFrame(next.role, next.text))
		}
		if got, _ := child.job.getReport(100000); got != row.want {
			t.Errorf("%s: report = %q", name, got)
		}
	}
}

func TestTeamARecordReadBackKeepsTheReport(t *testing.T) {
	below := "task report\n\n" + teamAddedLine + "\n"
	secret := "task report with token=" + strings.Repeat("a1", 8)
	for name, row := range map[string]struct{ job, record, want string }{
		"added turn":                {`{"report":"task report","turn_added":true}`, `{"added":"finished","added_turn":true}`, below + "finished"},
		"same run":                  {`{"report":"task report","added":"x","turn_added":true}`, `{"report":"task report","added":"x","added_turn":true}`, below + "x"},
		"cost cap in an added turn": {`{"report":"task report","turn_added":true}`, `{"added":"Nothing was left.","added_turn":true,"code":"cost_cap","error":"the cost limit"}`, below + "Nothing was left."},
		"error in an added turn":    {`{"report":"task report","turn_added":true}`, `{"added":"Nothing was left.","added_turn":true,"error":"provider fell over"}`, below + "provider fell over"},
		"error in a task turn":      {`{"report":"task report"}`, `{"error":"provider fell over"}`, "provider fell over"},
		"a masked secret":           {fmt.Sprintf(`{"report":%q,"turn_added":true}`, secret), fmt.Sprintf(`{"report":%q,"added":"ok","added_turn":true}`, secret), sanitizeSecretString(secret) + "\n\n" + teamAddedLine + "\nok"},
	} {
		// Ended already: an end would start collecting on a host this test has none of.
		job := &Job{Steerable: true, ID: "sub_record", Status: "done", Sync: &jobSync{Phase: syncReconnecting}}
		var record hostRun
		if err := json.Unmarshal([]byte(row.job), job); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(row.record), &record); err != nil {
			t.Fatal(err)
		}
		job.takeRecordLocked(record)
		(&JobStore{}).finishFromRecordLocked(job, record)
		if got, _ := job.getReport(100000); got != row.want {
			t.Errorf("%s: report = %q", name, got)
		}
	}
}

// A repair's prompt is a turn of the task, also when the connection goes before omp's frame of it.
func TestTeamARepairAfterAnAddedTurnReportsAsTheTask(t *testing.T) {
	job := &Job{Steerable: true, ID: "sub_repair", Status: "running", Sync: &jobSync{Phase: syncLanding}}
	if err := json.Unmarshal([]byte(`{"report":"task report","added":"aside","turn_added":true}`), job); err != nil {
		t.Fatal(err)
	}
	store := &JobStore{dataDir: t.TempDir()}
	if err := store.beginLaunch(&workerAttach{job: job}, "l2", "Repair the work."); err != nil {
		t.Fatal(err)
	}
	(&rpcChild{job: job}).handleFrame(teamTestFrame("assistant", "KEEP AS GIVEN: a.txt"))
	if got, _ := job.getReport(100000); !strings.HasPrefix(got, "KEEP AS GIVEN: a.txt\n") {
		t.Fatalf("report = %q", got)
	}
}

func TestTeamAHungFileReadIsNotRetriedFileByFile(t *testing.T) {
	repo := newTestRepo(t)
	syncRepoGit(t, repo, "config", "filter.hang.clean", "sleep 30")
	for name, text := range map[string]string{".gitattributes": "*.txt filter=hang\n", "a.txt": "a\n", "b.txt": "b\n"} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var logged strings.Builder
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	differing(ctx, repo, "HEAD", []string{"a.txt", "b.txt"})
	if n := strings.Count(logged.String(), "could not be read"); n != 1 {
		t.Fatalf("%d lines:\n%s", n, logged.String())
	}
}

func TestTeamAReportSaidUnheardBeforeACutOffAnswerSurvives(t *testing.T) {
	e := newTeamEnv(t)
	e.start("one", nil)
	two := e.start("two", nil)
	e.flag("later-two")
	if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": "fyi"}); failed {
		t.Fatal(text)
	}
	e.until("the message", func() bool { return len(e.received("two")) == 1 })
	if err := os.WriteFile(filepath.Join(e.host.Dir, "freeze"), []byte("hold"), 0600); err != nil {
		t.Fatal(err)
	}
	// The connection goes, and both turns happen where the hub cannot hear them.
	e.drop(two)
	if err := os.Remove(filepath.Join(e.host.Home, "later-two")); err != nil {
		t.Fatal(err)
	}
	e.until("the answer's turn", func() bool { return len(e.records("taken.jsonl")) == 1 })
	e.until("the host to record the answer's turn", func() bool {
		records, _ := filepath.Glob(filepath.Join(e.host.Home, ".omp", "supervisor-host", "jobs", "*.run.json"))
		return slices.ContainsFunc(records, func(file string) bool {
			data, _ := os.ReadFile(file)
			return strings.Contains(string(data), `"added_turn":true`)
		})
	})
	e.until("the resume", func() bool { return e.started("two") == 2 })
	e.flag("end-two")
	report, _ := e.final(two)["report"].(string)
	if report != "task report of two\n\n"+teamAddedLine+"\nfinished two" {
		t.Fatalf("report = %q", report)
	}
}

func TestTeamACompletionNoticeCutsEachPartAlone(t *testing.T) {
	job := &Job{ID: "sub_long", Status: "done", Steerable: true, Report: strings.Repeat("r", maxAskRunes+10), Added: "the addition"}
	for name, text := range map[string]string{"notice": completionAgentText(job, "e1"), "webhook": buildCompletionPayload(job)["report"].(string)} {
		if !strings.Contains(text, "r…") || !strings.Contains(text, "the addition") {
			t.Errorf("%s: ...%s", name, text[max(0, len(text)-300):])
		}
	}
	report, truncated := job.getReport(100)
	if !truncated || !strings.HasPrefix(report, strings.Repeat("r", 100)+" [cut]\n") || !strings.HasSuffix(report, "the addition") {
		t.Errorf("result: %v %q", truncated, report)
	}
}

func TestTeamAFailureInAnAddedTurnIsWhatIsQuoted(t *testing.T) {
	long := strings.Repeat("task report ", 100)
	failed := func() *Job {
		return &Job{Status: "error", Report: long, Added: "the provider fell over", TurnAdded: true, Sync: &jobSync{
			Pending:     &syncEnd{Status: "error", ExitCode: 1},
			syncMerge:   syncMerge{Landing: &landState{State: landRepairing}, Repair: &repairRecord{Open: true}},
			syncOutcome: syncOutcome{Proposal: &proposalState{}},
		}}
	}
	job := failed()
	job.endRepairLocked()
	if reason := job.Sync.Landing.Reason.Text; !strings.Contains(reason, "the provider fell over") {
		t.Errorf("repair: %s", reason)
	}
	if err := (&JobStore{}).readProposal(context.Background(), failed()); err == nil || !strings.Contains(err.Error(), "the provider fell over") {
		t.Errorf("proposal: %v", err)
	}
}

func TestTeamACutCopyNeverReplacesItsText(t *testing.T) {
	long := strings.Repeat("r", 70<<10)
	cut := long[:64<<10]
	job := &Job{Report: long, Added: long, Sync: &jobSync{}}
	job.takeRecordLocked(hostRun{Report: cut, Added: cut})
	if job.Report != long || job.Added != long {
		t.Fatalf("%d and %d characters are left", len(job.Report), len(job.Added))
	}
	// A shorter text that only begins alike is newer.
	job.takeRecordLocked(hostRun{Report: "rr", Added: "rr"})
	if job.Report != "rr" || job.Added != "rr" {
		t.Fatalf("report = %.20q", job.Report)
	}
}

func TestTeamACompletionNoticeCutsATitleInPlaceOfTheReport(t *testing.T) {
	title := strings.Repeat("t", 3*completionAgentReportRunes)
	if text := completionAgentText(&Job{ID: "sub_t", Status: "done", Title: title}, "e1"); strings.Count(text, "t") > len(title)+completionAgentReportRunes+200 {
		t.Fatalf("%d characters", len(text))
	}
}

func TestTeamAReportReadsAsBeforeWhileARepairHasSaidNothing(t *testing.T) {
	job := &Job{Steerable: true, Sync: &jobSync{syncMerge: syncMerge{Landing: &landState{State: landRepairing}, Repair: &repairRecord{Said: said{Report: "report", Added: "addition"}}}}}
	if report, _ := job.getReport(100); report != "report\n\n"+teamAddedLine+"\naddition" {
		t.Fatalf("report = %q", report)
	}
}

func TestTeamACutCopyWithASecretNeverReplacesItsText(t *testing.T) {
	long := "token=" + strings.Repeat("a1", 40) + " " + strings.Repeat("r", 70<<10)
	job := &Job{Report: long, Added: long, Sync: &jobSync{}}
	job.takeRecordLocked(hostRun{Report: long[:recordTextLimit], Added: long[:recordTextLimit]})
	if job.Report != long || job.Added != long {
		t.Fatalf("%d and %d characters are left", len(job.Report), len(job.Added))
	}
}

func TestTeamAFailedRepairWithoutTextStillSaysWhy(t *testing.T) {
	job := &Job{Status: "error", Sync: &jobSync{
		Pending:   &syncEnd{Status: "error", ExitCode: 3},
		syncMerge: syncMerge{Landing: &landState{State: landRepairing}, Repair: &repairRecord{Open: true}},
	}}
	job.endRepairLocked()
	if reason := job.Sync.Landing.Reason.Text; !strings.Contains(reason, "exit code 3") || strings.Contains(reason, "()") {
		t.Fatalf("reason = %q", reason)
	}
}
