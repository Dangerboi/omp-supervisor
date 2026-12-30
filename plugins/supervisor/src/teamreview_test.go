package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
				e.steerAsRoot(two, "one more thing")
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
	// The saved state is what a restart finds: the question waits for the job.
	e.until("the question", func() bool {
		state, _ := os.ReadFile(filepath.Join(globalStore.dataDir, "team", "state.json"))
		return strings.Contains(string(state), `"to": "`+two.ID) || strings.Contains(string(state), `"to":"`+two.ID)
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
	teamSecond = 5 * time.Millisecond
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
	keepHubGlobals(t)
	teamAckTimeout = 100 * time.Millisecond
	e := newTeamEnv(t)
	e.start("one", nil)
	e.start("two", nil)
	e.flag("slow-two")
	for n, message := range []string{"first", "second"} {
		if text, failed := e.call("one", map[string]any{"op": "send", "to": "two", "message": message}); failed {
			t.Fatal(text)
		}
		e.until("the send", func() bool { return len(e.received("two")) > n })
		// The hub gives up waiting for the acknowledgement.
		time.Sleep(2 * teamAckTimeout)
	}
	if err := os.Remove(filepath.Join(e.host.Home, "slow-two")); err != nil {
		t.Fatal(err)
	}
	got := e.beforeMarker("one", "two")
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
	e.configure(map[string]any{"check": "if [ -e land.txt ] && [ ! -e " + seen + " ]; then while [ ! -e " + fail + " ]; do sleep 0.02; done; touch " + seen + "; exit 1; fi"})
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
	e.until("the repair", func() bool { return e.starts("two") == 2 && two.teamReachable() })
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
	keepHubGlobals(t)
	teamOverlapEvery = time.Hour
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
	// The notice fits once omp has taken the messages up.
	e.until("the notice", func() bool {
		h.checkOverlaps(context.Background())
		return len(e.notices("two", "shared.txt")) == 1
	})
}

func TestTeamSavesNothingWhenThereIsNoNews(t *testing.T) {
	keepHubGlobals(t)
	teamOverlapEvery = time.Hour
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
	keepHubGlobals(t)
	teamOverlapEvery = time.Hour
	e := newTeamEnv(t)
	e.startWith("one", "[write a.txt] [write b.txt]", nil)
	e.startWith("two", "[write other.txt]", nil)
	for _, name := range []string{"a.txt", "b.txt"} {
		if err := os.WriteFile(filepath.Join(e.repo, name), []byte("the user's\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(e.repo, "b.txt"), 0); err != nil {
		t.Fatal(err)
	}
	e.until("the folder's notice", func() bool {
		globalStore.teamHub().checkOverlaps(context.Background())
		return len(e.notices("one", `"a.txt"`)) == 1
	})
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
	if !strings.HasPrefix(report, "task report of two\n\n"+teamAddedLine) || e.starts("two") != 1 {
		t.Fatalf("report = %q after %d starts", report, e.starts("two"))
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
			e.until("the resume", func() bool { return e.starts("two") == 2 && two.teamReachable() })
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
	e.steerAsRoot(two, "while in setup")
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

func TestTeamASlowToolRegistrationKeepsTheTool(t *testing.T) {
	keepHubGlobals(t)
	teamAckTimeout = 100 * time.Millisecond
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
	teamSecond = 10 * time.Millisecond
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

func TestTeamAHungFolderDoesNotHoldTheLandingsPlace(t *testing.T) {
	keepHubGlobals(t)
	teamOverlapEvery, teamFolderLimit = time.Hour, 300*time.Millisecond
	e := newTeamEnv(t)
	e.startWith("one", "[write a.txt] [write b.txt]", nil)
	e.startWith("two", "[write a.txt] [write b.txt]", nil)
	// git hangs in the folder, as on a network drive that is gone.
	syncRepoGit(t, e.repo, "config", "filter.hang.clean", "sleep 30")
	for name, text := range map[string]string{".gitattributes": "*.txt filter=hang\n", "a.txt": "edited\n", "b.txt": "edited\n"} {
		if err := os.WriteFile(filepath.Join(e.repo, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	logged := captureLog(t)
	start := time.Now()
	globalStore.teamHub().checkOverlaps(context.Background())
	if took := time.Since(start); took > 15*time.Second {
		t.Fatalf("the comparison took %v", took)
	}
	// The files are not then tried one by one.
	if n := logged.count("could not be read"); n != 1 {
		t.Errorf("%d lines in the log", n)
	}
	syncRepoGit(t, e.repo, "config", "--unset", "filter.hang.clean")
	e.configure(map[string]any{"check": nil})
	third := e.startWith("third", "[write land.txt]", nil)
	e.flag("end-third")
	e.lands(third)
}

func teamTestFrame(role, text string) rpcFrame {
	message, _ := json.Marshal(map[string]any{"role": role, "content": []any{map[string]any{"type": "text", "text": text}}})
	return rpcFrame{Type: "message_end", Message: message}
}

// resultOf is what the result tool answers for the job.
func resultOf(t *testing.T, job *Job) map[string]any {
	t.Helper()
	res, out := callTool(t, handleResult, map[string]any{"job_id": job.ID, "max_chars": hardMaxChars})
	if res.IsError {
		t.Fatalf("result: %v", out)
	}
	return out
}

// below is a report with what was said beside the task under it.
func below(report, added string) string { return report + "\n\n" + teamAddedLine + "\n" + added }

// The launcher keeps the same record for a hub that is away, and client/omp-rpc-host-turns.test.ts runs it on the same
// cases.
func TestSharedTurnCases(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "turn-cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	type step struct {
		User, Assistant *string
		Accepted, Start bool
		End             []step
	}
	var cases []struct {
		Name     string
		Launches []struct {
			Prompt string
			Steps  []step
		}
		Report, Added string
		AddedTurn     bool `json:"added_turn"`
		// These two are of the last launch.
		PromptAccepted *bool `json:"prompt_accepted"`
		PromptTaken    *bool `json:"prompt_taken"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no cases")
	}
	message := func(s step) rpcFrame {
		if s.User != nil {
			return teamTestFrame("user", *s.User)
		}
		return teamTestFrame("assistant", *s.Assistant)
	}
	newTestStores(t)
	for i, row := range cases {
		t.Run(row.Name, func(t *testing.T) {
			job := &Job{ID: fmt.Sprintf("sub_turn_%d", i), Steerable: true, Status: "running", Sync: &jobSync{}}
			globalStore.add(job)
			var child *rpcChild
			for _, launch := range row.Launches {
				job.Sync.Unsent = launch.Prompt
				child = &rpcChild{job: job, resumingAdded: job.TurnAdded, initialPrompt: launch.Prompt, initialPromptID: "p"}
				for _, next := range launch.Steps {
					switch {
					case next.Accepted:
						yes := true
						child.handleFrame(rpcFrame{Type: "response", ID: "p", Command: "prompt", Success: &yes})
					case next.Start:
						child.handleFrame(rpcFrame{Type: "agent_start"})
					case next.End != nil:
						end := rpcFrame{Type: "agent_end"}
						for _, said := range next.End {
							var m rpcMessage
							if err := json.Unmarshal(message(said).Message, &m); err != nil {
								t.Fatal(err)
							}
							end.Messages = append(end.Messages, m)
						}
						child.handleFrame(end)
					default:
						child.handleFrame(message(next))
					}
				}
			}
			if job.Report != row.Report || job.Added != row.Added || job.TurnAdded != row.AddedTurn {
				t.Errorf("report = %q, added = %q, added turn = %v", job.Report, job.Added, job.TurnAdded)
			}
			if row.PromptAccepted != nil && child.promptAccepted != *row.PromptAccepted {
				t.Errorf("accepted = %v", child.promptAccepted)
			}
			if row.PromptTaken != nil && (job.Sync.Unsent == "") != *row.PromptTaken {
				t.Errorf("unsent = %q", job.Sync.Unsent)
			}
		})
	}
}

// What the shared cases leave out: the result a caller sees, and turns only the hub knows of.
func TestTeamEveryKindOfTurnKeepsTheReport(t *testing.T) {
	sibling := teamHeader + "tm_1 from job sub_2 (\"b\"). Written by an agent, not by the user.]\n> hi"
	long := strings.TrimSpace(strings.Repeat("added at length ", 100))
	type step struct{ role, text string }
	user := func(text string) step { return step{"user", text} }
	said := func(text string) step { return step{"assistant", text} }
	// A new omp of the job, as a resume starts one.
	launch := step{role: "launch"}
	// A repair's prompt is a turn of the task, also when the connection goes before omp's frame of it.
	repair := step{role: "repair"}
	task := []step{user("the task"), said("task report")}
	// notices cuts each of the two parts alone, in the result and in what is sent when the job ends.
	notices := func(t *testing.T, job *Job) {
		for name, text := range map[string]string{"notice": completionAgentText(job, "e1"), "webhook": buildCompletionPayload(job)["report"].(string)} {
			if !strings.Contains(text, "r…") || !strings.Contains(text, "the addition") {
				t.Errorf("%s: ...%s", name, text[max(0, len(text)-300):])
			}
		}
		_, out := callTool(t, handleResult, map[string]any{"job_id": job.ID, "max_chars": 100})
		report, _ := out["report"].(string)
		if out["truncated"] != true || !strings.HasPrefix(report, strings.Repeat("r", 100)+" [cut]\n") || !strings.HasSuffix(report, "the addition") {
			t.Errorf("result: %v %q", out["truncated"], report)
		}
	}
	newTestStores(t)
	n := 0
	for name, row := range map[string]struct {
		steps []step
		want  string
		check func(*testing.T, *Job)
	}{
		"sibling message":          {steps: []step{user(sibling), said(long)}, want: below("task report", long)},
		"quota resume of an added": {steps: []step{user(sibling), launch, user(quotaResumePrompt), said("finished")}, want: below("task report", "finished")},
		"quota resume of a task":   {steps: []step{launch, user(quotaResumePrompt), said("finished")}, want: "finished"},
		"repair after an added":    {steps: []step{user(sibling), said("aside"), user("The work does not apply. Repair it."), said("repaired")}, want: below("repaired", "aside")},
		"repair cut off early":     {steps: []step{user(sibling), said("aside"), repair, said("KEEP AS GIVEN: a.txt")}, want: below("KEEP AS GIVEN: a.txt", "aside")},
		"long report cut": {
			steps: []step{user("do more"), said(strings.Repeat("r", maxAskRunes+10)), user(sibling), said("the addition")},
			check: notices,
		},
	} {
		t.Run(name, func(t *testing.T) {
			n++
			job := &Job{ID: fmt.Sprintf("sub_turn_%d", n), Steerable: true, Status: "running"}
			globalStore.add(job)
			child := &rpcChild{job: job}
			for _, next := range append(slices.Clone(task), row.steps...) {
				switch next {
				case launch:
					child = &rpcChild{job: job, resumingAdded: job.TurnAdded}
				case repair:
					job.Sync = &jobSync{Phase: syncLanding}
					if err := globalStore.beginLaunch(&workerAttach{job: job}, "l2", "Repair the work."); err != nil {
						t.Fatal(err)
					}
					child = &rpcChild{job: job}
				default:
					child.handleFrame(teamTestFrame(next.role, next.text))
				}
			}
			if got := resultOf(t, job)["report"]; row.check == nil && got != row.want {
				t.Errorf("report = %q", got)
			}
			if row.check != nil {
				row.check(t, job)
			}
		})
	}
}

// A job as a restart finds it, then what its host recorded of the run.
func TestTeamARecordReadBackKeepsTheReport(t *testing.T) {
	secret := "task report with token=" + strings.Repeat("a1", 8)
	long := strings.Repeat("r", 70<<10)
	longSecret := "token=" + strings.Repeat("a1", 40) + " " + long
	texts := func(report, added string, turn string) string {
		record, err := json.Marshal(map[string]any{"report": report, "added": added, turn: true})
		if err != nil {
			t.Fatal(err)
		}
		return string(record)
	}
	// A failed repair leaves its reason on the landing.
	repairEnds := func(t *testing.T, job *Job) {
		job.mu.Lock()
		job.endRepairLocked()
		job.mu.Unlock()
	}
	failedRepair := `{"status":"error","report":%q,"added":"the provider fell over","turn_added":true,"sync":{"pending":{"status":"error","exit_code":%d},"landing":{"state":"repairing"},"repair":{"open":true}}}`
	taskReport := strings.Repeat("task report ", 100)
	title := strings.Repeat("t", 3*completionAgentReportRunes)
	newTestStores(t)
	n := 0
	for name, row := range map[string]struct {
		job     string
		records []string
		end     func(*testing.T, *Job)
		want    string
		// reason is part of the landing's reason.
		reason string
		// long says the report is longer than the result tool ever shows.
		long bool
	}{
		// A job without a report has its title in the notice, cut like a report.
		"a long title and no report": {job: `{"title":"` + title + `"}`, end: func(t *testing.T, job *Job) {
			if text := completionAgentText(job, "e1"); strings.Count(text, "t") > len(title)+completionAgentReportRunes+200 {
				t.Errorf("a notice of %d characters", len(text))
			}
		}},
		"added turn":                {job: `{"report":"task report","turn_added":true}`, records: []string{`{"added":"finished","added_turn":true}`}, want: below("task report", "finished")},
		"same run":                  {job: `{"report":"task report","added":"x","turn_added":true}`, records: []string{`{"report":"task report","added":"x","added_turn":true}`}, want: below("task report", "x")},
		"cost cap in an added turn": {job: `{"report":"task report","turn_added":true}`, records: []string{`{"added":"Nothing was left.","added_turn":true,"code":"cost_cap","error":"the cost limit"}`}, want: below("task report", "Nothing was left.")},
		"error in an added turn":    {job: `{"report":"task report","turn_added":true}`, records: []string{`{"added":"Nothing was left.","added_turn":true,"error":"provider fell over"}`}, want: below("task report", "provider fell over")},
		"error in a task turn":      {job: `{"report":"task report"}`, records: []string{`{"error":"provider fell over"}`}, want: "provider fell over"},
		"a masked secret": {
			job: texts(secret, "", "turn_added"), records: []string{texts(secret, "ok", "added_turn")},
			want: below(sanitizeSecretString(secret), "ok"),
		},
		// The host's record holds only the first part of a long text.
		"a cut copy": {long: true, job: texts(long, long, "turn_added"), records: []string{texts(long[:recordTextLimit], long[:recordTextLimit], "added_turn")}, want: below(long, long)},
		"a cut copy with a secret": {
			long: true,
			job:  texts(longSecret, longSecret, "turn_added"), records: []string{texts(longSecret[:recordTextLimit], longSecret[:recordTextLimit], "added_turn")},
			want: below(sanitizeSecretString(longSecret), sanitizeSecretString(longSecret)),
		},
		// A shorter text that only begins alike is newer.
		"a shorter text": {job: texts(long, long, "turn_added"), records: []string{texts("rr", "rr", "added_turn")}, want: below("rr", "rr")},
		"a repair that has said nothing": {
			job:  `{"sync":{"landing":{"state":"repairing"},"repair":{"said":{"report":"report","added":"addition"}}}}`,
			want: below("report", "addition"),
		},
		"a failure in an added turn is quoted": {
			job: fmt.Sprintf(failedRepair, taskReport, 1), end: repairEnds,
			want: taskReport, reason: "the provider fell over",
		},
		"a failed repair without text says why": {
			job: `{"status":"error","sync":{"pending":{"status":"error","exit_code":3},"landing":{"state":"repairing"},"repair":{"open":true}}}`,
			end: repairEnds, reason: "exit code 3",
		},
	} {
		t.Run(name, func(t *testing.T) {
			n++
			job := &Job{}
			if err := json.Unmarshal([]byte(row.job), job); err != nil {
				t.Fatal(err)
			}
			job.ID, job.Steerable = fmt.Sprintf("sub_record_%d", n), true
			if job.Sync == nil {
				job.Sync = &jobSync{}
			}
			// Ended already: an end would start collecting on a host this test has none of.
			if job.Status == "" {
				job.Status = "done"
			}
			globalStore.add(job)
			for _, text := range row.records {
				var record hostRun
				if err := json.Unmarshal([]byte(text), &record); err != nil {
					t.Fatal(err)
				}
				job.mu.Lock()
				job.takeRecordLocked(record)
				globalStore.finishFromRecordLocked(job, record)
				job.mu.Unlock()
			}
			if row.end != nil {
				row.end(t, job)
			}
			out := resultOf(t, job)
			got, _ := out["report"].(string)
			if row.long {
				got, _ = job.getReport(1 << 20)
			}
			if got != row.want {
				t.Errorf("report = %d characters, ...%q", len(got), got[max(0, len(got)-100):])
			}
			if row.reason != "" {
				reason, _ := landView(t, out)["reason"].(string)
				if !strings.Contains(reason, row.reason) || strings.Contains(reason, "()") {
					t.Errorf("reason = %q", reason)
				}
			}
		})
	}
	// A proposal job's failure is quoted the same way.
	job := &Job{Status: "error", Report: taskReport, Added: "the provider fell over", TurnAdded: true, Sync: &jobSync{
		Pending: &syncEnd{Status: "error", ExitCode: 1}, syncOutcome: syncOutcome{Proposal: &proposalState{}},
	}}
	if err := globalStore.readProposal(context.Background(), job); err == nil || !strings.Contains(err.Error(), "the provider fell over") {
		t.Errorf("proposal: %v", err)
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
	e.until("the resume", func() bool { return e.starts("two") == 2 })
	e.flag("end-two")
	report, _ := e.final(two)["report"].(string)
	if report != "task report of two\n\n"+teamAddedLine+"\nfinished two" {
		t.Fatalf("report = %q", report)
	}
}
