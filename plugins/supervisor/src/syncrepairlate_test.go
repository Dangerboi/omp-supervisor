package main

import (
	"strings"
	"testing"
	"time"
)

// The first repair is for shared.txt, and its report has a line for data.bin all the same. The branch
// then changes data.bin into a conflict, for which second is what the next repair does, saying nothing.
func confirmThenConflictAgain(t *testing.T, second func(e *syncEnv) string) (*syncEnv, *Job) {
	t.Helper()
	old := syncCollectLimit
	t.Cleanup(func() { syncCollectLimit = old })
	syncCollectLimit = 6 * time.Second
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(t, e.repo, "data.bin", "one\n")
	writeRepoFile(t, e.repo, "shared.txt", "one\n")
	commitAll(t, e.repo, "start")
	e.hostFile("report.txt", "KEEP AS GIVEN: data.bin")
	repo := shellQuote(e.repo)
	e.onRepair(`if [ ! -e "$HOME/moved" ]; then : > "$HOME/moved"; printf 'both\n' > shared.txt
printf 'two\n' > ` + repo + `/data.bin; git -C ` + repo + ` commit -qam two
else rm "$HOME/report.txt"
` + second(e) + `
fi`)
	job := e.heldJob("[write data.bin] [write shared.txt]")
	writeRepoFile(t, e.repo, "shared.txt", "theirs\n")
	commitAll(t, e.repo, "theirs")
	e.release(job)
	return e, job
}

// collectLate has the hourly run fetch work that was not collected, and follows the job up.
func (e *syncEnv) collectLate(job *Job) *Job {
	e.t.Helper()
	e.uncut("sync_collect")
	// Only a collection that is cut has to give up soon, and the follow-up's may be again.
	short := syncCollectLimit
	syncCollectLimit = time.Minute
	globalStore.cleanCheckouts()
	syncCollectLimit = short
	if view := e.view(job); view["error"] != nil {
		e.t.Fatalf("not collected: %v", view)
	}
	res, out := callTool(e.t, handleSteer, map[string]any{"job_id": job.ID, "text": "[write other.txt]"})
	if res.IsError {
		e.t.Fatalf("steer: %v", out)
	}
	return e.job(out)
}

func (e *syncEnv) collectCut(rule string) string {
	return "printf '" + rule + "' > " + shellQuote(e.host.Dir+"/cut-sync_collect")
}

func TestASilentRepairCollectedLateConfirmsNothing(t *testing.T) {
	e, job := confirmThenConflictAgain(t, func(e *syncEnv) string {
		return e.collectCut("connection reset") + "; exit 6"
	})
	if view := syncOf(t, e.final(job)); view["error"] == nil {
		t.Fatalf("the work was collected: %v", view)
	}
	theirs := e.git("rev-parse", "main")
	if view := landView(t, e.waits(e.collectLate(job), "data.bin")); view["handed"] != true {
		t.Fatalf("landing %v", view)
	}
	if e.git("rev-parse", "main") != theirs {
		t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
	}
}

func TestASilentRepairGivenUpByASecondCancelConfirmsNothing(t *testing.T) {
	e, job := confirmThenConflictAgain(t, func(e *syncEnv) string { return e.collectCut("hang") + "; exit 6" })
	e.until("the collection to hang", func() bool { return e.hung("sync_collect") > 0 })
	for range 2 {
		callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	}
	e.final(job)
	e.awaitTasks()
	theirs := e.git("rev-parse", "main")
	if view := landView(t, e.waits(e.collectLate(job), "data.bin")); view["handed"] != true {
		t.Fatalf("landing %v", view)
	}
	if e.git("rev-parse", "main") != theirs {
		t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
	}
}

// What a repair's author said counts however late its work is collected.
func TestAConfirmationCountsWhenItsRepairIsCollectedLate(t *testing.T) {
	old := syncCollectLimit
	t.Cleanup(func() { syncCollectLimit = old })
	syncCollectLimit = 6 * time.Second
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "*.bin binary\n")
	writeRepoFile(t, e.repo, "data.bin", "one\n")
	commitAll(t, e.repo, "start")
	e.hostFile("report.txt", "KEEP AS GIVEN: data.bin")
	e.onRepair(e.collectCut("connection reset"))
	job := e.heldJob("[write data.bin] [write new.txt]")
	writeRepoFile(t, e.repo, "data.bin", "theirs\n")
	commitAll(t, e.repo, "theirs")
	e.release(job)
	if view := syncOf(t, e.final(job)); view["error"] == nil {
		t.Fatalf("the work was collected: %v", view)
	}
	next := e.collectLate(job)
	e.lands(next)
	if e.git("show", "main:data.bin") != "theirs" || !strings.Contains(e.git("show", "main:new.txt"), "new.txt") {
		t.Fatalf("main: %s", e.git("log", "-p", "-1", "main"))
	}
}

// A follow-up's own report confirms the files of the repair before it: one that failed, one that was
// collected without a decision, and one the checkout was never set to.
func TestAFollowUpOfARepairConfirms(t *testing.T) {
	silent := `echo x >> notes.txt; exit 6`
	for name, c := range map[string]struct {
		script func(*syncEnv) string
		why    string
		tries  int
	}{
		"failed":    {func(*syncEnv) string { return `exit 7` }, "the model broke", 1},
		"collected": {func(*syncEnv) string { return silent }, "data.bin", 2},
		"never set": {func(e *syncEnv) string {
			return "printf %s " + shellQuote(hostRefusal("sync_set", "cannot_set")) + " > " + shellQuote(e.host.Dir+"/say-sync_set") + "; " + silent
		}, "could not be prepared for a repair", 1},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRepairEnv(t)
			e.onRepair(c.script(e))
			job, _ := e.binaryAndText()
			e.handed(job, c.tries, c.why)
			res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[keep]"})
			if res.IsError {
				t.Fatalf("steer: %v", out)
			}
			e.lands(e.job(out))
			if got := len(e.repairPrompts()); got != c.tries {
				t.Fatalf("%d repairs were asked for", got)
			}
			if e.git("show", "main:data.bin") != "theirs" {
				t.Fatalf("main: %s", e.git("log", "-p", "-1", "main"))
			}
		})
	}
}
