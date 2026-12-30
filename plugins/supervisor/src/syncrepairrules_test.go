package main

import (
	"context"
	"strings"
	"testing"
)

// What may land after each course of a repair, told to the record as the hub tells it.
func TestRepairSequences(t *testing.T) {
	root := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		out, err := gitOutput(context.Background(), root, nil, append([]string{"-c", "user.name=t", "-c", "user.email=t@example.com"}, args...)...)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	commit := func(parent, file, text string) string {
		if parent != "" {
			git("checkout", "-q", "--detach", parent)
		}
		writeRepoFile(t, root, file, text)
		git("add", "-A")
		git("commit", "-qm", file)
		return git("rev-parse", "HEAD")
	}
	git("init", "-q")
	base := commit("", "data.bin", "ours")
	first := commit(base, "data.bin", "theirs")
	beside := commit(first, "notes.txt", "notes")
	decided := commit(first, "data.bin", "both")
	second := commit(beside, "more.bin", "theirs")
	elsewhere := commit(base, "notes.txt", "notes")

	newTestStores(t)
	type step func(*testing.T, *Job)
	// A later repair is given what an earlier one left undecided as well.
	begin := func(commit string, undecided ...string) step {
		return func(_ *testing.T, j *Job) {
			f := &repairFailure{reason: "a conflict in " + undecided[0], tip: base, conflicts: true, markerless: undecided}
			j.Sync.Repair = j.Sync.Repair.begun(j.ID, commit, f, j.saidLocked()).handedOver()
			j.Sync.Landing = &landState{State: landRepairing, Reason: hostNote{Text: f.reason}}
			j.setSaidLocked(said{})
		}
	}
	turn := func(status, text string) step {
		return func(_ *testing.T, j *Job) {
			if text != "" {
				j.Report = text
			}
			j.Sync.Pending = &syncEnd{Status: status}
			j.repairTurnEndedLocked(status == "done")
		}
	}
	collect := func(result string) step {
		return func(t *testing.T, j *Job) {
			built, err := j.Sync.Repair.buildsOn(context.Background(), root, result)
			if err != nil {
				t.Fatal(err)
			}
			j.closeRepairLocked(built)
		}
	}
	followUp := func(held bool) step {
		return func(_ *testing.T, j *Job) {
			j.ID, j.Sync.Landing, j.Sync.Repair = j.ID+"_next", nil, j.Sync.Repair.continued(held)
			j.setSaidLocked(said{})
		}
	}
	over := func(_ *testing.T, j *Job) { j.endRepairLocked() }
	const keep = keepAsGiven + "data.bin"
	const unsolved = "is unsolved: data.bin"

	for name, row := range map[string]struct {
		steps  []step
		result string
		// stops is part of why the result must not land; empty means that it may.
		stops string
		// report, status and reason are checked where they are set.
		report, status, reason string
		aside                  bool
	}{
		"nothing changed":                            {steps: []step{begin(first, "data.bin"), turn("done", "done"), collect(first)}, result: first, stops: "the repair changed nothing"},
		"nothing changed, on purpose":                {steps: []step{begin(first, "data.bin"), turn("done", keep), collect(first)}, result: first},
		"another file changed":                       {steps: []step{begin(first, "data.bin"), turn("done", "done"), collect(beside)}, result: beside, stops: unsolved},
		"the file changed":                           {steps: []step{begin(first, "data.bin"), turn("done", "done"), collect(decided)}, result: decided},
		"one of two kept":                            {steps: []step{begin(first, "other.bin", "data.bin"), turn("done", keepAsGiven+"other.bin"), collect(beside)}, result: beside, stops: unsolved},
		"a failed turn keeps nothing":                {steps: []step{begin(first, "data.bin"), turn("error", keep)}, result: beside, stops: unsolved, aside: true},
		"nor does a follow-up that does not say it":  {steps: []step{begin(first, "data.bin"), turn("error", keep), followUp(false), turn("done", "done"), collect(beside)}, result: beside, stops: unsolved},
		"a follow-up of a failed turn keeps it":      {steps: []step{begin(first, "data.bin"), turn("error", ""), followUp(false), turn("done", keep), collect(beside)}, result: beside},
		"a follow-up of a collected repair keeps it": {steps: []step{begin(first, "data.bin"), turn("done", "done"), collect(beside), followUp(false), turn("done", keep), collect(beside)}, result: beside},
		"a follow-up of work that landed":            {steps: []step{begin(first, "data.bin"), turn("done", "done"), collect(beside), followUp(true), turn("done", "more"), collect(beside)}, result: beside},
		"a second repair that never arrived": {
			steps:  []step{begin(first, "data.bin"), turn("done", "done"), collect(beside), begin(second, "data.bin", "more.bin"), turn("error", ""), followUp(false), turn("done", "done"), collect(beside)},
			result: beside, stops: unsolved,
		},
		"a file kept while a second repair never arrived": {
			steps:  []step{begin(first, "data.bin"), turn("done", "done"), collect(beside), begin(second, "data.bin", "more.bin"), turn("error", ""), followUp(false), turn("done", keep), collect(beside)},
			result: beside,
		},
		"a second repair replaces the first": {
			steps:  []step{begin(first, "data.bin"), turn("done", "done"), collect(beside), begin(second, "data.bin", "more.bin"), turn("done", "done"), collect(second)},
			result: second, stops: "the repair changed nothing",
		},
		"work that does not build on the repair": {steps: []step{begin(first, "data.bin"), turn("error", ""), followUp(false), turn("done", "done"), collect(elsewhere)}, result: elsewhere},
		"a silent repair keeps the report": {
			steps:  []step{turn("done", "the report"), begin(first, "data.bin"), turn("done", ""), collect(decided)},
			result: decided, report: "the report",
		},
		"a cancel during a second repair": {
			steps:  []step{turn("done", "the report"), begin(first, "data.bin"), turn("done", "repaired"), collect(beside), begin(second, "data.bin", "more.bin"), turn("canceled", "half"), over},
			result: beside, stops: unsolved, report: "repaired", status: "canceled", reason: "the job was canceled during the repair: a conflict in data.bin", aside: true,
		},
		"a repair that fails leaves the job done": {
			steps:  []step{turn("done", "the report"), begin(first, "data.bin"), turn("error", "it broke"), over},
			result: beside, stops: unsolved, report: "the report", status: "done", reason: "the repair did not finish (it broke): a conflict in data.bin", aside: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			j := &Job{ID: "sub_repair", Status: "running", Sync: &jobSync{}}
			for _, next := range row.steps {
				next(t, j)
			}
			if aside := j.Sync.setsAside(j.ID); aside != row.aside {
				t.Errorf("the checkout's work is set aside: %v", aside)
			}
			open, err := globalStore.pruneUndecided(context.Background(), j, root, row.result)
			if err != nil {
				t.Fatal(err)
			}
			got := ""
			if f := j.Sync.Repair.unsolved(j.ID, row.result, nil, open); f != nil {
				got = f.reason
			}
			if (got == "") != (row.stops == "") || !strings.Contains(got, row.stops) {
				t.Errorf("must not land: %q", got)
			}
			if row.report != "" && j.Report != row.report {
				t.Errorf("report = %q", j.Report)
			}
			if row.status != "" && (j.Sync.Pending.Status != row.status || j.Sync.Landing.Reason.Text != row.reason) {
				t.Errorf("status = %s, reason = %q", j.Sync.Pending.Status, j.Sync.Landing.Reason.Text)
			}
		})
	}
}
