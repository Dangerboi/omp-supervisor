package main

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func (e *syncEnv) applyArgs(prompt string) map[string]any {
	args := e.args(prompt)
	args["sync"] = map[string]any{"land": "apply"}
	return args
}

func (e *syncEnv) applying(args map[string]any) *Job {
	e.t.Helper()
	res, receipt := callTool(e.t, handleRun, args)
	if res.IsError {
		e.t.Fatalf("run: %v", receipt["__error_text"])
	}
	return e.job(receipt)
}

// atWork starts a job that applies and waits until its agent holds still in its checkout.
func (e *syncEnv) atWork(prompt string) *Job {
	e.t.Helper()
	job := e.applying(e.applyArgs(prompt + " [hold]"))
	e.held(job, 1)
	return job
}

func (e *syncEnv) read(name string) string {
	e.t.Helper()
	data, err := os.ReadFile(filepath.Join(e.repo, filepath.FromSlash(name)))
	if err != nil {
		return "missing"
	}
	return string(data)
}

func lines(changed map[int]string) string {
	var out strings.Builder
	for i := 1; i <= 12; i++ {
		line := "line " + string(rune('a'+i))
		if text, ok := changed[i]; ok {
			line = text
		}
		out.WriteString(line + "\n")
	}
	return out.String()
}

func TestAppliedWorkArrivesAsUncommittedEditsInTheFolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks and the executable bit")
	}
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "edit.txt", "one\n")
	writeRepoFile(t, e.repo, "drop.txt", "gone soon\n")
	writeRepoFile(t, e.repo, "old/name.txt", "a file that moves\nand keeps\nits lines\n")
	writeRepoFile(t, e.repo, "staged.txt", "one\n")
	writeRepoFile(t, e.repo, "tool.sh", "#!/bin/sh\n")
	start := commitAll(t, e.repo, "start")
	// Setup is not the job's work.
	e.configure(map[string]any{"setup": `echo built > setup.txt`, "check": `exit 1`})
	writeRepoFile(t, e.repo, "staged.txt", "staged\n")
	e.git("add", "staged.txt")
	index := e.git("ls-files", "-s")

	job := e.atWork("[write new.txt]")
	out := e.hostCheckout(job.ID)
	writeRepoFile(t, out, "edit.txt", "two\n")
	writeRepoFile(t, out, "staged.txt", "staged\nand the job's line\n")
	writeRepoFile(t, out, "bin.dat", "\x00\x01\xff\x00binary")
	writeRepoFile(t, out, "moved/name.txt", "a file that moves\nand keeps\nits lines\n")
	for _, name := range []string{"drop.txt", "old/name.txt"} {
		if err := os.Remove(filepath.Join(out, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(out, "tool.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("edit.txt", filepath.Join(out, "link")); err != nil {
		t.Fatal(err)
	}
	e.release(job)

	result := e.lands(job)
	view := landView(t, result)
	if view["apply"] != true || view["commit"] != nil || view["verified"] != false {
		t.Fatalf("landing %v", view)
	}
	for name, want := range map[string]string{
		"new.txt": "new.txt\n", "edit.txt": "two\n", "staged.txt": "staged\nand the job's line\n",
		"bin.dat": "\x00\x01\xff\x00binary", "moved/name.txt": "a file that moves\nand keeps\nits lines\n",
		"drop.txt": "missing", "old/name.txt": "missing", "setup.txt": "missing",
	} {
		if got := e.read(name); got != want {
			t.Errorf("%s holds %q, want %q", name, got, want)
		}
	}
	if _, err := os.Stat(filepath.Join(e.repo, "old")); !os.IsNotExist(err) {
		t.Errorf("the emptied folder stays: %v", err)
	}
	if info, err := os.Stat(filepath.Join(e.repo, "tool.sh")); err != nil || info.Mode()&0o111 == 0 {
		t.Errorf("tool.sh is not executable: %v", err)
	}
	if target, err := os.Readlink(filepath.Join(e.repo, "link")); err != nil || target != "edit.txt" {
		t.Errorf("link: %q, %v", target, err)
	}
	if got := e.git("ls-files", "-s"); got != index {
		t.Errorf("the index changed:\n%s", got)
	}
	if e.git("rev-parse", "HEAD") != start || e.git("rev-parse", "main") != start {
		t.Errorf("something was committed: %s", e.git("log", "--oneline", "-3"))
	}
	if refs := e.refs("refs/omp-supervisor/apply-" + job.ID); refs != "" {
		t.Errorf("refs left: %s", refs)
	}
}

func TestParentsEditsDuringTheJobAreKept(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "both.txt", lines(nil))
	writeRepoFile(t, e.repo, "other.txt", "one\n")
	writeRepoFile(t, e.repo, "staged.txt", "one\n")
	commitAll(t, e.repo, "start")
	job := e.atWork("")
	writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", lines(map[int]string{2: "the job's"}))
	writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{10: "the parent's"}))
	writeRepoFile(t, e.repo, "other.txt", "parent\n")
	writeRepoFile(t, e.repo, "staged.txt", "parent staged\n")
	e.git("add", "staged.txt")
	writeRepoFile(t, e.repo, "untracked.txt", "parent's\n")
	e.release(job)

	e.lands(job)
	if got, want := e.read("both.txt"), lines(map[int]string{2: "the job's", 10: "the parent's"}); got != want {
		t.Fatalf("both.txt holds %q", got)
	}
	if e.read("other.txt") != "parent\n" || e.read("untracked.txt") != "parent's\n" || e.git("show", ":staged.txt") != "parent staged" {
		t.Fatalf("status %q", e.git("status", "--porcelain"))
	}
}

func TestAppliedWorkReachesAFolderThatIsASubdirectoryOfALinkedWorktree(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "sub/a.txt", "one\n")
	writeRepoFile(t, e.repo, "top.txt", "one\n")
	commitAll(t, e.repo, "start")
	linked := filepath.Join(t.TempDir(), "linked")
	e.git("worktree", "add", "-q", "-b", "side", linked)
	writeRepoFile(t, linked, "sub/a.txt", "the parent's, uncommitted\n")
	args := e.applyArgs("[write new.txt]")
	args["cwd"] = filepath.Join(linked, "sub")
	e.lands(e.applying(args))
	got, err := os.ReadFile(filepath.Join(linked, "sub", "new.txt"))
	if err != nil || string(got) != "new.txt\n" {
		t.Fatalf("new.txt: %q, %v", got, err)
	}
	if status := syncRepoGit(t, linked, "status", "--porcelain", "-uall"); !strings.Contains(status, "?? sub/new.txt") || !strings.Contains(status, " M sub/a.txt") {
		t.Fatalf("status %q", status)
	}
	if e.git("status", "--porcelain", "-uall") != "" {
		t.Fatalf("the main worktree changed: %q", e.git("status", "--porcelain", "-uall"))
	}
}

func TestApplyWritesNothingWhenAFileIsInTheWay(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "a.txt", "one\n")
	commitAll(t, e.repo, "start")
	job := e.atWork("[write kept.txt]")
	writeRepoFile(t, e.hostCheckout(job.ID), "a.txt", "two\n")
	// Ignored in the folder only: no snapshot holds it, and nothing may overwrite it.
	exclude := filepath.Join(e.repo, ".git", "info", "exclude")
	if err := os.MkdirAll(filepath.Dir(exclude), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exclude, []byte("kept.txt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeRepoFile(t, e.repo, "kept.txt", "the user's secret notes\n")
	e.release(job)

	e.waits(job, "kept.txt")
	if e.read("kept.txt") != "the user's secret notes\n" || e.read("a.txt") != "one\n" {
		t.Fatalf("kept.txt %q, a.txt %q", e.read("kept.txt"), e.read("a.txt"))
	}
	if e.branchFile(job, "a.txt") != "two" {
		t.Fatal("the work is not on its branch")
	}
}

func TestAnEditBetweenSnapshotAndWriteStartsTheApplyOver(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "both.txt", lines(nil))
	commitAll(t, e.repo, "start")
	job := e.atWork("")
	writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", lines(map[int]string{2: "the job's"}))
	old := landStep
	writes := 0
	landStep = func(step string) {
		if step != "apply" {
			return
		}
		if writes++; writes == 1 {
			writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{10: "late"}))
		}
	}
	t.Cleanup(func() { landStep = old })
	e.release(job)

	e.lands(job)
	if got, want := e.read("both.txt"), lines(map[int]string{2: "the job's", 10: "late"}); got != want || writes != 2 {
		t.Fatalf("%d writes, both.txt holds %q", writes, got)
	}
}

func TestTwoAppliedJobsOfOneFolderGoOneAfterTheOther(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "both.txt", lines(nil))
	commitAll(t, e.repo, "start")
	first, second := e.atWork(""), e.applying(e.applyArgs("[hold]"))
	e.held(second, 2)
	writeRepoFile(t, e.hostCheckout(first.ID), "both.txt", lines(map[int]string{2: "first"}))
	writeRepoFile(t, e.hostCheckout(second.ID), "both.txt", lines(map[int]string{10: "second"}))
	var inside, most int
	old := landStep
	landStep = func(step string) {
		switch step {
		case "apply":
			inside++
			most = max(most, inside)
			time.Sleep(200 * time.Millisecond)
		case "applied":
			inside--
		}
	}
	t.Cleanup(func() { landStep = old })
	e.release(first)
	e.release(second)
	e.lands(first)
	e.lands(second)
	if got, want := e.read("both.txt"), lines(map[int]string{2: "first", 10: "second"}); got != want || most != 1 {
		t.Fatalf("%d at once, both.txt holds %q", most, got)
	}
}

func TestApplyConflictWritesNothingUntilTheAuthorSolvesIt(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "both.txt", "one\n")
	commitAll(t, e.repo, "start")
	// What the repair's checkout holds: the folder as it is now, uncommitted edits and new files too.
	e.onRepair(`cp untracked.txt "$HOME/saw"
grep -q "the parent's" both.txt || exit 7
[ "$(grep -c '^<<<<<<<' both.txt)" = 1 ] || exit 7
printf "the parent's\nthe job's\n" > both.txt`)
	job := e.atWork("")
	writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", "the job's\n")
	writeRepoFile(t, e.repo, "both.txt", "the parent's\n")
	writeRepoFile(t, e.repo, "untracked.txt", "new in the folder\n")
	old := landStep
	var before string
	landStep = func(step string) {
		if step == "apply" {
			before = e.read("both.txt")
		}
	}
	t.Cleanup(func() { landStep = old })
	e.release(job)

	result := e.lands(job)
	if before != "the parent's\n" || e.read("both.txt") != "the parent's\nthe job's\n" {
		t.Fatalf("before the write %q, after %q", before, e.read("both.txt"))
	}
	if landView(t, result)["tries"] != float64(1) || e.hostText("saw") != "new in the folder" {
		t.Fatalf("result %v, the repair saw %q", result, e.hostText("saw"))
	}
	var asked string
	for _, entry := range e.prompts() {
		if strings.Contains(entry["text"], "could not be applied") {
			asked = entry["text"]
		}
	}
	for _, want := range []string{"the folder you were started from", "both.txt", "Uncommitted edits there are included"} {
		if !strings.Contains(asked, want) {
			t.Errorf("prompt lacks %q: %s", want, asked)
		}
	}
}

func TestApplyConflictLeftUnsolvedLeavesTheFolderAlone(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "both.txt", "one\n")
	writeRepoFile(t, e.repo, "free.txt", "one\n")
	commitAll(t, e.repo, "start")
	e.onRepair(`echo again >> notes.txt`)
	job := e.atWork("")
	writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", "the job's\n")
	writeRepoFile(t, e.hostCheckout(job.ID), "free.txt", "the job's\n")
	writeRepoFile(t, e.repo, "both.txt", "the parent's\n")
	status := e.git("status", "--porcelain", "-uall")
	e.release(job)

	result := e.waits(job, "both.txt", "conflict")
	if e.read("both.txt") != "the parent's\n" || e.read("free.txt") != "one\n" || e.git("status", "--porcelain", "-uall") != status {
		t.Fatalf("the folder changed: %q", e.git("status", "--porcelain", "-uall"))
	}
	view := landView(t, result)
	if view["handed"] != true || view["tries"] != float64(2) || syncOf(t, result)["branch"] != "supervisor/"+job.ID {
		t.Fatalf("result %v", result)
	}
}

func TestAttachedWorkIsAppliedOnlyWhileItsSessionReads(t *testing.T) {
	old, fresh := applyWatchWait, applyWatchFresh
	t.Cleanup(func() { applyWatchWait, applyWatchFresh = old, fresh })
	applyWatchWait, applyWatchFresh = time.Second, 500*time.Millisecond
	read := func(t *testing.T, job *Job, session string, gone bool) {
		t.Helper()
		callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": session, "watcher_gone": gone})
	}
	start := func(t *testing.T) (*syncEnv, *Job) {
		e := newLandEnv(t)
		args := e.applyArgs("[write new.txt] [hold]")
		args["sync"] = map[string]any{"land": "apply", "attached": true}
		args["root_session_id"], args["parent_session_id"] = "parent", "parent"
		job := e.applying(args)
		e.held(job, 1)
		return e, job
	}
	t.Run("nobody reads", func(t *testing.T) {
		e, job := start(t)
		read(t, job, "someone else", false)
		e.release(job)
		e.waits(job, "session", "ended")
		if e.read("new.txt") != "missing" || e.branchFile(job, "new.txt") != "new.txt" {
			t.Fatal("the folder changed, or the work is not on its branch")
		}
	})
	t.Run("ended", func(t *testing.T) {
		e, job := start(t)
		// Its last read stays recent: only that it said it is ending counts.
		applyWatchFresh = time.Minute
		t.Cleanup(func() { applyWatchFresh = 500 * time.Millisecond })
		read(t, job, "parent", false)
		read(t, job, "parent", true)
		e.release(job)
		e.waits(job, "session", "ended")
		if e.read("new.txt") != "missing" {
			t.Fatal("applied after its session ended")
		}
	})
	t.Run("reads", func(t *testing.T) {
		e, job := start(t)
		e.release(job)
		// The first look comes only after the work is back, as after a restart of the hub.
		e.until("the work to be back", func() bool { status, phase := syncState(job); return phase == syncLanding || status != "running" })
		time.Sleep(300 * time.Millisecond)
		read(t, job, "parent", false)
		e.lands(job)
		if e.read("new.txt") != "new.txt\n" {
			t.Fatalf("new.txt %q", e.read("new.txt"))
		}
	})
}

func TestHubRestartWhileItAppliesSaysWhatIsLeft(t *testing.T) {
	for _, c := range []string{"nothing written", "all written", "half written"} {
		t.Run(c, func(t *testing.T) {
			e := newLandEnv(t)
			writeRepoFile(t, e.repo, "a.txt", "one\n")
			writeRepoFile(t, e.repo, "gone.txt", "one\n")
			commitAll(t, e.repo, "start")
			job := e.atWork("[write added.txt]")
			writeRepoFile(t, e.hostCheckout(job.ID), "a.txt", "two\n")
			if err := os.Remove(filepath.Join(e.hostCheckout(job.ID), "gone.txt")); err != nil {
				t.Fatal(err)
			}
			// The record a hub leaves that dies right before it writes.
			var record []byte
			old := landStep
			landStep = func(step string) {
				if step == "apply" && record == nil {
					data, err := os.ReadFile(filepath.Join(globalStore.dataDir, job.ID+".json"))
					if err != nil {
						t.Error(err)
					}
					record = data
				}
			}
			t.Cleanup(func() { landStep = old })
			e.release(job)
			e.lands(job)

			switch c {
			case "nothing written":
				e.git("checkout", "-q", "--", ".")
				e.git("clean", "-qfd")
			case "half written":
				e.git("checkout", "-q", "--", "a.txt", "gone.txt")
			}
			if err := os.WriteFile(filepath.Join(globalStore.dataDir, job.ID+".json"), record, 0o600); err != nil {
				t.Fatal(err)
			}
			reloaded := e.restart(job)
			if c != "half written" {
				e.lands(reloaded)
				if e.read("a.txt") != "two\n" || e.read("gone.txt") != "missing" || e.read("added.txt") != "added.txt\n" {
					t.Fatalf("a %q, gone %q, added %q", e.read("a.txt"), e.read("gone.txt"), e.read("added.txt"))
				}
				return
			}
			result := e.waits(reloaded, "restarted", "holds part")
			if e.read("a.txt") != "one\n" || e.read("added.txt") != "added.txt\n" {
				t.Fatal("the restart touched the folder")
			}
			partial, _ := landView(t, result)["partial"].(string)
			if !strings.Contains(partial, "added.txt") {
				t.Fatalf("partial %q", partial)
			}
			command := func(after string) string {
				_, rest, _ := strings.Cut(partial, after+", run `")
				found, _, _ := strings.Cut(rest, "`")
				return found
			}
			for _, step := range []struct{ name, a, gone, added string }{
				{"To finish", "two\n", "missing", "added.txt\n"},
				{"To undo", "one\n", "one\n", "missing"},
			} {
				runShell(t, command(step.name))
				if e.read("a.txt") != step.a || e.read("gone.txt") != step.gone || e.read("added.txt") != step.added {
					t.Fatalf("%s: a %q, gone %q, added %q", step.name, e.read("a.txt"), e.read("gone.txt"), e.read("added.txt"))
				}
			}
			if e.git("diff", "--cached", "--name-only") != "" {
				t.Fatal("the commands touched the index")
			}
		})
	}
}

func runShell(t *testing.T, command string) {
	t.Helper()
	if out, err := exec.Command("sh", "-c", command).CombinedOutput(); err != nil {
		t.Fatalf("%s: %v: %s", command, err, out)
	}
}

func TestACancelWhileTheSessionIsAwaitedIsNotTooLate(t *testing.T) {
	old, wait, step := applyWatchFresh, applyWatchWait, landStep
	t.Cleanup(func() { applyWatchFresh, applyWatchWait, landStep = old, wait, step })
	applyWatchWait = 3 * time.Second
	e := newLandEnv(t)
	args := e.args("[write added.txt]")
	args["sync"] = map[string]any{"land": "apply", "attached": true}
	args["root_session_id"], args["parent_session_id"] = "parent", "parent"
	job := e.applying(args)
	answered := make(chan map[string]any, 1)
	// The session stops looking once the result is merged, and the caller cancels while it is awaited.
	landStep = func(at string) {
		if at != "merged" {
			return
		}
		job.mu.Lock()
		job.Sync.seen = time.Time{}
		job.mu.Unlock()
		go func() {
			time.Sleep(500 * time.Millisecond)
			_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
			answered <- out
		}()
	}
	e.until("the job to end", func() bool {
		callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent"})
		status, phase := syncState(job)
		return status != "running" || phase == syncLanding
	})
	out := <-answered
	if reason, _ := out["reason"].(string); strings.Contains(reason, "too late") {
		t.Fatalf("nothing was written yet, but: %s", reason)
	}
	e.final(job)
	if e.read("added.txt") != "missing" {
		t.Fatalf("added %q", e.read("added.txt"))
	}
}

// A hub killed between linking its lock into place and removing the draft leaves one file under two
// names.
func TestADraftLeftByAKilledHubDoesNotReachTheLock(t *testing.T) {
	dir := t.TempDir()
	lock, draft := filepath.Join(dir, "index.lock"), filepath.Join(dir, "draft")
	if err := os.WriteFile(draft, []byte("held"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(draft, lock); err != nil {
		t.Skip("no hard links here")
	}
	err := placeLock(lock, draft, []byte("new"))
	if held, _ := os.ReadFile(lock); !errors.Is(err, fs.ErrExist) || string(held) != "held" {
		t.Fatalf("lock holds %q, %v", held, err)
	}
}

func TestASecondTryOfAnApplyIsToldOfTheFolder(t *testing.T) {
	e := newRepairEnv(t)
	writeRepoFile(t, e.repo, "both.txt", "one\n")
	commitAll(t, e.repo, "start")
	// The first repair changes nothing, so the author is asked again.
	e.onRepair(`[ -e "$HOME/tried" ] || { : > "$HOME/tried"; exit 0; }
printf "the parent's\nthe job's\n" > both.txt`)
	job := e.atWork("")
	writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", "the job's\n")
	writeRepoFile(t, e.repo, "both.txt", "the parent's\n")
	e.release(job)

	result := e.lands(job)
	var prompts []string
	for _, entry := range e.prompts() {
		if strings.Contains(entry["text"], "merged with your change") {
			prompts = append(prompts, entry["text"])
		}
	}
	if landView(t, result)["tries"] != float64(2) || len(prompts) != 2 {
		t.Fatalf("%d repair prompts, result %v", len(prompts), result)
	}
	if asked := prompts[1]; !strings.Contains(asked, "could not be applied to the folder") || !strings.Contains(asked, "Uncommitted edits there are included") {
		t.Fatalf("the second try was told: %s", asked)
	}
}
