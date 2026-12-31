package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// applyingWith is a job that applies, whose agent holds still with its checkout ready to be written to.
func (e *syncEnv) applyingWith(files map[string]string) *Job {
	e.t.Helper()
	job := e.atWork("")
	for name, content := range files {
		writeRepoFile(e.t, e.hostCheckout(job.ID), name, content)
	}
	return job
}

func (e *syncEnv) userGit(args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = e.repo
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=u", "GIT_AUTHOR_EMAIL=u@localhost", "GIT_COMMITTER_NAME=u", "GIT_COMMITTER_EMAIL=u@localhost")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// applyRepo has both.txt committed, and in the folder an uncommitted and a staged edit of the user's.
func applyRepo(t *testing.T) *syncEnv {
	t.Helper()
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "both.txt", lines(nil))
	writeRepoFile(t, e.repo, "staged.txt", "one\n")
	commitAll(t, e.repo, "start")
	e.git("branch", "other")
	writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{10: "mine"}))
	writeRepoFile(t, e.repo, "staged.txt", "staged\n")
	e.git("add", "staged.txt")
	return e
}

var userCommands = map[string][]string{
	"stash":  {"stash"},
	"switch": {"switch", "-q", "other"},
	"reset":  {"reset", "-q", "--hard"},
	"commit": {"commit", "-qm", "mine"},
	"add":    {"add", "both.txt"},
}

// A git command of the user's beside the check and the write fails, as beside another git command.
func TestNoGitCommandOfTheUsersRunsInsideAnApply(t *testing.T) {
	for _, step := range []string{"apply", "write", "applied"} {
		t.Run(step, func(t *testing.T) {
			e := applyRepo(t)
			job := e.applyingWith(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
			var ran bool
			var said string
			onStep(t, step, func() {
				out, err := e.userGit("stash")
				ran, said = err == nil, out
			})
			e.release(job)
			e.lands(job)
			if ran || !strings.Contains(said, "index.lock") {
				t.Fatalf("git stash ran in the middle: %q", said)
			}
			if got, want := e.read("both.txt"), lines(map[int]string{2: "the job's", 10: "mine"}); got != want || e.git("show", ":staged.txt") != "staged" {
				t.Fatalf("both.txt %q, status %q", got, e.git("status", "--porcelain"))
			}
			if _, err := os.Stat(filepath.Join(e.repo, ".git", "index.lock")); err == nil {
				t.Fatal("index.lock is left")
			}
		})
	}
}

// Before the lock is taken the user's command runs, and the apply takes the folder as it then is.
func TestAGitCommandOfTheUsersBeforeAnApplyIsRespected(t *testing.T) {
	for name, command := range userCommands {
		t.Run(name, func(t *testing.T) {
			e := applyRepo(t)
			job := e.applyingWith(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
			first := true
			onStep(t, "saved", func() {
				if first {
					first = false
					if out, err := e.userGit(command...); err != nil {
						t.Errorf("git %s: %s", name, out)
					}
				}
			})
			e.release(job)
			e.lands(job)
			got := e.read("both.txt")
			want := lines(map[int]string{2: "the job's", 10: "mine"})
			// A stash or a reset takes the user's line out again before the folder is looked at.
			if name == "stash" || name == "reset" {
				want = lines(map[int]string{2: "the job's"})
			}
			// The change went onto the branch the folder has left.
			if name == "switch" {
				want = lines(map[int]string{10: "mine"})
				if on := e.git("show", "main:both.txt") + "\n"; on != lines(map[int]string{2: "the job's"}) {
					t.Fatalf("main has both.txt %q", on)
				}
			}
			if got != want {
				t.Fatalf("both.txt %q, want %q", got, want)
			}
			if name == "stash" && !strings.Contains(e.git("stash", "show", "-p"), "+mine") {
				t.Fatal("the stash lost the user's line")
			}
		})
	}
}

func TestACancelDuringAnApplyThatStartsOverIsHeard(t *testing.T) {
	e := applyRepo(t)
	job := e.applyingWith(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
	first := true
	onStep(t, "apply", func() {
		if first {
			first = false
			writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{10: "late"}))
			callTool(t, handleCancel, map[string]any{"job_id": job.ID})
		}
	})
	e.release(job)
	result := e.final(job)
	reason, _ := landView(t, result)["reason"].(string)
	if !strings.Contains(reason, "cancel") || e.read("both.txt") != lines(map[int]string{10: "late"}) {
		t.Fatalf("reason %q, both.txt %q", reason, e.read("both.txt"))
	}
}

func TestASessionThatEndsBeforeTheWriteGetsNothing(t *testing.T) {
	e := newLandEnv(t)
	args := e.applyArgs("[write new.txt] [hold]")
	args["sync"] = map[string]any{"land": "apply", "attached": true}
	args["root_session_id"], args["parent_session_id"] = "parent", "parent"
	job := e.applying(args)
	e.holding(job, 1)
	read := func(gone bool) {
		callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "parent", "watcher_gone": gone})
	}
	read(false)
	onStep(t, "apply", func() { read(true) })
	e.release(job)
	e.waits(job, "session", "ended")
	if e.read("new.txt") != "missing" {
		t.Fatal("written after its session ended")
	}
}

func TestWhatGitWouldOnlyNoteInTheIndexIsNotReportedAsApplied(t *testing.T) {
	for name, c := range map[string]struct {
		prepare func(e *syncEnv)
		change  func(t *testing.T, checkout string)
		reason  string
	}{
		"outside the sparse checkout": {
			prepare: func(e *syncEnv) { e.git("sparse-checkout", "set", "--no-cone", "/*", "!/out/") },
			change:  func(t *testing.T, checkout string) { writeRepoFile(t, checkout, "out/f", "two\n") },
			reason:  "out/f",
		},
		"skip-worktree": {
			prepare: func(e *syncEnv) { e.git("update-index", "--skip-worktree", "out/f") },
			change:  func(t *testing.T, checkout string) { writeRepoFile(t, checkout, "out/f", "two\n") },
			reason:  "out/f",
		},
		"submodule": {
			change: func(t *testing.T, checkout string) {
				syncRepoGit(t, checkout, "update-index", "--add", "--cacheinfo", "160000,"+syncRepoGit(t, checkout, "rev-parse", "HEAD")+",mod")
				if err := os.MkdirAll(filepath.Join(checkout, "mod"), 0o755); err != nil {
					t.Fatal(err)
				}
				syncRepoGit(t, checkout, "commit", "-qm", "submodule")
			},
			reason: "mod",
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLandEnv(t)
			writeRepoFile(t, e.repo, "out/f", "one\n")
			writeRepoFile(t, e.repo, "a.txt", "one\n")
			commitAll(t, e.repo, "start")
			job := e.applyingWith(map[string]string{"a.txt": "two\n"})
			c.change(t, e.hostCheckout(job.ID))
			if c.prepare != nil {
				c.prepare(e)
			}
			status := e.git("status", "--porcelain")
			e.release(job)
			e.waits(job, c.reason)
			if e.read("a.txt") != "one\n" || e.git("status", "--porcelain") != status {
				t.Fatalf("the folder changed: a.txt %q, status %q", e.read("a.txt"), e.git("status", "--porcelain"))
			}
		})
	}
}

func TestApplyWritesConvertedFilesAndRenames(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "*.up filter=up\n")
	writeRepoFile(t, e.repo, "dos.txt", "one\r\n")
	writeRepoFile(t, e.repo, "Name.txt", "a file that is renamed\nby case only\n")
	writeRepoFile(t, e.repo, "v.up", "one\n")
	commitAll(t, e.repo, "start")
	e.git("config", "core.autocrlf", "true")
	e.git("config", "filter.up.smudge", "tr a-z A-Z")
	e.git("config", "filter.up.clean", "tr A-Z a-z")
	job := e.applyingWith(map[string]string{"dos.txt": "two\r\n", "v.up": "two\n"})
	syncRepoGit(t, e.hostCheckout(job.ID), "mv", "Name.txt", "name.txt")
	e.release(job)
	e.lands(job)
	if e.read("dos.txt") != "two\r\n" || e.read("v.up") != "TWO\r\n" || e.read("name.txt") == "missing" || e.read("Name.txt") != "missing" {
		t.Fatalf("dos %q, v.up %q, name %q", e.read("dos.txt"), e.read("v.up"), e.read("name.txt"))
	}
}

func TestAnApplyBesideALanding(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "a.txt", "one\n")
	commitAll(t, e.repo, "start")
	applied := e.applyingWith(map[string]string{"applied.txt": "yes\n"})
	landed := e.run("[write landed.txt] [hold]")
	e.holding(landed, 2)
	e.release(applied)
	e.release(landed)
	e.lands(applied)
	e.lands(landed)
	if e.read("applied.txt") != "yes\n" || e.read("landed.txt") != "landed.txt\n" || e.git("status", "--porcelain") != "?? applied.txt" {
		t.Fatalf("status %q", e.git("status", "--porcelain"))
	}
}

// cutAt runs a job that applies until it is at step, and takes the hub away there.
func cutAt(t *testing.T, e *syncEnv, job *Job, step string) *Job {
	t.Helper()
	reached, release := make(chan struct{}), make(chan struct{})
	first := true
	onStep(t, step, func() {
		if first {
			first = false
			close(reached)
			<-release
		}
	})
	// The old hub never goes on.
	t.Cleanup(func() { close(release) })
	e.release(job)
	await(t, step, reached)
	dropLandLines()
	return e.restart(job)
}

func TestAHubThatDiesDuringAnApplyFinishesIt(t *testing.T) {
	for name, c := range map[string]struct {
		step string
		then func(e *syncEnv)
		want string
	}{
		"record saved":    {step: "saved", want: "the job's"},
		"index locked":    {step: "apply", want: "the job's"},
		"about to write":  {step: "write", want: "the job's"},
		"written":         {step: "applied", want: "the job's"},
		"written, edited": {step: "applied", then: func(e *syncEnv) { writeRepoFile(e.t, e.repo, "both.txt", "the user's\n") }, want: "the user's"},
	} {
		t.Run(name, func(t *testing.T) {
			e := applyRepo(t)
			job := e.applyingWith(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"}), "new.txt": "new\n"})
			index := filepath.Join(applyDir(job.ID), "index")
			if c.then != nil {
				reached, _ := holdAt(t, c.step)
				e.release(job)
				await(t, c.step, reached)
				c.then(e)
				dropLandLines()
				job = e.restart(job)
			} else {
				job = cutAt(t, e, job, c.step)
			}
			view := landView(t, e.final(job))
			if view["state"] != "landed" {
				t.Fatalf("landing %v", view)
			}
			if !strings.Contains(e.read("both.txt"), c.want) || e.read("new.txt") != "new\n" {
				t.Fatalf("both.txt %q, new %q", e.read("both.txt"), e.read("new.txt"))
			}
			if _, err := os.Stat(filepath.Join(e.repo, ".git", "index.lock")); err == nil {
				t.Fatal("index.lock is left")
			}
			// The hub that died kept it under its data folder.
			e.until("the apply's index to go", func() bool { _, err := os.Stat(index); return os.IsNotExist(err) })
		})
	}
}

// The git of an apply goes on when its hub dies, and the next hub waits for it.
func TestARestartWaitsForTheGitThatStillWrites(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "z.slow filter=slow\n")
	writeRepoFile(t, e.repo, "a.txt", "one\n")
	writeRepoFile(t, e.repo, "z.slow", "one\n")
	commitAll(t, e.repo, "start")
	started := filepath.Join(t.TempDir(), "started")
	e.git("config", "filter.slow.smudge", ": > "+shellQuote(started)+"; sleep 3; cat")
	e.git("config", "filter.slow.clean", "cat")
	job := e.applyingWith(map[string]string{"a.txt": "two\n", "z.slow": "two\n"})
	e.release(job)
	e.until("git to write", func() bool { _, err := os.Stat(started); return err == nil })
	dropLandLines()
	reloaded := e.restart(job)
	e.lands(reloaded)
	if e.read("a.txt") != "two\n" || e.read("z.slow") != "two\n" || e.git("show", ":a.txt") != "one" {
		t.Fatalf("a %q, z %q", e.read("a.txt"), e.read("z.slow"))
	}
}

// An edit that arrives between the last look and the write makes git refuse; the apply starts over.
func TestARefusalOfGitStartsTheApplyOver(t *testing.T) {
	e := applyRepo(t)
	job := e.applyingWith(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
	first := true
	onStep(t, "write", func() {
		if first {
			first = false
			writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{10: "late"}))
		}
	})
	e.release(job)
	e.lands(job)
	if got, want := e.read("both.txt"), lines(map[int]string{2: "the job's", 10: "late"}); got != want {
		t.Fatalf("both.txt %q", got)
	}
}

func TestAKilledWriteIsReportedWithCommandsThatStayUntilTheCheckoutGoes(t *testing.T) {
	t.Setenv("SUPERVISOR_CHECKOUT_DAYS", "3")
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "z.slow filter=slow\n")
	writeRepoFile(t, e.repo, "a.txt", "one\n")
	writeRepoFile(t, e.repo, "z.slow", "one\n")
	commitAll(t, e.repo, "start")
	e.git("config", "filter.slow.smudge", "false")
	e.git("config", "filter.slow.required", "true")
	e.git("config", "filter.slow.clean", "cat")
	job := e.applyingWith(map[string]string{"a.txt": "two\n", "z.slow": "two\n"})
	e.release(job)
	result := e.waits(job, "holds part")
	partial, _ := landView(t, result)["partial"].(string)
	if !strings.Contains(partial, "To undo") || !strings.Contains(partial, "until the job's checkout is removed, about 3 days") || e.refs("refs/omp-supervisor/apply-"+job.ID) == "" {
		t.Fatalf("partial %q", partial)
	}
	e.git("config", "filter.slow.smudge", "cat")
	_, rest, _ := strings.Cut(partial, "To finish, run `")
	finish, _, _ := strings.Cut(rest, "`")
	runShell(t, finish)
	if e.read("a.txt") != "two\n" || e.read("z.slow") != "two\n" || e.git("diff", "--cached", "--name-only") != "" {
		t.Fatalf("a %q, z %q", e.read("a.txt"), e.read("z.slow"))
	}
	e.awaitTasks()
	ageJob(job, 4)
	globalStore.cleanCheckouts()
	if refs := e.refs("refs/omp-supervisor/apply-" + job.ID); refs != "" {
		t.Errorf("refs left: %s", refs)
	}
}

// Work of a folder that was switched meanwhile belongs to the branch it was started from.
func TestAppliedWorkGoesOntoItsStartBranchOnceTheFolderLeftIt(t *testing.T) {
	const inFolder = "may have been put into the folder or fitted to its files"
	clean := func(t *testing.T) *syncEnv {
		e := newLandEnv(t)
		writeRepoFile(t, e.repo, "both.txt", "one\n")
		commitAll(t, e.repo, "start")
		return e
	}
	leave := func(e *syncEnv) {
		e.git("checkout", "-q", "-b", "elsewhere")
		writeRepoFile(e.t, e.repo, "mine.txt", "uncommitted\n")
	}
	landed := func(t *testing.T, e *syncEnv, job *Job) map[string]any {
		t.Helper()
		view := landView(t, e.lands(job))
		if view["apply"] != nil || view["left_branch"] != true || view["branch"] != "main" || view["commit"] == nil {
			t.Fatalf("landing %v", view)
		}
		if got := e.git("show", "main:new.txt"); got != "new" {
			t.Fatalf("main has new.txt %q", got)
		}
		if e.git("log", "--format=%s", "main..elsewhere") != "" || e.read("new.txt") != "missing" || e.git("status", "--porcelain") != "?? mine.txt" {
			t.Fatalf("the folder changed: %q", e.git("status", "--porcelain"))
		}
		return view
	}
	started := func(t *testing.T) (*syncEnv, *Job) {
		e := clean(t)
		return e, e.applyingWith(map[string]string{"new.txt": "new\n"})
	}

	t.Run("before the job ends", func(t *testing.T) {
		e, job := started(t)
		leave(e)
		e.release(job)
		landed(t, e, job)
	})
	t.Run("with a check", func(t *testing.T) {
		e := clean(t)
		e.configure(map[string]any{"check": "test -e new.txt"})
		job := e.applyingWith(map[string]string{"new.txt": "new\n"})
		leave(e)
		e.release(job)
		if view := landed(t, e, job); view["verified"] != true {
			t.Fatalf("landing %v", view)
		}
	})
	t.Run("right before the write", func(t *testing.T) {
		e, job := started(t)
		var once sync.Once
		onStep(t, "saved", func() { once.Do(func() { leave(e) }) })
		e.release(job)
		landed(t, e, job)
	})
	t.Run("and the hub restarts while the branch moves", func(t *testing.T) {
		e, job := started(t)
		leave(e)
		landed(t, e, cutAt(t, e, job, "moved"))
	})
	t.Run("the edits it was started with stay out", func(t *testing.T) {
		e := clean(t)
		writeRepoFile(t, e.repo, "draft.txt", "a draft\n")
		job := e.applyingWith(map[string]string{"new.txt": "new\n"})
		if err := os.Remove(filepath.Join(e.repo, "draft.txt")); err != nil {
			t.Fatal(err)
		}
		leave(e)
		e.release(job)
		landed(t, e, job)
		if files := e.git("ls-tree", "--name-only", "main"); strings.Contains(files, "draft.txt") {
			t.Fatalf("main holds %s", files)
		}
	})
	t.Run("a conflict is repaired against the branch", func(t *testing.T) {
		e := clean(t)
		e.onRepair(`printf "both\n" > both.txt`)
		job := e.applyingWith(map[string]string{"both.txt": "the job's\n"})
		writeRepoFile(t, e.repo, "both.txt", "the branch's\n")
		e.git("commit", "-qam", "theirs")
		leave(e)
		e.release(job)
		e.lands(job)
		if prompts := e.repairPrompts(); len(prompts) != 1 || !strings.Contains(prompts[0], "could not be landed on main") {
			t.Fatalf("prompts %q", prompts)
		}
		if got := e.git("show", "main:both.txt"); got != "both" {
			t.Fatalf("main has both.txt %q", got)
		}
	})
	t.Run("the worktree is gone", func(t *testing.T) {
		e := clean(t)
		linked := filepath.Join(t.TempDir(), "linked")
		e.git("worktree", "add", "-q", "-b", "side", linked)
		args := e.applyArgs("[write new.txt] [hold]")
		args["cwd"] = linked
		job := e.applying(args)
		e.holding(job, 1)
		e.git("worktree", "remove", "--force", linked)
		e.release(job)
		e.lands(job)
		if got := e.git("show", "side:new.txt"); got != "new.txt" {
			t.Fatalf("side has new.txt %q", got)
		}
	})
	t.Run("the branch is gone", func(t *testing.T) {
		e, job := started(t)
		leave(e)
		e.git("branch", "-q", "-D", "main")
		e.release(job)
		e.waits(job, `branch "main" does not exist any more`)
	})
	t.Run("a job of no branch", func(t *testing.T) {
		e := clean(t)
		e.git("checkout", "-q", "--detach")
		job := e.applyingWith(map[string]string{"new.txt": "new\n"})
		e.release(job)
		if view := landView(t, e.lands(job)); view["apply"] != true || e.read("new.txt") != "new\n" {
			t.Fatalf("landing %v", view)
		}
		job = e.applyingWith(map[string]string{"later.txt": "later\n"})
		e.git("checkout", "-q", "-b", "elsewhere")
		e.release(job)
		e.waits(job, "detached HEAD")
	})
	switchAt := func(t *testing.T, e *syncEnv, step string, do func()) {
		var once sync.Once
		onStep(t, step, func() { once.Do(do) })
	}
	t.Run("while the folder is read", func(t *testing.T) {
		e, job := started(t)
		// The other branch has the job's change already, which says nothing about main.
		switchAt(t, e, "snapshot", func() {
			e.git("checkout", "-q", "-b", "elsewhere")
			writeRepoFile(t, e.repo, "new.txt", "new\n")
			commitAll(t, e.repo, "the same")
		})
		e.release(job)
		if view := landView(t, e.lands(job)); view["left_branch"] != true || e.git("show", "main:new.txt") != "new" {
			t.Fatalf("landing %v", view)
		}
	})
	t.Run("and the hub restarts before it wrote", func(t *testing.T) {
		e := clean(t)
		job := e.atWork("")
		if err := os.Remove(filepath.Join(e.hostCheckout(job.ID), "both.txt")); err != nil {
			t.Fatal(err)
		}
		reached, _ := holdAt(t, "saved")
		e.release(job)
		await(t, "saved", reached)
		dropLandLines()
		e.git("checkout", "-q", "--orphan", "elsewhere")
		e.git("symbolic-ref", "HEAD", "refs/heads/elsewhere")
		if err := os.Remove(filepath.Join(e.repo, "both.txt")); err != nil {
			t.Fatal(err)
		}
		if view := landView(t, e.lands(e.restart(job))); view["apply"] != nil {
			t.Fatalf("landing %v", view)
		}
		if files := e.git("ls-tree", "--name-only", "main"); strings.Contains(files, "both.txt") {
			t.Fatalf("main holds %s", files)
		}
	})
	t.Run("and a restart leaves the folder unlocked", func(t *testing.T) {
		e, job := started(t)
		reached, _ := holdAt(t, "apply")
		e.release(job)
		await(t, "apply", reached)
		dropLandLines()
		e.git("symbolic-ref", "HEAD", "refs/heads/elsewhere")
		e.git("update-ref", "refs/heads/elsewhere", "main")
		e.lands(e.restart(job))
		if _, err := os.Stat(filepath.Join(e.repo, ".git", "index.lock")); err == nil {
			t.Fatal("index.lock is left")
		}
	})
	t.Run("work a repair fitted to the folder waits, and so does its follow-up", func(t *testing.T) {
		e := clean(t)
		e.onRepair(`printf "my draft\nthe job's\n" > both.txt; : > "$HOME/repairing"; while [ ! -e "$HOME/go-on" ]; do sleep 0.05; done`)
		job := e.atWork("")
		writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", "the job's\n")
		writeRepoFile(t, e.repo, "both.txt", "my draft\n")
		tip := e.git("rev-parse", "main")
		e.release(job)
		e.waitFile("repairing")
		// Without the draft in the folder nothing would conflict any more.
		e.git("checkout", "-q", "--", "both.txt")
		e.git("checkout", "-q", "-b", "elsewhere")
		e.hostFile("go-on", "")
		e.waits(job, inFolder)
		next := e.job(e.steer(job, "[write second.txt]"))
		e.waits(next, inFolder)
		if e.git("rev-parse", "main") != tip {
			t.Fatalf("main moved: %s", e.git("show", "main"))
		}
		e.git("checkout", "-q", "main")
		e.lands(e.job(e.steer(next, "[write third.txt]")))
		if e.read("second.txt") != "second.txt\n" || e.read("third.txt") != "third.txt\n" || !strings.Contains(e.read("both.txt"), "the job's") {
			t.Fatalf("back on main the folder has %q", e.read("both.txt"))
		}
	})
	t.Run("an author who rewrites the commit of a repair changes nothing about that", func(t *testing.T) {
		e := clean(t)
		e.onRepair(`printf "both\n" > both.txt; git add -A; git commit -q --amend -m mine; : > "$HOME/repairing"; while [ ! -e "$HOME/go-on" ]; do sleep 0.05; done`)
		job := e.atWork("")
		writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", "the job's\n")
		writeRepoFile(t, e.repo, "both.txt", "my draft\n")
		writeRepoFile(t, e.repo, "private.txt", "mine\n")
		e.release(job)
		e.waitFile("repairing")
		e.git("checkout", "-q", "-b", "elsewhere")
		e.hostFile("go-on", "")
		e.waits(job, inFolder)
		if files := e.git("ls-tree", "--name-only", "main"); strings.Contains(files, "private.txt") {
			t.Fatalf("main holds %s", files)
		}
	})
	t.Run("work handed to the parent counts as in the folder", func(t *testing.T) {
		e := clean(t)
		e.configure(map[string]any{"repair_tries": 0})
		job := e.applyingWith(map[string]string{"both.txt": "the job's\n", "unwanted.txt": "no\n"})
		writeRepoFile(t, e.repo, "both.txt", "my draft\n")
		e.release(job)
		e.waits(job, "conflict")
		e.git("checkout", "-q", "--", "both.txt")
		e.git("checkout", "-q", "-b", "elsewhere")
		e.waits(e.job(e.steer(job, "[write second.txt]")), inFolder)
	})
	t.Run("a follow-up with nothing for the branch does not claim that it has the work", func(t *testing.T) {
		e, job := started(t)
		e.release(job)
		e.lands(job)
		e.git("checkout", "-q", "-b", "elsewhere")
		view, _ := syncOf(t, e.final(e.job(e.steer(job, "a question"))))["landing"].(map[string]any)
		if reason := fmt.Sprint(view["reason"]); strings.Contains(reason, "already holds") || view["state"] == "landed" {
			t.Fatalf("landing %v", view)
		}
	})
	t.Run("a draft that the job and the branch both moved stays out", func(t *testing.T) {
		e := clean(t)
		writeRepoFile(t, e.repo, "d/a.txt", lines(nil))
		writeRepoFile(t, e.repo, "d/b.txt", lines(map[int]string{1: "b"}))
		commitAll(t, e.repo, "a folder")
		writeRepoFile(t, e.repo, "d/x.txt", lines(map[int]string{1: "x", 5: "private"}))
		job := e.atWork("")
		if err := os.Rename(filepath.Join(e.hostCheckout(job.ID), "d", "x.txt"), filepath.Join(e.hostCheckout(job.ID), "d", "y.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(e.repo, "d", "x.txt")); err != nil {
			t.Fatal(err)
		}
		e.git("mv", "d", "e")
		commitAll(t, e.repo, "renamed")
		e.git("checkout", "-q", "-b", "elsewhere")
		e.release(job)
		e.waits(job, "uncommitted edits you had when it started")
	})
	t.Run("a draft in a file the branch renamed stays out", func(t *testing.T) {
		e := clean(t)
		writeRepoFile(t, e.repo, "both.txt", lines(nil))
		commitAll(t, e.repo, "lines")
		writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{5: "my draft"}))
		job := e.applyingWith(map[string]string{"both.txt": lines(map[int]string{5: "my draft, by the job"})})
		e.git("checkout", "-q", "--", "both.txt")
		e.git("mv", "both.txt", "moved.txt")
		commitAll(t, e.repo, "renamed")
		e.git("checkout", "-q", "-b", "elsewhere")
		e.release(job)
		e.waits(job, "uncommitted edits you had when it started", "both.txt")
	})
	t.Run("a draft in a file the job renamed stays out", func(t *testing.T) {
		e := clean(t)
		writeRepoFile(t, e.repo, "both.txt", lines(nil))
		commitAll(t, e.repo, "lines")
		writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{5: "my draft"}))
		job := e.atWork("")
		if err := os.Remove(filepath.Join(e.hostCheckout(job.ID), "both.txt")); err != nil {
			t.Fatal(err)
		}
		writeRepoFile(t, e.hostCheckout(job.ID), "moved.txt", lines(map[int]string{5: "my draft, by the job"}))
		e.git("checkout", "-q", "--", "both.txt")
		e.git("checkout", "-q", "-b", "elsewhere")
		e.release(job)
		e.waits(job, "uncommitted edits you had when it started", "both.txt")
	})
	t.Run("a follow-up of work the folder has waits", func(t *testing.T) {
		e, job := started(t)
		tip := e.git("rev-parse", "main")
		e.release(job)
		e.lands(job)
		// The user drops it, which no commit of a follow-up may undo.
		if err := os.Remove(filepath.Join(e.repo, "new.txt")); err != nil {
			t.Fatal(err)
		}
		e.git("checkout", "-q", "-b", "elsewhere")
		next := e.job(e.steer(job, "[write second.txt]"))
		e.waits(next, inFolder)
		if e.git("rev-parse", "main") != tip || e.branchFile(next, "second.txt") != "second.txt" {
			t.Fatal("main moved, or the work is not on its branch")
		}
	})
	t.Run("a follow-up of work the branch has lands there as well", func(t *testing.T) {
		e, job := started(t)
		leave(e)
		e.release(job)
		landed(t, e, job)
		e.lands(e.job(e.steer(job, "[write second.txt]")))
		if first, second := e.git("show", "main:new.txt"), e.git("show", "main:second.txt"); first != "new" || second != "second.txt" {
			t.Fatalf("main has %q and %q", first, second)
		}
		// Then into the folder, which is back, and from there on never onto the branch.
		e.git("checkout", "-q", "main")
		third := e.job(e.steer(job, "[write third.txt]"))
		e.lands(third)
		if e.read("third.txt") != "third.txt\n" {
			t.Fatal("the folder has no third.txt")
		}
		e.git("checkout", "-q", "elsewhere")
		e.waits(e.job(e.steer(third, "[write fourth.txt]")), inFolder)
	})
	t.Run("a write that a restart cut off counts as in the folder", func(t *testing.T) {
		e, job := started(t)
		e.waits(e.job(e.steer(cutAndLeave(t, e, job), "[write second.txt]")), inFolder)
	})
	t.Run("the worktree goes meanwhile", func(t *testing.T) {
		for _, step := range []string{"snapshot", "merged", "saved"} {
			e := clean(t)
			linked := filepath.Join(t.TempDir(), "linked")
			e.git("worktree", "add", "-q", "-b", "side", linked)
			args := e.applyArgs("[write new.txt]")
			args["cwd"] = linked
			switchAt(t, e, step, func() { e.git("worktree", "remove", "--force", linked) })
			e.lands(e.applying(args))
			if got := e.git("show", "side:new.txt"); got != "new.txt" {
				t.Fatalf("%s: side has new.txt %q", step, got)
			}
		}
	})
	t.Run("the session ends during the check", func(t *testing.T) {
		e := clean(t)
		e.configure(map[string]any{"check": landBlocked})
		args := e.applyArgs("[write new.txt] [hold]")
		args["sync"] = map[string]any{"land": "apply", "attached": true}
		args["parent_session_id"], args["root_session_id"] = "lead", "lead"
		job, tip := e.applying(args), e.git("rev-parse", "main")
		read := func(gone bool) {
			callTool(t, handleEvents, map[string]any{"job_id": job.ID, "watcher_session_id": "lead", "watcher_gone": gone})
		}
		read(false)
		e.holding(job, 1)
		leave(e)
		read(false)
		e.release(job)
		e.until("the check", func() bool { return e.lines("checks") == 1 })
		read(true)
		e.hostFile("go", "")
		e.waits(job, landSessionEnded)
		if e.git("rev-parse", "main") != tip {
			t.Fatalf("main moved: %s", e.git("log", "--format=%s", "main"))
		}
	})
}

// An ovnfs checkout has its git directory elsewhere, and nothing in it says where its files are.
func TestWorkLandsInAFolderWithItsGitDirectoryElsewhere(t *testing.T) {
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, "a.txt", "one\n")
	commitAll(t, e.repo, "start")
	gitDir := filepath.Join(t.TempDir(), "state")
	e.git("init", "-q", "--separate-git-dir="+gitDir)
	if out, err := e.userGit("config", "--get", "core.worktree"); err == nil {
		t.Fatalf("git notes the folder: %s", out)
	}
	writePrivateRepos(t, map[string]any{gitDir: map[string]any{"enabled": true}})
	e.lands(e.run("[write new.txt]"))
	if e.read("new.txt") != "new.txt\n" || e.git("show", "main:new.txt") != "new.txt" || e.git("status", "--porcelain") != "" {
		t.Fatalf("new.txt %q, status %q", e.read("new.txt"), e.git("status", "--porcelain"))
	}
}

// cutAndLeave has the hub die in the write, with nothing written yet, and the folder leave its branch before the next.
func cutAndLeave(t *testing.T, e *syncEnv, job *Job) *Job {
	t.Helper()
	reached, _ := holdAt(t, "write")
	e.release(job)
	await(t, "write", reached)
	dropLandLines()
	if err := os.Remove(filepath.Join(e.repo, ".git", "index.lock")); err != nil {
		t.Fatal(err)
	}
	e.git("checkout", "-q", "-b", "elsewhere")
	reloaded := e.restart(job)
	e.final(reloaded)
	return reloaded
}

// The user's uncommitted edits can sit in a file that a turn of the job moved, or that git finds under another name.
func TestADraftNeverLandsUnderAnotherName(t *testing.T) {
	start := func(t *testing.T, prompt string, prepare func(e *syncEnv)) (*syncEnv, *Job) {
		e := newLandEnv(t)
		writeRepoFile(t, e.repo, "both.txt", lines(nil))
		writeRepoFile(t, e.repo, "config.txt", "one\n")
		commitAll(t, e.repo, "start")
		prepare(e)
		job := e.run(prompt + " [hold]")
		e.holding(job, 1)
		return e, job
	}
	remove := func(t *testing.T, dir, name string) {
		t.Helper()
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	guarded := func(t *testing.T, e *syncEnv, job *Job) {
		t.Helper()
		e.waits(job, "uncommitted edits you had when it started")
		if out, _ := e.userGit("grep", "private", "main"); out != "" {
			t.Fatalf("main holds %s", out)
		}
	}
	t.Run("restored by a follow-up", func(t *testing.T) {
		draft := lines(map[int]string{5: "private"})
		e, job := start(t, "", func(e *syncEnv) { writeRepoFile(t, e.repo, "both.txt", draft) })
		e.git("checkout", "-q", "--", "both.txt")
		writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", lines(map[int]string{5: "private", 11: "the job's"}))
		e.release(job)
		e.lands(job)
		writeRepoFile(t, e.repo, "both.txt", lines(map[int]string{4: "near", 6: "near", 11: "changed"}))
		e.git("mv", "both.txt", "moved.txt")
		commitAll(t, e.repo, "renamed")
		next := e.job(e.steer(job, "[write other.txt] [hold]"))
		e.holding(next, 2)
		writeRepoFile(t, e.hostCheckout(job.ID), "both.txt", draft)
		e.release(next)
		guarded(t, e, next)
	})
	t.Run("onto a name an earlier turn freed", func(t *testing.T) {
		e, job := start(t, "", func(e *syncEnv) { writeRepoFile(t, e.repo, "draft.txt", lines(map[int]string{5: "private"})) })
		remove(t, e.hostCheckout(job.ID), "config.txt")
		e.release(job)
		e.lands(job)
		next := e.job(e.steer(job, "[hold]"))
		e.holding(next, 2)
		if err := os.Rename(filepath.Join(e.hostCheckout(job.ID), "draft.txt"), filepath.Join(e.hostCheckout(job.ID), "config.txt")); err != nil {
			t.Fatal(err)
		}
		e.release(next)
		guarded(t, e, next)
	})
	t.Run("moved and mostly rewritten, without a conflict", func(t *testing.T) {
		e, job := start(t, "", func(e *syncEnv) { writeRepoFile(t, e.repo, "draft.txt", "private\n") })
		remove(t, e.hostCheckout(job.ID), "draft.txt")
		writeRepoFile(t, e.hostCheckout(job.ID), "moved.txt", "private\n"+strings.Repeat(lines(nil), 3))
		e.release(job)
		guarded(t, e, job)
	})
	t.Run("after setup or a turn with nothing to land moved it", func(t *testing.T) {
		e := newLandEnv(t)
		e.configure(map[string]any{"setup": "mv draft.txt gen.txt"})
		writeRepoFile(t, e.repo, "draft.txt", "private\n")
		job := e.run("[hold]")
		e.holding(job, 1)
		remove(t, e.hostCheckout(job.ID), "gen.txt")
		writeRepoFile(t, e.hostCheckout(job.ID), "moved.txt", "private\n"+strings.Repeat(lines(nil), 3))
		e.release(job)
		guarded(t, e, job)

		e, job = start(t, "", func(e *syncEnv) { writeRepoFile(t, e.repo, "draft.txt", "private\n") })
		remove(t, e.hostCheckout(job.ID), "draft.txt")
		e.release(job)
		e.waits(job, "already holds")
		next := e.job(e.steer(job, "[hold]"))
		e.holding(next, 2)
		writeRepoFile(t, e.hostCheckout(job.ID), "moved.txt", "private\n"+strings.Repeat(lines(nil), 3))
		e.release(next)
		guarded(t, e, next)
	})
	t.Run("of a start without a commit", func(t *testing.T) {
		e := newLandEnv(t)
		e.git("checkout", "-q", "--orphan", "fresh")
		writeRepoFile(t, e.repo, "app.txt", "app\n")
		writeRepoFile(t, e.repo, "draft.txt", "private\n")
		job := e.run("[hold]")
		e.holding(job, 1)
		e.git("add", "app.txt")
		e.git("commit", "-qm", "first", "--", "app.txt")
		remove(t, e.hostCheckout(job.ID), "draft.txt")
		writeRepoFile(t, e.hostCheckout(job.ID), "moved.txt", "private\n"+strings.Repeat(lines(nil), 3))
		e.release(job)
		e.waits(job, "uncommitted edits you had when it started")
	})
	t.Run("edits committed since hold nothing back", func(t *testing.T) {
		e, job := start(t, "[write new.txt]", func(e *syncEnv) { writeRepoFile(t, e.repo, "both.txt", "no draft any more\n") })
		commitAll(t, e.repo, "taken")
		remove(t, e.hostCheckout(job.ID), "both.txt")
		e.release(job)
		e.lands(job)
		if files := e.git("ls-tree", "--name-only", "main"); strings.Contains(files, "both.txt") || !strings.Contains(files, "new.txt") {
			t.Fatalf("main holds %s", files)
		}
	})
	t.Run("a conflict beside a draft the job left alone is repaired", func(t *testing.T) {
		e, job := start(t, "", func(e *syncEnv) { writeRepoFile(t, e.repo, "draft.txt", "private\n") })
		e.onRepair(`printf "both\n" > config.txt`)
		writeRepoFile(t, e.hostCheckout(job.ID), "config.txt", "the job's\n")
		writeRepoFile(t, e.repo, "config.txt", "the branch's\n")
		e.git("commit", "-qm", "theirs", "--", "config.txt")
		e.release(job)
		e.lands(job)
		if e.git("show", "main:config.txt") != "both" || e.git("ls-tree", "--name-only", "main", "draft.txt") != "" {
			t.Fatalf("main holds %s", e.git("ls-tree", "--name-only", "main"))
		}
	})
}
