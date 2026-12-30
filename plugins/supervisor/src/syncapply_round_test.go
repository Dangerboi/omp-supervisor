package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// started is a job that applies, whose agent holds still with its checkout ready to be written to.
func (e *syncEnv) started(files map[string]string) *Job {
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
	for name, command := range userCommands {
		for _, step := range []string{"apply", "write", "applied"} {
			t.Run(name+" at "+step, func(t *testing.T) {
				e := applyRepo(t)
				job := e.started(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
				var ran bool
				var said string
				onStep(t, step, func() {
					out, err := e.userGit(command...)
					ran, said = err == nil, out
				})
				e.release(job)
				e.lands(job)
				if ran || !strings.Contains(said, "index.lock") {
					t.Fatalf("git %s ran in the middle: %q", name, said)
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
}

// Before the lock is taken the user's command runs, and the apply takes the folder as it then is.
func TestAGitCommandOfTheUsersBeforeAnApplyIsRespected(t *testing.T) {
	for name, command := range userCommands {
		t.Run(name, func(t *testing.T) {
			e := applyRepo(t)
			job := e.started(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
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
	job := e.started(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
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
	e.held(job, 1)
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
			job := e.started(map[string]string{"a.txt": "two\n"})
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
	job := e.started(map[string]string{"dos.txt": "two\r\n", "v.up": "two\n"})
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
	applied := e.started(map[string]string{"applied.txt": "yes\n"})
	landed := e.run("[write landed.txt] [hold]")
	e.held(landed, 2)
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
			job := e.started(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"}), "new.txt": "new\n"})
			index := filepath.Join(applyDir(job.ID), "index")
			if c.then != nil {
				reached, release := make(chan struct{}), make(chan struct{})
				onStep(t, c.step, func() { close(reached); <-release })
				t.Cleanup(func() { close(release) })
				e.release(job)
				await(t, c.step, reached)
				landStep = func(string) {}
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
	job := e.started(map[string]string{"a.txt": "two\n", "z.slow": "two\n"})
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
	job := e.started(map[string]string{"both.txt": lines(map[int]string{2: "the job's", 10: "mine"})})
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
	e := newLandEnv(t)
	writeRepoFile(t, e.repo, ".gitattributes", "z.slow filter=slow\n")
	writeRepoFile(t, e.repo, "a.txt", "one\n")
	writeRepoFile(t, e.repo, "z.slow", "one\n")
	commitAll(t, e.repo, "start")
	e.git("config", "filter.slow.smudge", "false")
	e.git("config", "filter.slow.required", "true")
	e.git("config", "filter.slow.clean", "cat")
	job := e.started(map[string]string{"a.txt": "two\n", "z.slow": "two\n"})
	e.release(job)
	result := e.waits(job, "holds part")
	partial, _ := landView(t, result)["partial"].(string)
	if !strings.Contains(partial, "To undo") || e.refs("refs/omp-supervisor/apply-"+job.ID) == "" {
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
	job.mu.Lock()
	job.Sync.Landed = true
	job.mu.Unlock()
	globalStore.cleanCheckouts()
	if refs := e.refs("refs/omp-supervisor/apply-" + job.ID); refs != "" {
		t.Errorf("refs left: %s", refs)
	}
}
