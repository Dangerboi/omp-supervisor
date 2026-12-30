package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMoveTakesAFileWhoseOnlyChangeIsItsTime(t *testing.T) {
	repo, at, commit := moveOfEveryKind(t)
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(filepath.Join(repo, "a"), later, later); err != nil {
		t.Fatal(err)
	}
	mustMove(t, at, commit)
	checkMoved(t, repo, commit, "")
}

func TestUserCommitThatTookTheLandingInCountsAsLanded(t *testing.T) {
	e := newLandEnv(t)
	onStep(t, "files", func() { e.git("commit", "-qm", "mine") })
	job := e.run("[write new.txt]")
	result := e.lands(job)
	if view := landView(t, result); view["commit"] != e.git("rev-parse", "main") {
		t.Fatalf("landing %v", view)
	}
	if status := e.git("status", "--porcelain"); status != "" || e.git("show", "main:new.txt") != "new.txt" {
		t.Fatalf("status %q", status)
	}
}

func TestMoveTakesBackOnlyWhatHeadDoesNotHold(t *testing.T) {
	for name, meanwhile := range map[string]func(t *testing.T, repo string){
		"a commit of one file": func(t *testing.T, repo string) {
			syncRepoGit(t, repo, "commit", "-qm", "mine", "--", "a")
		},
		"a commit on a new branch": func(t *testing.T, repo string) {
			syncRepoGit(t, repo, "switch", "-qc", "feature")
			syncRepoGit(t, repo, "commit", "-qm", "mine")
		},
	} {
		t.Run(name, func(t *testing.T) {
			repo, at, commit := moveOfEveryKind(t)
			onStep(t, "files", func() { meanwhile(t, repo) })
			if err := moveBranch(context.Background(), at, commit); err == nil {
				t.Fatal("moved")
			}
			if status := untracked(t, repo); status != "" {
				t.Fatalf("status %q", status)
			}
		})
	}
}

// failedUndo leaves a move whose ref was refused and whose files could not be taken back: the
// index is at the commit.
func failedUndo(t *testing.T, repo string, at *target, commit string) string {
	t.Helper()
	lock := ".git/refs/heads/" + at.Branch + ".lock"
	onStep(t, "files", func() {
		writeRepoFile(t, repo, lock, "")
		writeRepoFile(t, repo, "a", "the user's\n")
	})
	err := moveBranch(context.Background(), at, commit)
	var partial *landPartialError
	if !errors.As(err, &partial) {
		t.Fatalf("moveBranch = %v", err)
	}
	removeRepoFile(t, repo, lock)
	return err.Error()
}

func TestCommandsForAHalfDoneMoveWork(t *testing.T) {
	for name, finish := range map[string]bool{"finish": true, "undo": false} {
		t.Run(name+" with the index at the commit", func(t *testing.T) {
			repo, _, commit := moveOfEveryKind(t)
			// A name git allows and a shell would run.
			branch := "x;$(>pwned)"
			syncRepoGit(t, repo, "branch", "-m", "main", branch)
			at := mustTarget(t, repo, branch)
			writeRepoFile(t, repo, "unrelated", "staged\n")
			syncRepoGit(t, repo, "add", "unrelated")
			byHand(t, failedUndo(t, repo, at, commit), finish)
			// Finishing keeps an edit made since; undoing was asked to save it first.
			want, status := at.Tip, "A  unrelated"
			if finish {
				want, status = commit, " M a\nA  unrelated"
			}
			if got := syncRepoGit(t, repo, "rev-parse", "refs/heads/"+branch); got != want || untracked(t, repo) != status {
				t.Fatalf("at %s, status %q", got, untracked(t, repo))
			}
		})
		t.Run(name+" beside a new link", func(t *testing.T) {
			repo, at, commit := folderToLink(t)
			dieAt(t, "head", func() {
				removeRepoFile(t, repo, "d")
				linkFile(t, "e", filepath.Join(repo, "d"))
			}, func() { _ = moveBranch(context.Background(), at, commit) })
			_, err := finishMove(context.Background(), repo, "main", commit, at.Worktree)
			if err == nil {
				t.Fatal("no text")
			}
			byHand(t, err.Error(), finish)
			want := at.Tip
			if finish {
				want = commit
			}
			checkMoved(t, repo, want, "")
			if readRepoFile(t, repo, "e/x") != "same\n" {
				t.Error("the file the link points to changed")
			}
		})
	}
}

func TestAnUndecidedFileSurvivesARepairThatNeverStarted(t *testing.T) {
	e := newRepairEnv(t)
	repo := shellQuote(e.repo)
	cut := shellQuote(filepath.Join(e.host.Dir, "cut-sync_set"))
	// The first repair leaves the binary file; the second never reaches the checkout.
	e.onRepair(`if [ ! -e "$HOME/moved" ]; then : > "$HOME/moved"
printf 'again\n' > ` + repo + `/shared.txt; git -C ` + repo + ` commit -qam again; echo x >> notes.txt
echo 'connection reset' > ` + cut + `
else echo y >> notes.txt; fi`)
	job, _ := e.binaryAndText()
	e.until("the second repair to be set", func() bool { return e.ops("sync_set") >= 2 })
	callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	e.final(job)
	e.awaitTasks()
	e.uncut("sync_set")
	// The second conflict goes away.
	writeRepoFile(t, e.repo, "shared.txt", "one\n")
	theirs := commitAll(t, e.repo, "back")
	res, out := callTool(t, handleSteer, map[string]any{"job_id": job.ID, "text": "[write other.txt]"})
	if res.IsError {
		t.Fatalf("steer: %v", out)
	}
	e.handed(e.job(out), 2, "data.bin")
	if e.git("rev-parse", "main") != theirs {
		t.Fatalf("main moved: %s", e.git("log", "-p", "-1", "main"))
	}
}

// Where git runs the hooks of a commit the user makes in the job's worktree, a landing runs them
// too, and nowhere else.
func TestLandingRunsTheHooksTheUsersCommitWould(t *testing.T) {
	type place struct {
		main, linked, home, outside string
		marker                      string
	}
	hook := func(t *testing.T, p place, dir, tag string) {
		writeScript(t, filepath.Join(dir, "pre-commit"), "echo "+tag+" >> "+shellQuote(p.marker)+"\n")
	}
	path := func(t *testing.T, p place, dir, value string) { syncRepoGit(t, dir, "config", "core.hooksPath", value) }
	for name, c := range map[string]struct {
		linked bool // the job started in the linked worktree
		set    func(t *testing.T, p place)
	}{
		"unset":         {set: func(t *testing.T, p place) { hook(t, p, filepath.Join(p.main, ".git", "hooks"), "common") }},
		"unset, linked": {linked: true, set: func(t *testing.T, p place) { hook(t, p, filepath.Join(p.main, ".git", "hooks"), "common") }},
		"relative, tracked": {set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.main, ".hooks"), "tracked")
			commitAll(t, p.main, "hooks")
			path(t, p, p.main, ".hooks")
		}},
		"relative, ignored": {set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.main, "gen"), "main")
			path(t, p, p.main, "gen")
		}},
		"relative, ignored, only in the main worktree": {linked: true, set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.main, "gen"), "main")
			path(t, p, p.main, "gen")
		}},
		"relative, ignored, in the linked worktree": {linked: true, set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.linked, "gen"), "linked")
			path(t, p, p.main, "gen")
		}},
		"relative, out of the worktree": {set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.main, "..", "beside"), "beside")
			path(t, p, p.main, "../beside")
		}},
		"absolute, ignored, main worktree": {set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.main, "gen"), "main")
			path(t, p, p.main, filepath.Join(p.main, "gen"))
		}},
		"absolute, ignored, main worktree, job in a linked one": {linked: true, set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.main, "gen"), "main")
			path(t, p, p.main, filepath.Join(p.main, "gen"))
		}},
		"absolute, ignored, linked worktree": {linked: true, set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.linked, "gen"), "linked")
			path(t, p, p.main, filepath.Join(p.linked, "gen"))
		}},
		"absolute, outside": {linked: true, set: func(t *testing.T, p place) {
			hook(t, p, p.outside, "outside")
			path(t, p, p.main, p.outside)
		}},
		"under the home folder": {set: func(t *testing.T, p place) {
			hook(t, p, filepath.Join(p.home, "hooks"), "home")
			path(t, p, p.main, "~/hooks")
		}},
		"set for the linked worktree only": {linked: true, set: func(t *testing.T, p place) {
			hook(t, p, p.outside, "outside")
			syncRepoGit(t, p.main, "config", "extensions.worktreeConfig", "true")
			syncRepoGit(t, p.linked, "config", "--worktree", "core.hooksPath", p.outside)
		}},
		"nowhere": {set: func(t *testing.T, p place) { path(t, p, p.main, "none") }},
	} {
		t.Run(name, func(t *testing.T) {
			p := place{main: newTestRepo(t), linked: filepath.Join(t.TempDir(), "linked"), home: t.TempDir(), outside: t.TempDir(), marker: filepath.Join(t.TempDir(), "ran")}
			t.Setenv("HOME", p.home)
			writeRepoFile(t, p.main, ".gitignore", "gen/\n")
			commitAll(t, p.main, "ignore")
			syncRepoGit(t, p.main, "worktree", "add", "-q", "-b", "side", p.linked)
			c.set(t, p)
			root := p.main
			if c.linked {
				root = p.linked
			}
			syncRepoGit(t, root, "hook", "run", "--ignore-missing", "pre-commit")
			want, _ := os.ReadFile(p.marker)

			base := syncRepoGit(t, p.main, "rev-parse", "main")
			result := jobResult(t, p.main, base, edit(t, map[string]string{"job": "done\n"}))
			at := mustTarget(t, root, "main")
			// Making the job's commit ran the hooks as well.
			_ = os.Remove(p.marker)
			if _, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, root, base, at.Tip, result))); err != nil {
				t.Fatal(err)
			}
			got, _ := os.ReadFile(p.marker)
			if strings.TrimSpace(string(got)) != strings.TrimSpace(string(want)) {
				t.Fatalf("the landing ran %q, a commit of the user's runs %q", got, want)
			}
		})
	}
}
