package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// repoLanding prepares a landing on main: base makes the repository's files, job the job's change.
func repoLanding(t *testing.T, base, job func(dir string)) (repo string, at *target, commit string) {
	t.Helper()
	repo = newTestRepo(t)
	base(repo)
	from := commitAll(t, repo, "base")
	result := jobResult(t, repo, from, job)
	at = mustTarget(t, repo, "main")
	commit, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, repo, from, at.Tip, result)))
	if err != nil {
		t.Fatal(err)
	}
	return repo, at, commit
}

func linkFile(t *testing.T, target, path string) {
	t.Helper()
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
}

// folderToLink turns the folder d into a link to e, which holds the same file.
func folderToLink(t *testing.T) (string, *target, string) {
	return repoLanding(t, func(dir string) {
		writeRepoFile(t, dir, "d/x", "same\n")
		writeRepoFile(t, dir, "e/x", "same\n")
	}, func(dir string) {
		removeRepoFile(t, dir, "d")
		linkFile(t, "e", filepath.Join(dir, "d"))
	})
}

func twoFiles(t *testing.T) (string, *target, string) {
	return repoLanding(t, func(dir string) {
		writeRepoFile(t, dir, "config.local", "shipped\n")
		writeRepoFile(t, dir, "in/f", "1\n")
		writeRepoFile(t, dir, "out/f", "1\n")
	}, edit(t, map[string]string{"config.local": "changed\n", "in/f": "2\n", "out/f": "2\n"}))
}

func mustMove(t *testing.T, at *target, commit string) {
	t.Helper()
	if err := moveBranch(context.Background(), at, commit); err != nil {
		t.Fatal(err)
	}
}

func isLink(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink != 0
}

func TestCutMoveDeletesNothingThroughALink(t *testing.T) {
	repo, at, commit := folderToLink(t)
	dieAt(t, "files", nil, func() { _ = moveBranch(context.Background(), at, commit) })
	recoverCut(t, repo, at, commit)
	checkMoved(t, repo, commit, "")
	if !isLink(filepath.Join(repo, "d")) || readRepoFile(t, repo, "e/x") != "same\n" {
		t.Error("the link or what it points to is gone")
	}
}

func TestLinkBecomesAFolder(t *testing.T) {
	repo, at, commit := repoLanding(t, func(dir string) {
		writeRepoFile(t, dir, "e/x", "kept\n")
		linkFile(t, "e", filepath.Join(dir, "d"))
	}, func(dir string) {
		removeRepoFile(t, dir, "d")
		writeRepoFile(t, dir, "d/x", "new\n")
	})
	mustMove(t, at, commit)
	checkMoved(t, repo, commit, "")
	if isLink(filepath.Join(repo, "d")) || readRepoFile(t, repo, "e/x") != "kept\n" {
		t.Error("the folder was written through the link")
	}
}

func TestMoveLeavesFlaggedEditsAndTheirFlags(t *testing.T) {
	for flag, listed := range map[string]string{"--skip-worktree": "S config.local", "--assume-unchanged": "h config.local"} {
		t.Run(flag, func(t *testing.T) {
			repo, at, commit := twoFiles(t)
			syncRepoGit(t, repo, "update-index", flag, "config.local")
			writeRepoFile(t, repo, "config.local", "mine\n")
			if err := moveBranch(context.Background(), at, commit); err == nil {
				t.Fatal("moved over the edit")
			}
			if got := syncRepoGit(t, repo, "ls-files", "-v", "config.local"); got != listed {
				t.Errorf("flag: %q", got)
			}
			if readRepoFile(t, repo, "config.local") != "mine\n" || readRepoFile(t, repo, "in/f") != "1\n" || syncRepoGit(t, repo, "rev-parse", "main") != at.Tip {
				t.Error("something changed")
			}
		})
	}
}

func TestMoveKeepsASparseCheckout(t *testing.T) {
	for name, set := range map[string][]string{"cone": {"--cone", "in"}, "patterns": {"--no-cone", "/*", "!/out/"}} {
		for step, fails := range map[string]bool{"moves": false, "ref refused": true} {
			t.Run(name+" "+step, func(t *testing.T) {
				repo, at, commit := twoFiles(t)
				syncRepoGit(t, repo, append([]string{"sparse-checkout", "set"}, set...)...)
				onStep(t, "files", func() {
					if fails {
						writeRepoFile(t, repo, ".git/refs/heads/main.lock", "")
					}
				})
				if err := moveBranch(context.Background(), at, commit); (err != nil) != fails {
					t.Fatalf("moveBranch = %v", err)
				}
				removeRepoFile(t, repo, ".git/refs/heads/main.lock")
				want := commit
				if fails {
					want = at.Tip
				}
				checkMoved(t, repo, want, "")
				if _, err := os.Stat(filepath.Join(repo, "out", "f")); err == nil || syncRepoGit(t, repo, "ls-files", "-v", "out/f") != "S out/f" {
					t.Error("a file outside the sparse checkout was written or lost its mark")
				}
			})
		}
	}
}

func TestCutMoveOfAModeOrAConvertedFileIsFinished(t *testing.T) {
	for name, c := range map[string]struct {
		prepare   func(t *testing.T, repo string)
		base, job func(t *testing.T) func(string)
	}{
		"mode only": {
			base: func(t *testing.T) func(string) { return edit(t, map[string]string{"run": "#!/bin/sh\n"}) },
			job: func(t *testing.T) func(string) {
				return func(dir string) {
					if err := os.Chmod(filepath.Join(dir, "run"), 0o755); err != nil {
						t.Fatal(err)
					}
				}
			},
		},
		"CRLF in the repository": {
			prepare: func(t *testing.T, repo string) { syncRepoGit(t, repo, "config", "core.autocrlf", "true") },
			base:    func(t *testing.T) func(string) { return edit(t, map[string]string{"dos": "one\r\n"}) },
			job:     func(t *testing.T) func(string) { return edit(t, map[string]string{"dos": "two\r\n"}) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			repo, at, commit := repoLanding(t, c.base(t), c.job(t))
			if c.prepare != nil {
				c.prepare(t, repo)
			}
			dieAt(t, "files", nil, func() { _ = moveBranch(context.Background(), at, commit) })
			recoverCut(t, repo, at, commit)
			checkMoved(t, repo, commit, "")
		})
	}
}

func TestMoveLeavesASubmoduleFolderAlone(t *testing.T) {
	module := newTestRepo(t)
	writeRepoFile(t, module, "m", "one\n")
	one := commitAll(t, module, "one")
	writeRepoFile(t, module, "m", "two\n")
	two := commitAll(t, module, "two")
	repo, at, commit := repoLanding(t, func(dir string) {
		syncRepoGit(t, dir, "-c", "protocol.file.allow=always", "submodule", "add", "-q", module, "mod")
		syncRepoGit(t, filepath.Join(dir, "mod"), "checkout", "-q", one)
		syncRepoGit(t, dir, "add", "mod")
	}, func(dir string) {
		syncRepoGit(t, dir, "update-index", "--cacheinfo", "160000,"+two+",mod")
		// The folder of the job's worktree is empty, which keeps the entry as set.
		if err := os.Mkdir(filepath.Join(dir, "mod"), 0o755); err != nil && !os.IsExist(err) {
			t.Fatal(err)
		}
	})
	syncRepoGit(t, repo, "config", "submodule.recurse", "true")
	mustMove(t, at, commit)
	if got := syncRepoGit(t, repo, "rev-parse", "main:mod"); got != two {
		t.Fatalf("pointer %s", got)
	}
	if readRepoFile(t, repo, "mod/m") != "one\n" {
		t.Error("the submodule's files changed")
	}
}

func TestMoveWithASplitIndex(t *testing.T) {
	repo, at, commit := twoFiles(t)
	syncRepoGit(t, repo, "config", "core.splitIndex", "true")
	syncRepoGit(t, repo, "update-index", "--split-index")
	mustMove(t, at, commit)
	checkMoved(t, repo, commit, "")
}

func TestCaseOnlyRenameWhereNamesIgnoreCase(t *testing.T) {
	repo := newTestRepo(t)
	writeRepoFile(t, repo, "Name", "1\n")
	commitAll(t, repo, "name")
	syncRepoGit(t, repo, "config", "core.ignorecase", "true")
	// What a file system that ignores case shows under the new name.
	if err := os.Link(filepath.Join(repo, "Name"), filepath.Join(repo, "name")); err != nil {
		t.Fatal(err)
	}
	overlap, err := dirtyOverlap(context.Background(), mustTarget(t, repo, "main"), []string{"Name", "name"})
	if err != nil || len(overlap) != 0 {
		t.Fatalf("overlap %q, %v", overlap, err)
	}
}

func TestMoveOfABranchNobodyHasIgnoresAnotherWorktreesLock(t *testing.T) {
	repo, _, commit := moveOfEveryKind(t)
	syncRepoGit(t, repo, "switch", "-qc", "other")
	at := mustTarget(t, repo, "main")
	writeRepoFile(t, repo, ".git/index.lock", "")
	mustMove(t, at, commit)
	if got := syncRepoGit(t, repo, "rev-parse", "main"); got != commit {
		t.Fatalf("main at %s", got)
	}
}

func TestLandingRunsNoHookOfAnAbsoluteFolderInTheRepository(t *testing.T) {
	for _, place := range []string{"main worktree", "linked worktree"} {
		t.Run(place, func(t *testing.T) {
			repo := newTestRepo(t)
			ran := filepath.Join(t.TempDir(), "ran")
			writeScript(t, filepath.Join(repo, ".githooks", "pre-commit"), "exit 0\n")
			base := commitAll(t, repo, "hooks")
			holder := repo
			if place == "linked worktree" {
				holder = filepath.Join(t.TempDir(), "linked")
				syncRepoGit(t, repo, "worktree", "add", "-q", "-b", "linked", holder)
			}
			result := jobResult(t, repo, base, func(dir string) {
				writeScript(t, filepath.Join(dir, ".githooks", "pre-commit"), ": > "+shellQuote(ran)+"\n")
			})
			syncRepoGit(t, repo, "config", "core.hooksPath", filepath.Join(holder, ".githooks"))
			at := mustTarget(t, repo, "main")
			_, err := commitLanding(context.Background(), landOpts(t, at, mustMerge(t, repo, base, at.Tip, result)))
			if _, statErr := os.Stat(ran); statErr == nil {
				t.Fatal("the hook the job wrote ran here")
			}
			if err == nil || !strings.Contains(err.Error(), "hooks") {
				t.Fatalf("err %v", err)
			}
		})
	}
}

func TestMoveInLinkedMissingAndDoubleWorktrees(t *testing.T) {
	linked := func(t *testing.T) (repo, wt, commit string, at *target) {
		repo, _, commit = moveOfEveryKind(t)
		syncRepoGit(t, repo, "switch", "-qc", "other")
		wt = filepath.Join(t.TempDir(), "linked")
		syncRepoGit(t, repo, "worktree", "add", "-q", wt, "main")
		return repo, wt, commit, mustTarget(t, repo, "main")
	}
	t.Run("linked", func(t *testing.T) {
		_, wt, commit, at := linked(t)
		mustMove(t, at, commit)
		if syncRepoGit(t, wt, "rev-parse", "HEAD") != commit || untracked(t, wt) != "" {
			t.Fatalf("status %q", untracked(t, wt))
		}
	})
	for name, breakIt := range map[string]func(t *testing.T, repo, wt string){
		"missing": func(t *testing.T, _, wt string) { removeRepoFile(t, wt, "") },
		"two": func(t *testing.T, repo, _ string) {
			syncRepoGit(t, repo, "worktree", "add", "-q", "-f", filepath.Join(t.TempDir(), "second"), "main")
		},
	} {
		t.Run(name, func(t *testing.T) {
			repo, wt, commit, at := linked(t)
			breakIt(t, repo, wt)
			if err := moveBranch(context.Background(), at, commit); err == nil {
				t.Fatal("moved")
			}
			if got := syncRepoGit(t, repo, "rev-parse", "main"); got != at.Tip {
				t.Fatalf("main at %s", got)
			}
		})
	}
}

func TestMoveRefusesAFileInTheWay(t *testing.T) {
	for name, ignored := range map[string]bool{"untracked": false, "ignored": true, "untracked at the last moment": false} {
		t.Run(name, func(t *testing.T) {
			ignore := "other\n"
			if ignored {
				ignore = "new\n"
			}
			repo, at, commit := repoLanding(t,
				edit(t, map[string]string{".gitignore": ignore}),
				func(dir string) {
					writeRepoFile(t, dir, "new", "job\n")
					syncRepoGit(t, dir, "add", "-f", "new")
				})
			write := func() { writeRepoFile(t, repo, "new", "mine\n") }
			if name == "untracked at the last moment" {
				onStep(t, "head", write)
			} else {
				write()
			}
			if err := moveBranch(context.Background(), at, commit); err == nil {
				t.Fatal("moved over the file")
			}
			if readRepoFile(t, repo, "new") != "mine\n" || syncRepoGit(t, repo, "rev-parse", "main") != at.Tip {
				t.Error("the file or main changed")
			}
		})
	}
}

func TestFailedRecoveryLeavesNoIndexLock(t *testing.T) {
	repo, at, commit := moveOfEveryKind(t)
	dieAt(t, "files", nil, func() { _ = moveBranch(context.Background(), at, commit) })
	writeRepoFile(t, repo, ".git/refs/heads/main.lock", "")
	if err := tryRecover(repo, at, commit); err == nil {
		t.Fatal("recovered although main cannot move")
	}
	if _, err := os.Lstat(filepath.Join(repo, ".git", "index.lock")); err == nil {
		t.Fatal("index.lock is left")
	}
}

func TestFailedUndoSaysWhatIsLeft(t *testing.T) {
	repo, at, commit := moveOfEveryKind(t)
	onStep(t, "files", func() {
		writeRepoFile(t, repo, ".git/refs/heads/main.lock", "")
		writeRepoFile(t, repo, "a", "the user's\n")
	})
	err := moveBranch(context.Background(), at, commit)
	if err == nil || !strings.Contains(err.Error(), "may hold part of the landing") || !strings.Contains(err.Error(), "new/file") {
		t.Fatalf("moveBranch = %v", err)
	}
	if readRepoFile(t, repo, "a") != "the user's\n" {
		t.Error("the user's file changed")
	}
}

func TestUndoOfAMoveHasALimit(t *testing.T) {
	repo, at, commit := slowMove(t)
	old := landMoveLimit
	t.Cleanup(func() { landMoveLimit = old })
	landMoveLimit = time.Second
	onStep(t, "files", func() {
		syncRepoGit(t, repo, "config", "filter.slow.smudge", "sleep 40; cat")
		writeRepoFile(t, repo, ".git/refs/heads/main.lock", "")
	})
	syncRepoGit(t, repo, "config", "filter.slow.smudge", "cat")
	syncRepoGit(t, repo, "config", "filter.slow.clean", "cat")
	start := time.Now()
	if err := moveBranch(context.Background(), at, commit); err == nil {
		t.Fatal("the move did not fail")
	}
	if took := time.Since(start); took > 30*time.Second {
		t.Fatalf("the undo took %s", took)
	}
}

func TestHubStartDoesNotWaitForACutMove(t *testing.T) {
	e := newLandEnv(t)
	reached, release := make(chan struct{}), make(chan struct{})
	old := landStep
	t.Cleanup(func() { landStep = old })
	landStep = func(step string) {
		if step == "files" {
			close(reached)
			<-release
		}
	}
	job := e.run("[write new.txt]")
	await(t, "the files to be written", reached)
	landStep = func(string) {}
	// Another git holds the index, as the one a killed hub left running does.
	lock := filepath.Join(e.repo, ".git", "index.lock")
	_ = os.Remove(lock)
	writeRepoFile(t, e.repo, ".git/index.lock", "")
	dropLandLines()
	start := time.Now()
	reloaded := e.restart(job)
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the start waited %s", took)
	}
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	e.lands(reloaded)
	close(release)
}

// dropLandLines forgets the queues of landings, which die with a hub.
func dropLandLines() {
	commandQueues.Lock()
	defer commandQueues.Unlock()
	for key := range commandQueues.hosts {
		if strings.HasPrefix(key, landLine) {
			delete(commandQueues.hosts, key)
		}
	}
}
