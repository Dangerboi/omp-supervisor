package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
)

// syncResult is what one collection of a checkout brought back.
type syncResult struct {
	commit, branch, setup string
	changed, aside, built bool
	// onlyHere says the checkout holds work the result and extras do not carry.
	onlyHere             bool
	extras               int
	warnings, unfinished []string
}

// collectSync collects a job's work at its end, and then lands it or publishes the job.
func (s *JobStore) collectSync(j *Job) {
	ctx, cancel := context.WithTimeout(context.Background(), syncCollectLimit)
	defer cancel()
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending == nil {
		j.mu.Unlock()
		return
	}
	j.Sync.cancel = cancel
	machine, st := j.Machine, j.Sync.copyLocked()
	j.mu.Unlock()

	var result syncResult
	err := retryHost(ctx, j.ID, "collecting the work", func() error {
		target, err := syncTarget(machine)
		if err != nil {
			return err
		}
		if err := stopLeftAgent(ctx, j, target, &st); err != nil {
			return err
		}
		forgetUnsavedSession(ctx, j, target, &st)
		result, err = collectOnce(ctx, j, target, &st, false)
		return err
	})

	j.mu.Lock()
	if err == nil {
		j.recordResultLocked(result)
	}
	if j.Status != "running" || j.Sync.Pending == nil {
		// A second cancel already published the job. Say where the work is if it arrived anyway.
		if err == nil {
			j.Sync.Error = hostNote{}
			j.collectedLateLocked()
		}
		j.mu.Unlock()
		s.save(j)
		if err == nil {
			s.noticeLateWork(j)
		}
		return
	}
	if err != nil {
		j.Sync.Error = hostNote{machine, fmt.Sprintf("The work could not be collected: %s. It is still on %s in %s.", sanitizeSecretString(err.Error()), machine, st.Checkout)}
		log.Printf("job %s: %s", j.ID, j.Sync.Error.Text)
	} else if j.Sync.Pending.Status == "done" && j.Sync.Land != landBranch {
		if result.changed {
			land := s.startLandingLocked(j)
			j.mu.Unlock()
			s.save(j)
			land()
			return
		}
		// After a repair the landing that asked for it says what happened.
		if j.Sync.Landing == nil {
			j.Sync.Landing = &landState{State: landWaiting, Reason: hostNote{machine, "the job changed nothing"}}
		}
	}
	j.settleSyncLocked()
	j.mu.Unlock()
	s.publishSync(j)
}

// stopLeftAgent stops the omp that may still run in the job's checkout.
func stopLeftAgent(ctx context.Context, j *Job, target *remoteMachine, st *jobSync) error {
	if !st.HostLive {
		return nil
	}
	if err := stopHostAgent(ctx, target, st.CheckoutID, ""); err != nil {
		return err
	}
	st.HostLive = false
	j.mu.Lock()
	j.Sync.HostLive = false
	j.mu.Unlock()
	return nil
}

// collectOnce brings what the checkout holds into the source repository. late is a collection after
// the job's end, which may follow one that got part of the work: it fetches only what is missing,
// and succeeds only when a ref of the repository holds every commit.
func collectOnce(ctx context.Context, j *Job, target *remoteMachine, st *jobSync, late bool) (syncResult, error) {
	var result syncResult
	aside := st.setsAside(j.ID)
	root := st.gitRoot()
	var branch string
	collected, err := hostSyncCollect(ctx, target, st.RepoKey, st.CheckoutID, st.Base, func(found hostCollected, bundle io.Reader) (err error) {
		if aside {
			found, _ = setAside(found, st.Result)
		}
		if late {
			// With nothing new, fetching could only drop extra refs an earlier collection brought back.
			want := found.Extras
			if found.Changed {
				want = append(slices.Clone(want), found.Commit)
			}
			missing, err := unheldCommit(ctx, root, want)
			if err != nil {
				return err
			}
			// The setup commit is under a ref of its own, written below, so it only has to be there.
			if missing == "" && found.Changed && isObjectID(found.SetupBase) {
				have, err := gitCommit(ctx, root, found.SetupBase)
				if err != nil {
					return err
				}
				if have == "" {
					missing = found.SetupBase
				}
			}
			if missing == "" {
				return nil
			}
		}
		branch, err = readCollected(ctx, root, j.ID, found, bundle)
		return err
	})
	if err != nil {
		return result, err
	}
	if aside {
		collected, aside = setAside(collected, st.Result)
	}
	if collected.Changed && isObjectID(collected.SetupBase) {
		if _, err := gitOutput(ctx, root, nil, "update-ref", jobRef(j.ID, "setup"), collected.SetupBase); err != nil {
			return result, err
		}
	}
	// With no extras and no new result nothing was fetched; an earlier collection may have left some.
	if !late && len(collected.Extras) == 0 && branch == "" {
		if err := pruneExtras(ctx, root, j.ID, 0); err != nil {
			return result, err
		}
	}
	// Late, also where another ref holds the commit: the job names a branch of its own for its result.
	if collected.Changed && branch == "" && (!late || st.ResultBranch == "" || st.Result != collected.Commit) {
		if branch, err = setResult(ctx, root, j.ID, collected.Commit); err != nil {
			return result, err
		}
	}
	if late {
		want := collected.Extras
		// A setup commit alone is not the job's work.
		if collected.Commit != st.Base && collected.Commit != collected.SetupBase {
			want = append(slices.Clone(want), collected.Commit)
		}
		missing, err := unheldCommit(ctx, root, want)
		if err != nil {
			return result, err
		}
		if missing != "" {
			return result, fmt.Errorf("commit %s of the checkout is under no ref in %s", clipText(missing, 80), root)
		}
	}
	built, err := st.Repair.buildsOn(ctx, root, collected.Commit)
	if err != nil {
		return result, err
	}
	return syncResult{built: built, aside: aside, commit: collected.Commit, branch: branch, setup: collected.SetupBase, changed: collected.Changed, onlyHere: collected.OnlyHere, extras: len(collected.Extras), warnings: collected.Warnings, unfinished: collected.Unfinished}, nil
}

// recordResultLocked puts what a collection brought back on the job, and reports whether that closed
// a repair.
func (j *Job) recordResultLocked(result syncResult) (closed bool) {
	closed = j.closeRepairLocked(result.built)
	changed := result.changed || result.aside
	j.Sync.Changed, j.Sync.Extras = &changed, result.extras
	j.Sync.SetupBase, j.Sync.Unfinished = result.setup, result.unfinished
	if changed {
		j.Sync.Result = result.commit
		if result.branch != "" {
			j.Sync.ResultBranch = result.branch
		}
	}
	j.Sync.addWarningsLocked(j.Machine, result.warnings...)
	return closed
}

// readCollected fetches what a collection's bundle holds, and returns the branch it made for the result.
func readCollected(ctx context.Context, root, jobID string, found hostCollected, bundle io.Reader) (string, error) {
	commit := ""
	if found.Changed {
		have, err := gitCommit(ctx, root, found.Commit)
		if err != nil {
			return "", err
		}
		// After a reset below the snapshot or the setup commit the repository has the result already.
		if have == "" {
			commit = found.Commit
		}
	}
	// The setup commit may be in the bundle only, and no fetched ref need reach it: unbundling takes
	// everything.
	if found.SetupBase != "" {
		have, err := gitCommit(ctx, root, found.SetupBase)
		if err != nil {
			return "", err
		}
		if have == "" {
			// The stream can be read once, and fetchResult may need it too.
			held, err := os.CreateTemp("", "omp-sync-setup-*.bundle")
			if err != nil {
				return "", err
			}
			defer os.Remove(held.Name())
			defer held.Close()
			if err := runGit(ctx, root, nil, io.TeeReader(bundle, held), nil, "bundle", "unbundle", "-"); err != nil {
				return "", err
			}
			if _, err := held.Seek(0, io.SeekStart); err != nil {
				return "", err
			}
			bundle = held
		}
		if commit == "" && len(found.Extras) == 0 {
			return "", nil
		}
	}
	return fetchResult(ctx, root, jobID, commit, found.Extras, bundle)
}

// forgetUnsavedSession drops the id of a first job that did not end well when its omp saved no
// session under it, so nobody is offered to continue one.
func forgetUnsavedSession(ctx context.Context, j *Job, target *remoteMachine, st *jobSync) {
	j.mu.RLock()
	sessionID, first := j.SessionID, st.CheckoutID == j.ID
	done := st.Pending != nil && st.Pending.Status == "done"
	j.mu.RUnlock()
	if !first || done || !st.PickID || sessionID == "" {
		return
	}
	run, err := hostJobState(ctx, target, st.CheckoutID, sessionID)
	if err == nil && run.Saved != nil && !*run.Saved {
		j.mu.Lock()
		j.SessionID = ""
		j.mu.Unlock()
	}
}
