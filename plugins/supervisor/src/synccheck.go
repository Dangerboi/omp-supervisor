package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
)

// The steps of a check, by the keys of the repository's configuration.
const (
	stepSetup = "setup"
	stepCheck = "check"

	setupStepName = "the setup of the check"
	maxTipChecks  = 256
)

// checkFailure is the step of a check that failed and what to say of it. Zero means both passed.
type checkFailure struct{ step, why string }

// dropCheckRef removes the ref that held the commit a job's check was sent.
func dropCheckRef(ctx context.Context, root, jobID string) {
	if err := dropSnapshot(context.WithoutCancel(ctx), root, landCheckStem+jobID); err != nil {
		log.Printf("job %s: the ref of the checked commit could not be removed: %v", jobID, err)
	}
}

// checkLanding runs setup and check in a checkout of the combined commit on the job's host. nil
// means both passed. A failure is the author's to fix only when the branch tip passes by itself.
// distrusted says instead that a command the hub proposed failed by itself: st no longer runs it,
// and the change has to be merged anew.
func (s *JobStore) checkLanding(ctx context.Context, j *Job, st *jobSync, root, tip, tree, combined string) (failed *landOutcome, distrusted bool) {
	fail := func(format string, args ...any) (*landOutcome, bool) {
		out := landWait(format, args...)
		return &out, false
	}
	j.mu.RLock()
	machine := j.Machine
	j.mu.RUnlock()
	s.setLanding(j, landChecking)
	target, err := s.sendCheckCommit(ctx, j, st, root, combined)
	if err != nil {
		return fail("the combined commit could not be sent to %s: %v", machine, err)
	}
	// One slot for the check and for the look at the tip that may follow it.
	release, err := acquireCommandSlot(ctx, machine, target.MaxCommands)
	if err != nil {
		return fail("%s", landCanceledBy)
	}
	defer release()
	bad, said, err := s.runCheckSteps(ctx, j, st, target, "landing")
	switch {
	case ctx.Err() != nil:
		return fail("%s", landCanceledBy)
	case err != nil:
		return fail("%v", err)
	case bad.why == "":
		return nil, false
	}
	reason := bad.why
	if short, _ := tailCut(said, maxLandOutputInNote); short != "" {
		reason += "; last output: " + short
	}

	key := strings.Join([]string{machine, st.CommonDir, tip, st.Setup, st.Check, st.EnvFile}, "\x00")
	held, known := tipChecks.Load(key)
	onTip, _ := held.(checkFailure)
	if !known {
		unknown := func(err error) (*landOutcome, bool) {
			return fail("%s; whether %s fails without the job's change too could not be told: %v", bad.why, st.Branch, err)
		}
		if _, err = s.sendCheckCommit(ctx, j, st, root, tip); err == nil {
			onTip, _, err = s.runCheckSteps(ctx, j, st, target, "landing: "+st.Branch+" without the job's change")
		}
		switch {
		case ctx.Err() != nil:
			return fail("%s", landCanceledBy)
		case err != nil:
			return unknown(err)
		}
		keepTipCheck(key, onTip)
	}
	if onTip.why != "" {
		if s.distrust(j, st, onTip.step) {
			return nil, true
		}
		return fail("%s, and %s fails without the job's change too, so no repair was tried%s", bad.why, st.Branch, strings.TrimPrefix(reason, bad.why))
	}
	full, _ := tailCut(said, maxRepairOutput)
	out := repairable(repairFailure{reason: reason, detail: bad.why + "; its last output:\n" + full, tip: tip, tree: tree})
	return &out, false
}

// sendCheckCommit puts commit into a new checkout on the job's host. dropCheckRef is the caller's.
func (s *JobStore) sendCheckCommit(ctx context.Context, j *Job, st *jobSync, root, commit string) (target *remoteMachine, err error) {
	j.mu.RLock()
	machine := j.Machine
	j.mu.RUnlock()
	id := landCheckStem + j.ID
	// The bundle is made from this ref.
	if _, err := gitOutput(ctx, root, nil, "update-ref", jobRef(id, "base"), commit); err != nil {
		return nil, err
	}
	// The same rule as for collecting: what can change is tried again within the limit.
	sendCtx, sent := context.WithTimeout(ctx, syncCollectLimit)
	defer sent()
	err = retryHost(sendCtx, j.ID, "sending the commit to check", func() (err error) {
		if target, err = syncTarget(machine); err != nil {
			return err
		}
		hub, err := hubID()
		if err != nil {
			return err
		}
		// A checkout an earlier try or a killed hub left would be refused for its other commit.
		if err := s.removeLandCheckout(sendCtx, j); err != nil {
			return fmt.Errorf("the earlier check checkout on %s stays: %w", machine, err)
		}
		j.mu.Lock()
		j.Sync.LandCheckout = true
		j.mu.Unlock()
		if err := s.save(j); err != nil {
			return fmt.Errorf("the landing could not be saved: %w", err)
		}
		return sendCommit(sendCtx, target, root, st.RepoKey, id, commit,
			func(have []string) error { return checkSendSafe(sendCtx, root, st, commit, have) },
			func(bundle func(io.Writer) error) error {
				_, err := hostSyncReceive(sendCtx, target, syncReceive{RepoKey: st.RepoKey, JobID: id, HubID: hub, Base: commit, Branch: st.Branch, HostCopy: st.HostCopy}, bundle)
				return err
			})
	})
	return target, err
}

// runCheckSteps runs setup and then the check in the check checkout, until one fails.
func (s *JobStore) runCheckSteps(ctx context.Context, j *Job, st *jobSync, target *remoteMachine, label string) (failed checkFailure, said string, err error) {
	j.mu.RLock()
	machine, logPath := j.Machine, j.LogPath+".stderr"
	j.mu.RUnlock()
	hub, err := hubID()
	if err != nil {
		return failed, "", fmt.Errorf("the check could not run: %w", err)
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return failed, "", fmt.Errorf("the check could not run: %w", err)
	}
	defer logFile.Close()
	tail := &tailBuffer{max: setupTailBytes}
	output := func(data string) {
		_, _ = io.WriteString(logFile, data)
		_, _ = io.WriteString(tail, data)
	}
	steps := []struct{ step, what, command string }{{stepSetup, setupStepName, st.Setup}, {stepCheck, "the check", st.Check}}
	for _, step := range steps {
		if step.command == "" {
			continue
		}
		output("\n[" + label + ": " + step.what + "]\n")
		var result hostCommandResult
		var timedOut bool
		var why string
		runCtx, ran := context.WithTimeout(ctx, syncSetupLimit+syncCollectLimit)
		err = retryHost(runCtx, j.ID, step.what, func() (err error) {
			result, timedOut, err = runHostCommand(runCtx, j.ID, target, hostCommand{JobID: landCheckStem + j.ID, HubID: hub, Command: step.command, EnvFile: st.EnvFile}, step.what, output)
			return err
		})
		ran()
		switch {
		case err != nil:
			return failed, "", fmt.Errorf("%s could not run on %s: %w", step.what, machine, err)
		case timedOut:
			why = fmt.Sprintf("did not finish within %s", syncSetupLimit)
		case result.ExitCode != 0:
			why = fmt.Sprintf("failed with exit code %d", result.ExitCode)
		default:
			continue
		}
		failed = checkFailure{step.step, fmt.Sprintf("%s %s on %s", step.what, why, machine)}
		return failed, sanitizeSecretString(strings.TrimSpace(tail.String())), nil
	}
	return failed, "", nil
}

// removeLandCheckout removes the checkout the check ran in, if one may be on the host. The mark
// stays when that fails, so the cleaner tries again.
func (s *JobStore) removeLandCheckout(ctx context.Context, j *Job) error {
	j.mu.RLock()
	id, machine, held := j.ID, j.Machine, j.Sync.LandCheckout
	j.mu.RUnlock()
	if !held {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, checkoutHostLimit)
	defer cancel()
	target, err := resolveRemoteMachine(machine)
	if err == nil && target == nil {
		err = fmt.Errorf("machine %s is no longer configured as a remote host", machine)
	}
	if err == nil {
		// A command a killed hub left running would keep the checkout busy; a host without one refuses this.
		_, _ = hostJobStop(ctx, target, landCheckStem+id, "")
		err = s.removeFromHost(ctx, target, landCheckStem+id)
	}
	if err != nil {
		log.Printf("job %s: its check checkout stays on %s for now: %v", id, machine, sanitizeSecretString(err.Error()))
		return err
	}
	j.mu.Lock()
	j.Sync.LandCheckout = false
	j.mu.Unlock()
	s.save(j)
	return nil
}

// tipChecks remembers how the check of a branch tip fails by itself, zero when it passes.
var (
	tipChecks     sync.Map
	tipCheckCount atomic.Int32
)

// keepTipCheck drops what it holds once that is much: an answer costs one more run of the check.
func keepTipCheck(key string, onTip checkFailure) {
	if tipCheckCount.Add(1) > maxTipChecks {
		tipChecks.Clear()
		tipCheckCount.Store(1)
	}
	tipChecks.Store(key, onTip)
}
