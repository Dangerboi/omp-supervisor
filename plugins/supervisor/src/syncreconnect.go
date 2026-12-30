package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	maxSyncResumes = 3

	syncResumePrompt = "The connection to this machine was lost while you were working, and you have been resumed in the same session. The last command may have half run, so check what took effect before you run it again. Send a message to any subagent that was interrupted so that it continues. Do not redo work that is already finished."
)

var (
	syncReconnectDelay    = 2 * time.Second
	syncReconnectDelayMax = time.Minute
	syncReconnectLimit    = 30 * time.Minute
	// syncHostCallLimit bounds one job_state or job_stop, on top of ssh's own keepalive.
	syncHostCallLimit = 2 * time.Minute
)

func reconnectLimit() time.Duration {
	if minutes, err := strconv.Atoi(strings.TrimSpace(os.Getenv("SUPERVISOR_SYNC_RECONNECT_MINUTES"))); err == nil && minutes > 0 && minutes <= 24*60 {
		return time.Duration(minutes) * time.Minute
	}
	return syncReconnectLimit
}

// connectionLost reports an exit of ssh that says nothing about omp: the launcher passes on omp's own
// exit code, ssh answers 255 for itself, and a signal ends ssh from outside.
func connectionLost(exitErr error) bool {
	if exitErr == nil {
		return true
	}
	var exit *exec.ExitError
	return errors.As(exitErr, &exit) && (exit.ExitCode() == 255 || exit.ExitCode() < 0)
}

// quotaWait is the reset the provider named for the error that ended the last turn.
func (c *rpcChild) quotaWait() (time.Time, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.providerError || c.policyRefusal {
		return time.Time{}, ""
	}
	return c.quotaResetAt, c.terminalError
}

// loseConnectionLocked puts a synced job whose omp may or may not still run into reconnecting.
func (s *JobStore) loseConnectionLocked(j *Job, cause string) {
	st := j.Sync
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	st.Phase, st.HostLive, st.Attempts, st.LastError = syncReconnecting, true, 0, cause
	st.cancel, st.launched = cancel, done
	j.PID, j.Retry, j.turnBusy = 0, nil, false
	log.Printf("job %s: lost the connection to %s, reconnecting: %s", j.ID, j.Machine, cause)
	goSync(func() {
		defer close(done)
		defer cancel()
		s.reconnect(ctx, j)
	})
}

// reconnect asks the host until it answers, then ends the job from the host's record or resumes it.
// ctx ends when the job does.
func (s *JobStore) reconnect(ctx context.Context, j *Job) {
	j.mu.RLock()
	machine, checkoutID := j.Machine, j.Sync.CheckoutID
	j.mu.RUnlock()
	limit := reconnectLimit()
	giveUp := time.Now().Add(limit)
	for delay := syncReconnectDelay; ; delay = min(delay*2, syncReconnectDelayMax) {
		s.save(j)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		j.mu.Lock()
		if j.Status != "running" || j.Sync.Pending != nil {
			j.mu.Unlock()
			return
		}
		j.Sync.Attempts++
		j.mu.Unlock()

		state, err := askHost(ctx, machine, checkoutID)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = s.resumeRun(ctx, j, state)
		}
		if err == nil {
			s.save(j)
			return
		}
		var unreachable *hostUnreachable
		retry := errors.As(err, &unreachable) || errors.Is(err, syscall.EPIPE)
		j.mu.Lock()
		if j.Status != "running" || j.Sync.Pending != nil {
			j.mu.Unlock()
			return
		}
		j.Sync.LastError = hostText(err.Error())
		switch {
		case !retry:
			s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost and the job could not be resumed: %s.", machine, j.Sync.LastError))
		case time.Now().After(giveUp):
			s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost and did not come back within %s: %s.", machine, limit, j.Sync.LastError))
		default:
			log.Printf("job %s: reconnecting to %s: %v", j.ID, machine, err)
			j.mu.Unlock()
			continue
		}
		j.mu.Unlock()
		return
	}
}

func (s *JobStore) endReconnectLocked(j *Job, report string) {
	log.Printf("job %s: %s", j.ID, report)
	if j.Report != "" {
		report += "\n\nLast output:\n" + j.Report
	}
	j.Report, j.reportPinned = report, true
	s.endSyncLocked(j, syncEnd{Status: "error", ExitCode: -1})
}

// askHost returns the host's record of the run once nothing of it is running any more, or a finished
// turn, whose processes the collection stops.
func askHost(ctx context.Context, machine, checkoutID string) (hostRun, error) {
	target, err := resolveRemoteMachine(machine)
	if err != nil {
		return hostRun{}, err
	}
	if target == nil {
		return hostRun{}, fmt.Errorf("machine %s is no longer configured as a remote host", machine)
	}
	ctx, cancel := context.WithTimeout(ctx, syncHostCallLimit)
	defer cancel()
	state, err := hostJobState(ctx, target, checkoutID)
	if err != nil || state.State != "running" {
		return state, err
	}
	if err := stopHostAgent(ctx, target, checkoutID); err != nil {
		return state, err
	}
	state, err = hostJobState(ctx, target, checkoutID)
	if err == nil && state.State == "running" {
		err = &hostUnreachable{Op: "job_state", Err: errors.New("the agent's omp on the host is still running")}
	}
	return state, err
}

func stopHostAgent(ctx context.Context, target *remoteMachine, checkoutID string) error {
	stopped, err := hostJobStop(ctx, target, checkoutID)
	if err == nil && !stopped {
		err = &hostUnreachable{Op: "job_stop", Err: errors.New("the agent's omp on the host did not stop")}
	}
	return err
}

// resumeRun ends the job from the host's record or starts omp again. An error it returns leaves the
// job reconnecting.
func (s *JobStore) resumeRun(ctx context.Context, j *Job, state hostRun) error {
	j.mu.Lock()
	st := j.Sync
	if j.Status != "running" || st.Pending != nil || st.Phase != syncReconnecting || j.deadlinePassedLocked(time.Now()) {
		j.mu.Unlock()
		return nil
	}
	if j.SessionID == "" && validSessionID(state.SessionID) {
		j.SessionID = state.SessionID
	}
	// A finished turn while this launch's prompt never arrived is an earlier launch's.
	if state.State == "finished" && st.Unsent == "" {
		s.finishFromRecordLocked(j, state)
		j.mu.Unlock()
		return nil
	}
	switch {
	case j.SessionID == "":
		s.endReconnectLocked(j, fmt.Sprintf("The connection to %s closed before the agent finished, and no OMP session was ever seen, so it cannot be resumed. Its work is collected; start a new run.", j.Machine))
	case st.Resumes >= maxSyncResumes:
		s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost again after %d resumes in a row without a finished step in between, so the job was not resumed again. Its work is collected; steer the job to continue it.", j.Machine, maxSyncResumes))
	default:
		st.Resumes++
		st.Resume = j.SessionID
		spec := j.continuationSpecLocked()
		spec.Prompt = syncResumePrompt
		if st.Unsent != "" {
			spec.Prompt, spec.Source = strings.TrimPrefix(st.Unsent, syncPromptPrefix+"\n\n"), j.Source
		}
		spec.Caller = callerIdentity{Name: j.Caller}
		spec.attach = &workerAttach{job: j, logPath: j.LogPath, reconnect: true}
		spec.ctx = ctx
		j.mu.Unlock()
		s.save(j)
		_, err := startJob(spec)
		if err == nil {
			return nil
		}
		j.mu.Lock()
		defer j.mu.Unlock()
		if j.Status != "running" || st.Pending != nil {
			return nil
		}
		// ssh ended before it read the launch line: the connection is still the problem.
		var unreachable *hostUnreachable
		if (errors.Is(err, syscall.EPIPE) || errors.As(err, &unreachable)) && st.Phase == syncReconnecting {
			st.Resumes--
			return err
		}
		s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost and the job could not be resumed: %s.", j.Machine, sanitizeSecretString(err.Error())))
		return nil
	}
	j.mu.Unlock()
	return nil
}

// finishFromRecordLocked ends a job whose agent finished while the hub could not hear it.
func (s *JobStore) finishFromRecordLocked(j *Job, state hostRun) {
	end := syncEnd{Status: "done"}
	switch {
	case providerPolicyEnvelope(state.Error):
		end = syncEnd{Status: "error", ExitCode: 1, TerminationReason: providerPolicyReason}
		j.Report, j.reportPinned = providerPolicyReport(sanitizeSecretString(state.Error)), true
	case state.Error != "" || state.StopReason == "error":
		end = syncEnd{Status: "error", ExitCode: 1}
		if state.Error != "" {
			j.Report = sanitizeSecretString(state.Error)
		}
	case state.Report != "" && !j.reportPinned:
		j.Report = sanitizeSecretString(state.Report)
	}
	s.endSyncLocked(j, end)
}

func (s *JobStore) claimReconnect(j *Job, _, pid int, tools []string, rules []modelRule) (bool, error) {
	j.mu.Lock()
	if j.Status != "running" || j.Sync.Pending != nil || j.Sync.Phase != syncReconnecting {
		j.mu.Unlock()
		return false, fmt.Errorf("job %s ended while it was resumed", j.ID)
	}
	j.PID, j.Tools, j.Sync.Phase = pid, tools, syncWorking
	j.ModelRules = mergeModelRules(j.ModelRules, rules)
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		return true, fmt.Errorf("persisting the resumed worker failed: %w", err)
	}
	return true, nil
}

// forkedSessionLocked holds the first state of a resumed omp against the session it was asked for.
// It ends the job when omp answers for another one.
func (s *JobStore) forkedSessionLocked(j *Job, frame rpcFrame) bool {
	st := j.Sync
	if st == nil || st.Resume == "" || frame.Type != "response" || frame.Command != "get_state" || frame.Success == nil || !*frame.Success {
		return false
	}
	var state rpcState
	if json.Unmarshal(frame.Data, &state) != nil || state.SessionID == "" {
		return false
	}
	if state.SessionID == st.Resume {
		st.Resume = ""
		return false
	}
	if j.Status == "running" && st.Pending == nil {
		s.endReconnectLocked(j, fmt.Sprintf("omp forked the session: it was asked to resume %s and answered with %s, so it was stopped. The work so far is collected.", st.Resume, sanitizeSecretString(state.SessionID)))
	}
	return true
}
