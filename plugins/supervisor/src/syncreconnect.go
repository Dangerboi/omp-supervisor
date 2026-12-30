package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// syncRepeatedLine heads a prompt that omp answered and may not have stored.
	syncRepeatedLine = "This message was sent before and may already be in the session. If it is, do not do twice what it asks."
	maxSyncResumes   = 3

	syncResumePrompt = "The connection to this machine was lost while you were working, and you have been resumed in the same session. The last command may have half run, so check what took effect before you run it again. Send a message to any subagent that was interrupted so that it continues. Do not redo work that is already finished."

	syncUnsavedPrompt = "Nothing of this session may have been saved. If you see no earlier work in it, this is your task:"

	// costCapReason is omp's error code, and the job's termination reason, for a reached cost limit.
	costCapReason = "cost_cap"
	costCapExit   = 3
)

// newLaunchID names one launch line, so the host's record can be told apart from an earlier one's.
func newLaunchID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// newSessionID returns a random UUID, the form omp's --session-id takes.
func newSessionID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// ompTakesSessionID reports whether a host's `omp --version` line names 19.4.2 or newer, the first
// with --session-id. The launcher decides the same way.
func ompTakesSessionID(version string) bool {
	var major, minor, patch int
	if _, err := fmt.Sscanf(strings.TrimPrefix(version, "omp/"), "%d.%d.%d", &major, &minor, &patch); err != nil {
		return false
	}
	return slices.Compare([]int{major, minor, patch}, []int{19, 4, 2}) >= 0
}

// endCostCapLocked ends a synced job omp refuses to spend more on. omp itself keeps running.
func (s *JobStore) endCostCapLocked(j *Job, message string) {
	if j.Status != "running" || j.Sync.Pending != nil {
		return
	}
	if j.Report == "" {
		j.Report = message
	}
	log.Printf("job %s: %s", j.ID, message)
	s.endSyncLocked(j, syncEnd{Status: "error", ExitCode: costCapExit, TerminationReason: costCapReason})
}

func (s *JobStore) endForkedLocked(j *Job, what string) {
	s.endReconnectLocked(j, fmt.Sprintf("omp forked the session %s, so it was stopped. The work so far is collected. %s", j.Sync.Resume, what))
}

var (
	syncReconnectDelay    = 2 * time.Second
	syncReconnectDelayMax = time.Minute
	syncReconnectLimit    = 30 * time.Minute
	// syncHostCallLimit bounds one job_state or job_stop, on top of ssh's own keepalive.
	syncHostCallLimit = 2 * time.Minute
	// syncGoneLimit is how long a job's machine may be missing from the machines file.
	syncGoneLimit = 5 * time.Minute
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
	st.HostLive, st.Attempts, st.LastError = true, 0, hostNote{j.Machine, cause}
	log.Printf("job %s: lost the connection to %s, reconnecting: %s", j.ID, j.Machine, cause)
	s.resumeLocked(j)
}

// resumeLocked asks the host about the job's run and starts omp on its session again.
func (s *JobStore) resumeLocked(j *Job) {
	st := j.Sync
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	st.Phase = syncReconnecting
	st.cancel, st.launched = cancel, done
	j.PID, j.Retry, j.turnBusy = 0, nil, false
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
	machine, checkoutID, sessionID := j.Machine, j.Sync.CheckoutID, j.SessionID
	j.mu.RUnlock()
	limit := reconnectLimit()
	giveUp := time.Now().Add(limit)
	var goneSince time.Time
	for delay := syncReconnectDelay; ; delay = min(delay*2, syncReconnectDelayMax) {
		s.save(j)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		j.mu.Lock()
		if j.Status != "running" || j.Sync.Pending != nil || claimsNothing() {
			j.mu.Unlock()
			return
		}
		j.Sync.Attempts++
		j.mu.Unlock()

		state, err := askHost(ctx, machine, checkoutID, sessionID)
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
		// Neither a failed try nor giving up is recorded by a stopping hub.
		if claimsNothing() {
			return
		}
		switch {
		case !errors.Is(err, errMachineGone):
			goneSince = time.Time{}
		case goneSince.IsZero():
			goneSince = time.Now()
		}
		permanent := permanentHostError(err) || refusedByPolicy(err) || !goneSince.IsZero() && time.Since(goneSince) >= syncGoneLimit
		j.mu.Lock()
		if j.Status != "running" || j.Sync.Pending != nil {
			j.mu.Unlock()
			return
		}
		j.Sync.LastError = hostNote{machine, hostText(err.Error())}
		var unreachable *hostUnreachable
		switch {
		case permanent:
			s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost and the job could not be resumed: %s.", machine, j.Sync.LastError.Text))
		case time.Now().After(giveUp) && errors.As(err, &unreachable):
			s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost and did not come back within %s: %s.", machine, limit, j.Sync.LastError.Text))
		case time.Now().After(giveUp):
			s.endReconnectLocked(j, fmt.Sprintf("The connection to %s was lost and the job could not be resumed within %s: %s.", machine, limit, j.Sync.LastError.Text))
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
	j.pinHostReportLocked(report)
	s.endSyncLocked(j, syncEnd{Status: "error", ExitCode: -1})
}

// askHost returns the host's record of the run once nothing of it is running any more, or a finished
// turn, whose processes the collection stops.
func askHost(ctx context.Context, machine, checkoutID, sessionID string) (hostRun, error) {
	target, err := syncTarget(machine)
	if err != nil {
		return hostRun{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, syncHostCallLimit)
	defer cancel()
	state, err := hostJobState(ctx, target, checkoutID, sessionID)
	if err != nil || state.State != "running" {
		return state, err
	}
	if err := stopHostAgent(ctx, target, checkoutID, ""); err != nil {
		return state, err
	}
	state, err = hostJobState(ctx, target, checkoutID, sessionID)
	if err == nil && state.State == "running" {
		err = &hostUnreachable{Op: "job_state", Err: errors.New("the agent's omp on the host is still running")}
	}
	return state, err
}

// stopHostAgent stops whatever runs in the checkout. A launchID limits that to one launch, which only
// the stop after a second cancel needs: a continuation may have started its own omp by then. Every
// other caller holds the job or the checkout so that none can.
func stopHostAgent(ctx context.Context, target *remoteMachine, checkoutID, launchID string) error {
	stopped, err := hostJobStop(ctx, target, checkoutID, launchID)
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
	// The stop may have begun while the host was asked: the next start asks it again.
	if j.Status != "running" || st.Pending != nil || st.Phase != syncReconnecting || claimsNothing() {
		j.mu.Unlock()
		return nil
	}
	// First of all, so that every end below, and the resumed launch, start from what was said.
	j.takeRecordLocked(state)
	if j.deadlinePassedLocked(time.Now()) {
		// Its timer may not have fired yet, as after a sleep, and an extension would then leave
		// the job reconnecting with nobody trying.
		j.mu.Unlock()
		landStep("past deadline")
		s.expireDeadline(j)
		j.mu.RLock()
		defer j.mu.RUnlock()
		if j.Status == "running" && st.Pending == nil && st.Phase == syncReconnecting {
			return errors.New("the job's deadline moved while it was being ended")
		}
		return nil
	}
	if j.SessionID == "" && validSessionID(state.SessionID) {
		j.SessionID = state.SessionID
	}
	// A finished turn counts when it is the last launch's. A refused prompt is never acknowledged, and another one
	// would be refused too.
	if state.State == "finished" && state.LaunchID == st.LaunchID || state.Code == costCapReason {
		s.finishFromRecordLocked(j, state)
		j.mu.Unlock()
		return nil
	}
	repairing := st.Landing != nil && st.Landing.State == landRepairing
	unsaved := st.PickID && state.Saved != nil && !*state.Saved
	switch {
	case repairing && unsaved:
		// A repair by an agent that remembers nothing of the work is no repair.
		s.endReconnectLocked(j, fmt.Sprintf("%s has no saved session %s, so the job's agent cannot be resumed.", j.Machine, j.SessionID))
	case state.Forked != "":
		s.endForkedLocked(j, sanitizeSecretString(state.Forked))
	case state.Held:
		s.endReconnectLocked(j, fmt.Sprintf("Another omp on %s holds the session %s, so it was not resumed: a second one would fork it. Its work is collected; end that omp and steer the job to continue it.", j.Machine, j.SessionID))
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
			spec.Prompt = strings.TrimPrefix(st.Unsent, syncPromptPrefix+"\n\n")
			if state.LaunchID == st.LaunchID && state.PromptAccepted && !strings.HasPrefix(spec.Prompt, syncRepeatedLine) {
				spec.Prompt = syncRepeatedLine + "\n\n" + spec.Prompt
			}
			// A repair's prompt is the hub's own, not the message the job was started with.
			if !repairing {
				spec.Source = j.Source
			}
		} else if unsaved {
			spec.Prompt += "\n\n" + syncUnsavedPrompt + "\n\n" + j.Prompt
		}
		spec.Caller = callerIdentity{Name: j.Caller}
		spec.attach = &workerAttach{job: j, logPath: j.LogPath, reconnect: true, unsaved: unsaved, retold: unsaved && st.Unsent == ""}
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
		// No omp took the launch, so it does not count as a resume and reconnect judges the error.
		if st.Phase == syncReconnecting {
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
	if state.Forked != "" {
		s.endForkedLocked(j, sanitizeSecretString(state.Forked))
		return
	}
	if state.Code == costCapReason {
		s.endCostCapLocked(j, sanitizeSecretString(state.Error))
		return
	}
	end := syncEnd{Status: "done"}
	switch {
	case providerPolicyEnvelope(state.Error):
		end = syncEnd{Status: "error", ExitCode: 1, TerminationReason: providerPolicyReason}
		j.noteFailureLocked(providerPolicyReport(sanitizeSecretString(state.Error)), true)
	case state.Error != "" || state.StopReason == "error":
		end = syncEnd{Status: "error", ExitCode: 1}
		if state.Error != "" {
			j.noteFailureLocked(sanitizeSecretString(state.Error), false)
		}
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

// forkedSessionLocked ends a synced job whose omp says it left the session it was asked for: by a
// notice, or by a state with another id.
func (s *JobStore) forkedSessionLocked(j *Job, frame rpcFrame) bool {
	st := j.Sync
	if st != nil && frame.Type == "notice" && rawString(frame.Source) == "session-persistence" && rawString(frame.Level) == "warning" {
		if j.Status == "running" && st.Pending == nil {
			s.endForkedLocked(j, sanitizeSecretString(rawString(frame.Message)))
		}
		return true
	}
	if st == nil || st.Resume == "" || frame.Type != "response" || frame.Command != "get_state" || frame.Success == nil || !*frame.Success {
		return false
	}
	var state rpcState
	if json.Unmarshal(frame.Data, &state) != nil || state.SessionID == "" {
		return false
	}
	if state.SessionID == st.Resume {
		return false
	}
	if j.Status == "running" && st.Pending == nil {
		s.endForkedLocked(j, "It answered for "+sanitizeSecretString(state.SessionID)+".")
	}
	return true
}
