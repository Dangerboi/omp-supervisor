package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	defaultMaxCommands = 2
	maxSetupRetries    = 3
	setupTailBytes     = 32 << 10
)

var (
	syncSetupLimit = 30 * time.Minute
	// execReplyGrace bounds how much longer than the command's own limit the host may take to answer.
	execReplyGrace = 2 * time.Minute
)

// commandQueue counts the setup and check commands of one host; the rest wait in arrival order.
type commandQueue struct {
	running, limit int
	waiting        []chan struct{}
}

var commandQueues = struct {
	sync.Mutex
	hosts map[string]*commandQueue
}{hosts: map[string]*commandQueue{}}

func (q *commandQueue) grantLocked() {
	for len(q.waiting) > 0 && q.running < q.limit {
		close(q.waiting[0])
		q.waiting = q.waiting[1:]
		q.running++
	}
}

// acquireCommandSlot waits for one of the host's command slots. A wait that ctx ends gives its
// place up.
func acquireCommandSlot(ctx context.Context, host string, limit int) (release func(), err error) {
	return reserveCommandSlot(host, limit)(ctx)
}

// tryCommandSlot takes the one place of a queue when nothing runs or waits in it.
func tryCommandSlot(host string) (release func(), free bool) {
	commandQueues.Lock()
	defer commandQueues.Unlock()
	q := commandQueues.hosts[host]
	if q == nil {
		q = &commandQueue{limit: 1}
		commandQueues.hosts[host] = q
	}
	if q.running > 0 || len(q.waiting) > 0 {
		return nil, false
	}
	q.running++
	return func() {
		commandQueues.Lock()
		defer commandQueues.Unlock()
		q.running--
		q.grantLocked()
	}, true
}

// reserveCommandSlot takes a place in line at once; the returned func waits for its turn and must be
// called.
func reserveCommandSlot(host string, limit int) func(context.Context) (func(), error) {
	if limit <= 0 {
		limit = defaultMaxCommands
	}
	ready := make(chan struct{})
	commandQueues.Lock()
	q := commandQueues.hosts[host]
	if q == nil {
		q = &commandQueue{}
		commandQueues.hosts[host] = q
	}
	q.limit = limit
	q.waiting = append(q.waiting, ready)
	q.grantLocked()
	commandQueues.Unlock()

	return func(ctx context.Context) (func(), error) {
		select {
		case <-ready:
		case <-ctx.Done():
		}
		release := func() {
			commandQueues.Lock()
			defer commandQueues.Unlock()
			q.running--
			q.grantLocked()
		}
		if ctx.Err() == nil {
			return release, nil
		}
		commandQueues.Lock()
		queued := slices.Index(q.waiting, ready)
		if queued >= 0 {
			q.waiting = slices.Delete(q.waiting, queued, queued+1)
		}
		commandQueues.Unlock()
		if queued < 0 {
			release()
		}
		return nil, ctx.Err()
	}
}

type hostCommand struct {
	JobID     string `json:"job_id"`
	HubID     string `json:"hub_id"`
	Command   string `json:"command"`
	EnvFile   string `json:"env_file"`
	TimeoutMS int64  `json:"timeout_ms"`
	// CommitSetup has the host commit what the command left, before omp starts.
	CommitSetup bool `json:"commit_setup,omitempty"`
}

type hostCommandResult struct {
	ExitCode int  `json:"exit_code"`
	TimedOut bool `json:"timed_out"`

	// ChangedTracked names tracked files that differ from the checkout's HEAD afterwards.
	ChangedTracked []string `json:"changed_tracked"`
}

// hostExec runs one command in a job's checkout. When ctx ends it closes the input, which makes the
// host end the whole process tree, and waits for the reply that says it has.
func hostExec(ctx context.Context, target *remoteMachine, command hostCommand, output func(string)) (hostCommandResult, error) {
	const op = "exec"
	var result hostCommandResult
	payload, err := json.Marshal(struct {
		Op string `json:"op"`
		hostCommand
	}{op, command})
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	p, err := startHost(context.WithoutCancel(ctx), target, op)
	if err != nil {
		return result, err
	}
	defer p.close()
	grace := syncStopGrace
	defer context.AfterFunc(ctx, func() {
		p.stdin.Close()
		time.AfterFunc(grace, p.kill)
	})()

	// A failed write shows as a missing reply.
	_, _ = p.stdin.Write(append(payload, '\n'))
	var readErr error
	var refused error
	for {
		var line []byte
		var reply hostAnswer
		if line, reply, readErr = p.read(); readErr != nil {
			break
		}
		if reply.Type == "output" {
			output(reply.Data)
			continue
		}
		switch reply.Type {
		case "error":
			refused = reply.refusal(op)
		case op:
			readErr = json.Unmarshal(line, &result)
		default:
			readErr = errors.New("the host sent something that is not a reply")
		}
		break
	}
	p.stdin.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		p.kill()
	}
	defer time.AfterFunc(hostExitGrace, p.kill).Stop()
	waitErr := p.wait()

	switch {
	case ctx.Err() != nil:
		return result, ctx.Err()
	case refused != nil:
		return result, refused
	case readErr == nil:
		return result, nil
	}
	return result, p.lost(op, readErr, waitErr)
}

// runHostCommand runs one command in a checkout, again when the connection dropped. timedOut covers
// the limit on the host and the hub's own.
func runHostCommand(ctx context.Context, jobID string, target *remoteMachine, command hostCommand, what string, output func(string)) (result hostCommandResult, timedOut bool, err error) {
	deadline := time.Now().Add(syncSetupLimit)
	for retries := 0; ; retries++ {
		left := time.Until(deadline)
		if left <= 0 {
			return result, true, err
		}
		command.TimeoutMS = max(left.Milliseconds(), 1)
		attempt, cancel := context.WithTimeout(ctx, left+execReplyGrace)
		result, err = hostExec(attempt, target, command, output)
		overdue := attempt.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return result, false, err
		}
		if overdue && err != nil {
			return result, true, nil
		}
		var unreachable *hostUnreachable
		busy := hostBusy(err)
		if busy {
			// The host ran nothing: that is not a try.
			retries--
		} else if !errors.As(err, &unreachable) || retries == maxSetupRetries {
			return result, result.TimedOut, err
		}
		log.Printf("job %s: running %s again: %v", jobID, what, err)
		if !busy {
			output("\n[the connection to the host dropped; running " + what + " again]\n")
		}
		select {
		case <-ctx.Done():
			return result, false, err
		case <-time.After(syncRetryDelay):
		}
	}
}

// runSetup prepares a new checkout before omp starts. A failure ends the job here; an error is
// returned only for what stopped it from being tried. ctx ends with the job, its deadline included.
func (s *JobStore) runSetup(ctx context.Context, j *Job, target *remoteMachine, hub string) error {
	j.mu.RLock()
	machine, logPath := j.Machine, j.LogPath+".stderr"
	command := hostCommand{JobID: j.Sync.CheckoutID, HubID: hub, Command: j.Sync.Setup, EnvFile: j.Sync.EnvFile, CommitSetup: true}
	j.mu.RUnlock()

	// Without a command the call only checks that the env file is there.
	if command.Command != "" {
		release, err := acquireCommandSlot(ctx, machine, target.MaxCommands)
		if err != nil {
			return err
		}
		defer release()
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return fmt.Errorf("failed to open stderr log: %w", err)
	}
	defer logFile.Close()

	tail := &tailBuffer{max: setupTailBytes}
	output := func(data string) {
		_, _ = io.WriteString(logFile, data)
		_, _ = io.WriteString(tail, data)
	}
	result, timedOut, err := runHostCommand(ctx, j.ID, target, command, "setup", output)

	j.mu.Lock()
	defer j.mu.Unlock()
	if len(result.ChangedTracked) > 0 {
		j.Sync.addWarningsLocked(j.Machine, "Setup changed tracked files. That is committed before the agent starts and is not landed: "+strings.Join(result.ChangedTracked, ", "))
	}
	// Only the host's own answer says that nothing of the command is left there.
	if err == nil && (!timedOut || result.TimedOut) {
		j.Sync.HostLive = false
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var why string
	var unreachable *hostUnreachable
	// A held job waits for its host again instead of ending.
	if j.Sync.Held != nil && errors.As(err, &unreachable) {
		return err
	}
	switch {
	case errors.As(err, &unreachable):
		why = fmt.Sprintf("could not run: the connection dropped %d times, the last time with %s", maxSetupRetries+1, sanitizeSecretString(unreachable.Err.Error()))
	case err != nil:
		why = "could not run: " + sanitizeSecretString(err.Error())
	case timedOut:
		why = fmt.Sprintf("did not finish within %s", syncSetupLimit)
	case result.ExitCode != 0:
		why = fmt.Sprintf("failed with exit code %d", result.ExitCode)
	default:
		return nil
	}
	if j.Status != "running" || j.Sync.Pending != nil {
		return nil
	}
	j.pinHostReportLocked(setupReport(fmt.Sprintf("Setup on %s %s, so omp was not started.", j.Machine, why), tail.String()))
	log.Printf("job %s: setup on %s %s", j.ID, j.Machine, why)
	s.endSyncLocked(j, syncEnd{Status: "error", ExitCode: -1})
	return nil
}

// setupReport keeps the end of the output, and the whole report within what a result shows by
// default, which cuts from the end.
func setupReport(head, output string) string {
	const label = "\n\nLast output:\n"
	head, _ = headCut(head, defaultMaxChars/2)
	output = strings.TrimSpace(sanitizeSecretString(output))
	if output == "" {
		return head
	}
	output, _ = tailCut(output, defaultMaxChars-len(head)-len(label))
	return head + label + output
}

// kept is a copy of the state a start goes on from: the attached job's, else the prior job's. It is
// zero for a plain job and for a first launch.
func (spec jobSpec) kept() jobSync {
	if spec.attach != nil {
		job := spec.attach.job
		job.mu.RLock()
		defer job.mu.RUnlock()
		if job.Sync != nil {
			return *job.Sync
		}
	} else if spec.Sync != nil && spec.Sync.prior != nil {
		return *spec.Sync.prior
	}
	return jobSync{}
}

// slowStart says that an omp of this job starts only after the model gateway or an ssh, so nothing that
// others wait for may be held meanwhile.
func (st *jobSync) slowStart() bool { return st.Access.throughGateway() || st.Agent != nil }

// addSyncLaunchFields names the checkout on the launch line of a synced job, so the host can keep a
// record of the run, and hands it the env file.
func addSyncLaunchFields(init map[string]any, spec jobSpec) error {
	hub, err := hubID()
	if err != nil {
		return fmt.Errorf("cannot read this hub's id: %w", err)
	}
	state := spec.kept()
	if attach := spec.attach; attach != nil {
		job := attach.job
		job.mu.Lock()
		defer job.mu.Unlock()
		// A first start gets an id of the hub's choosing, so that it can be resumed from the first moment.
		// A start that is tried again names the same one.
		if attach.attempt == 0 && !attach.reconnect && spec.SessionID == "" && state.PickID {
			if job.SessionID == "" {
				job.SessionID = newSessionID()
			}
			init["session_id_new"] = job.SessionID
		}
		if attach.unsaved {
			init["session_id"], init["session_id_new"] = "", job.SessionID
		}
	}
	init["job_id"], init["hub_id"] = state.CheckoutID, hub
	if state.EnvFile != "" {
		init["env_file"] = state.EnvFile
	}
	return nil
}
