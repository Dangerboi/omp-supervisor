package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	hostProtocol = 3

	hostReplyLimit   = 1 << 20
	hostMessageLimit = 2000
	// hostExitGrace bounds how long ssh may linger once its answer has been read.
	hostExitGrace    = 5 * time.Second
	hostHelloTimeout = 30 * time.Second
)

// hostError is a refusal of the host. Final says that asking again cannot change it.
type hostError struct {
	Op, Code, Message string
	Final             bool
}

func (e *hostError) Error() string {
	message := e.Message
	if message == "" {
		message = e.Code
	}
	return fmt.Sprintf("the host refused %s: %s", e.Op, message)
}

type hostUnreachable struct {
	Op  string
	Err error
}

func (e *hostUnreachable) Error() string {
	return fmt.Sprintf("no answer from the host to %s: %v", e.Op, e.Err)
}

func (e *hostUnreachable) Unwrap() error { return e.Err }

// launcherBusyExit is the launcher's exit code for a launch it refuses because the checkout is taken.
const launcherBusyExit = 75

var errMachineGone = errors.New("is no longer configured as a remote host")

// syncTarget resolves the machine of a job that already runs there.
func syncTarget(machine string) (*remoteMachine, error) {
	targets, err := loadRemoteMachines()
	if err != nil {
		return nil, err
	}
	if _, ok := targets[machine]; !ok {
		return nil, fmt.Errorf("machine %s %w", machine, errMachineGone)
	}
	return resolveRemoteMachine(machine)
}

// permanentHostError reports an answer of the host that asking again cannot change.
func permanentHostError(err error) bool {
	var refused *hostError
	return errors.As(err, &refused) && refused.Final
}

func hostBusy(err error) bool {
	var refused *hostError
	return errors.As(err, &refused) && refused.Code == "busy"
}

// hostMayAnswerLater reports a host that was away or busy, or a launch line ssh never read.
func hostMayAnswerLater(err error) bool {
	var unreachable *hostUnreachable
	return errors.As(err, &unreachable) || errors.Is(err, syscall.EPIPE) || hostBusy(err)
}

// retryWhile runs call until it succeeds, fails with an error again refuses, or ctx ends.
func retryWhile(ctx context.Context, what string, again func(error) bool, call func() error) error {
	for delay := syncRetryDelay; ; delay = min(delay*2, syncRetryDelayMax) {
		err := call()
		if err == nil || !again(err) || ctx.Err() != nil {
			return err
		}
		log.Printf("job %s failed, retrying: %v", what, err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
	}
}

// retryHost tries every error again until ctx ends, except those that cannot change: the hub's own
// files, gateway and git locks fail for a moment as the host does.
func retryHost(ctx context.Context, jobID, what string, call func() error) error {
	return retryWhile(ctx, jobID+": "+what, func(err error) bool { return !permanentHostError(err) }, call)
}

// waitWhileBusy tries a call again while the checkout is taken, for at most limit.
func waitWhileBusy(ctx context.Context, limit time.Duration, call func() error) error {
	deadline := time.Now().Add(limit)
	return retryWhile(ctx, "on the host: a busy checkout", func(err error) bool { return hostBusy(err) && time.Now().Before(deadline) }, call)
}

type hostHello struct {
	Protocol int    `json:"protocol"`
	Platform string `json:"platform"`
	Omp      string `json:"omp"`
	// Tools are the asked ones found on the host's PATH.
	Tools []string `json:"tools"`
}

type syncReceive struct {
	RepoKey string `json:"repo_key"`
	JobID   string `json:"job_id"`
	HubID   string `json:"hub_id"`
	Base    string `json:"base"`
	Branch  string `json:"branch"`
	Subdir  string `json:"subdir"`
	// HostCopy is the host's own copy of the repository, which the checkout is made from with ovnfs.
	HostCopy string `json:"host_copy,omitempty"`
}

type hostCheckout struct {
	Checkout string   `json:"checkout"`
	CWD      string   `json:"cwd"`
	Kind     string   `json:"kind"`
	Warnings []string `json:"warnings"`
}

type hostCollected struct {
	Commit string `json:"commit"`
	// SetupBase is the commit of what setup left, and Unfinished what the agent left half done.
	SetupBase  string   `json:"setup_base"`
	Unfinished []string `json:"unfinished"`
	Changed    bool     `json:"changed"`
	Extras     []string `json:"extras"`
	Bytes      int64    `json:"bytes"`
	Warnings   []string `json:"warnings"`
	// OnlyHere says the checkout holds work the result and extras do not carry.
	OnlyHere bool `json:"only_here"`
}

// hostInput tells a failed write to the host apart from a failure to produce what is written.
type hostInput struct {
	w      io.Writer
	failed bool
}

func (in *hostInput) Write(p []byte) (int, error) {
	n, err := in.w.Write(p)
	if err != nil {
		in.failed = true
	}
	return n, err
}

// exactReader reads the announced number of bytes and reports a stream that ends early.
type exactReader struct {
	r    io.Reader
	left int64
}

func (e *exactReader) Read(p []byte) (int, error) {
	if e.left <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > e.left {
		p = p[:e.left]
	}
	n, err := e.r.Read(p)
	e.left -= int64(n)
	if err == io.EOF && e.left > 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func readHostLine(r *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, err := r.ReadSlice('\n')
		if len(line)+len(part) > hostReplyLimit {
			return nil, errors.New("the reply is longer than 1 MiB")
		}
		line = append(line, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

func hostText(s string) string {
	s, _ = headCut(sanitizeSecretString(strings.TrimSpace(s)), hostMessageLimit)
	return s
}

// hostProcess is the ssh process of one request to the host's launcher.
type hostProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	out    *bufio.Reader
	stderr *tailBuffer
	// kill ends the process group and closes the pipes.
	kill    context.CancelFunc
	release func() bool
}

// startHost starts the launcher for op. The end of ctx kills it.
func startHost(ctx context.Context, target *remoteMachine, op string) (_ *hostProcess, err error) {
	callCtx, kill := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			kill()
		}
	}()
	cmd, err := remoteCommand(callCtx, target)
	if err != nil {
		return nil, err
	}
	configureChildProcess(cmd)
	cmd.Cancel = func() error {
		killProcessGroup(cmd.Process.Pid)
		return cmd.Process.Kill()
	}
	cmd.WaitDelay = hostExitGrace
	stderr := &tailBuffer{max: 4 * hostMessageLimit}
	cmd.Stderr = stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, &hostUnreachable{Op: op, Err: err}
	}
	// A process that left the group can keep the pipes open past the kill.
	release := context.AfterFunc(callCtx, func() {
		stdin.Close()
		stdout.Close()
	})
	return &hostProcess{cmd: cmd, stdin: stdin, out: bufio.NewReader(stdout), stderr: stderr, kill: kill, release: release}, nil
}

func (p *hostProcess) close() {
	p.release()
	p.kill()
}

// wait reads what the host still says and reaps the process.
func (p *hostProcess) wait() error {
	_, _ = io.Copy(io.Discard, p.out)
	return p.cmd.Wait()
}

// lost is the error of a request whose reply did not arrive.
func (p *hostProcess) lost(op string, readErr, waitErr error) error {
	if errors.Is(readErr, io.EOF) {
		readErr = errors.New("the connection closed without a reply")
		if waitErr != nil {
			readErr = waitErr
		}
	}
	if said, _ := tailCut(sanitizeSecretString(strings.TrimSpace(p.stderr.String())), hostMessageLimit); said != "" {
		readErr = fmt.Errorf("%w: %s", readErr, said)
	}
	return &hostUnreachable{Op: op, Err: readErr}
}

// hostAnswer is what every reply line of the launcher has of these.
type hostAnswer struct {
	Type    string `json:"type"`
	Data    string `json:"data"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Final   bool   `json:"final"`
}

func (a *hostAnswer) refusal(op string) *hostError {
	return &hostError{Op: op, Code: a.Code, Message: hostText(a.Message), Final: a.Final}
}

func (p *hostProcess) read() (line []byte, reply hostAnswer, err error) {
	line, err = readHostLine(p.out)
	if err == nil && (!bytes.HasPrefix(line, []byte("{")) || json.Unmarshal(line, &reply) != nil) {
		err = errors.New("the host sent something that is not a reply")
	}
	return line, reply, err
}

// hostCall runs one op in its own ssh process. answer, when there is one, gets the reply line of a
// call the host did not refuse, and the bytes that follow it.
func hostCall(ctx context.Context, target *remoteMachine, op string, request any, bundle func(io.Writer) error, answer func(line []byte, rest io.Reader) error) error {
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	p, err := startHost(ctx, target, op)
	if err != nil {
		return err
	}
	defer p.close()

	sent := make(chan error, 1)
	go func() {
		in := &hostInput{w: p.stdin}
		_, err := in.Write(append(payload, '\n'))
		if err == nil && bundle != nil {
			err = bundle(in)
		}
		p.stdin.Close()
		if in.failed {
			err = nil
		}
		sent <- err
	}()

	line, reply, readErr := p.read()
	if readErr == nil && reply.Type != op && reply.Type != "error" {
		readErr = errors.New("the host sent something that is not a reply")
	}
	refused := readErr == nil && reply.Type == "error"
	var answerErr error
	switch {
	case refused:
		// The host may never read the rest of the bundle.
		p.kill()
	case readErr == nil:
		if answer != nil {
			answerErr = answer(line, p.out)
		}
	case !errors.Is(readErr, io.EOF):
		p.kill()
	}
	defer time.AfterFunc(hostExitGrace, p.kill).Stop()
	local := <-sent
	waitErr := p.wait()

	switch {
	case refused && local == nil:
		return reply.refusal(op)
	case readErr != nil && ctx.Err() != nil:
		return &hostUnreachable{Op: op, Err: ctx.Err()}
	case local != nil:
		if ctx.Err() != nil {
			return &hostUnreachable{Op: op, Err: ctx.Err()}
		}
		return fmt.Errorf("prepare the data for %s: %w", op, local)
	case readErr == nil:
		return answerErr
	}
	return p.lost(op, readErr, waitErr)
}

func hostReply(op string, line []byte, into any, complete func() bool) error {
	if err := json.Unmarshal(line, into); err != nil {
		return &hostUnreachable{Op: op, Err: fmt.Errorf("unreadable reply: %w", err)}
	}
	if complete != nil && !complete() {
		return &hostUnreachable{Op: op, Err: errors.New("the reply lacks what this call returns")}
	}
	return nil
}

// targetAddCommand is the command that installs the current launcher over this alias: target add
// rebuilds the entry from its arguments and keeps only the description and the default mark.
func targetAddCommand(alias string, target *remoteMachine) string {
	words := []string{"/supervisor target add", alias, target.SSHHost}
	if _, rest, ok := strings.Cut(target.Command, target.Home+"/"); ok {
		if dir, _, ok := strings.Cut(rest, "/omp-rpc-host.mjs"); ok && dir != ".omp/agent" {
			words = append(words, "--dir", dir)
		}
	}
	if target.FactoryComputer != "" {
		words = append(words, "--factory-computer", target.FactoryComputer)
	}
	for _, option := range target.SSHOptions {
		words = append(words, "--ssh-option", option)
	}
	if target.ProxyCommand != "" {
		words = append(words, "--proxy-command", target.ProxyCommand)
	}
	return strings.Join(words, " ")
}

func oldLauncher(alias string, target *remoteMachine) error {
	message := fmt.Sprintf("the launcher on %q is too old for sync. Update it on the hub host with `%s`, then launch again", alias, targetAddCommand(alias, target))
	if target.Policy != nil {
		message += `. That rewrites the entry without its "policy": copy it from machines.json first and put it back`
	}
	return &hostError{Op: "hello", Code: "old_launcher", Message: message}
}

func probeHost(ctx context.Context, alias string, target *remoteMachine, tools ...string) (*hostHello, error) {
	ctx, cancel := context.WithTimeout(ctx, remoteConnectLimit(target))
	defer cancel()
	// A launcher without `hello` takes this for a launch and refuses its cwd instead of starting omp.
	request := map[string]any{"op": "hello", "cwd": "\x00"}
	if len(tools) > 0 {
		request["tools"] = tools
	}
	var hello hostHello
	err := hostCall(ctx, target, "hello", request, nil, func(line []byte, _ io.Reader) error {
		return hostReply("hello", line, &hello, nil)
	})
	if err != nil {
		var unreachable *hostUnreachable
		var refused *hostError
		if errors.As(err, &unreachable) && strings.Contains(unreachable.Err.Error(), "Invalid cwd") ||
			errors.As(err, &refused) && strings.Contains(refused.Message, "Invalid cwd") {
			return nil, oldLauncher(alias, target)
		}
		return nil, err
	}
	if hello.Protocol < hostProtocol {
		return nil, oldLauncher(alias, target)
	}
	return &hello, nil
}

func hostSyncHave(ctx context.Context, target *remoteMachine, repoKey string) ([]string, error) {
	// The host's answer decides what is sent, so no removal may run beside it.
	gate := removalGate(target)
	gate.RLock()
	defer gate.RUnlock()
	return hostHave(ctx, target, repoKey)
}

// hostHave asks without the removal gate, for a caller that sends nothing on the answer.
func hostHave(ctx context.Context, target *remoteMachine, repoKey string) ([]string, error) {
	const op = "sync_have"
	request := struct {
		Op      string `json:"op"`
		RepoKey string `json:"repo_key"`
	}{op, repoKey}
	var reply struct {
		Commits []string `json:"commits"`
	}
	err := hostCall(ctx, target, op, request, nil, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Commits != nil })
	})
	if err != nil {
		return nil, err
	}
	return reply.Commits, nil
}

func hostSyncReceive(ctx context.Context, target *remoteMachine, req syncReceive, bundle func(io.Writer) error) (*hostCheckout, error) {
	const op = "sync_receive"
	request := struct {
		Op string `json:"op"`
		syncReceive
	}{op, req}
	var checkout hostCheckout
	err := hostCall(ctx, target, op, request, bundle, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &checkout, func() bool { return checkout.Checkout != "" && checkout.CWD != "" })
	})
	if err != nil {
		return nil, err
	}
	return &checkout, nil
}

type syncSet struct {
	RepoKey string `json:"repo_key"`
	JobID   string `json:"job_id"`
	HubID   string `json:"hub_id"`
	// Base is the snapshot the host filed the checkout under, and Commit what it is set to.
	Base   string `json:"base"`
	Commit string `json:"commit"`
	Subdir string `json:"subdir"`
}

// hostSyncSet puts a job's checkout on a commit of the hub's, for its author to work on.
func hostSyncSet(ctx context.Context, target *remoteMachine, req syncSet, bundle func(io.Writer) error) error {
	const op = "sync_set"
	hub, err := hubID()
	if err != nil {
		return err
	}
	req.HubID = hub
	request := struct {
		Op string `json:"op"`
		syncSet
	}{op, req}
	var reply struct {
		Commit string `json:"commit"`
	}
	return hostCall(ctx, target, op, request, bundle, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Commit == req.Commit })
	})
}

func hostSyncCollect(ctx context.Context, target *remoteMachine, repoKey, jobID, base string, consume func(hostCollected, io.Reader) error) (hostCollected, error) {
	const op = "sync_collect"
	hub, err := hubID()
	if err != nil {
		return hostCollected{}, err
	}
	request := struct {
		Op      string `json:"op"`
		RepoKey string `json:"repo_key"`
		JobID   string `json:"job_id"`
		HubID   string `json:"hub_id"`
		Base    string `json:"base"`
	}{op, repoKey, jobID, hub, base}
	var collected hostCollected
	err = hostCall(ctx, target, op, request, nil, func(line []byte, rest io.Reader) error {
		if err := hostReply(op, line, &collected, func() bool { return collected.Commit != "" && collected.Bytes >= 0 }); err != nil {
			return err
		}
		for _, id := range append([]string{collected.Commit}, collected.Extras...) {
			if !isObjectID(id) {
				return &hostError{Op: op, Code: "invalid_commit", Message: fmt.Sprintf("it reported %q, which is not a commit id", clipText(id, 80)), Final: true}
			}
		}
		if collected.Bytes == 0 {
			return nil
		}
		body := &exactReader{r: rest, left: collected.Bytes}
		consumeErr := consume(collected, body)
		_, _ = io.Copy(io.Discard, body)
		if body.left == 0 {
			return consumeErr
		}
		cause := ctx.Err()
		if cause == nil {
			cause = fmt.Errorf("the host sent %d of %d bytes: %w", collected.Bytes-body.left, collected.Bytes, io.ErrUnexpectedEOF)
		}
		return &hostUnreachable{Op: op, Err: cause}
	})
	var unreachable *hostUnreachable
	if errors.As(err, &unreachable) {
		return hostCollected{}, err
	}
	return collected, err
}

// hostModelAccess returns the models of the asked ones that the host's omp has a login for.
func hostModelAccess(ctx context.Context, target *remoteMachine, models []string) ([]string, error) {
	const op = "model_access"
	request := struct {
		Op     string   `json:"op"`
		Models []string `json:"models"`
	}{op, models}
	var reply struct {
		Available []string `json:"available"`
	}
	err := hostCall(ctx, target, op, request, nil, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Available != nil })
	})
	return reply.Available, err
}

// hostRun is what the host recorded about the omp it last started for a checkout.
type hostRun struct {
	State     string `json:"state"`
	SessionID string `json:"session_id"`
	// PromptAccepted says omp answered the launch's prompt, whether or not the hub heard of it.
	PromptAccepted bool `json:"prompt_accepted"`
	// PromptTaken says omp has that prompt in its session.
	PromptTaken bool   `json:"prompt_taken"`
	Report      string `json:"report"`
	// Added is the last text of a turn nothing of the task started, and AddedTurn says the last turn was one.
	Added      string `json:"added"`
	AddedTurn  bool   `json:"added_turn"`
	StopReason string `json:"stop_reason"`
	Error      string `json:"error"`
	// Code is the error code of the last refused prompt, and Forked the notice that omp moved sessions.
	Code   string `json:"code"`
	Forked string `json:"forked"`
	// Saved says whether the host has a file of the asked session, and Held that another omp owns it.
	Saved *bool `json:"saved"`
	Held  bool  `json:"held"`
	// LaunchID is the launch_id of the launch line the record is of.
	LaunchID string `json:"launch_id"`
}

// hostRunCall sends an op that names one job's run.
func hostRunCall(ctx context.Context, target *remoteMachine, op, jobID, sessionID, launchID string, answer func(line []byte, rest io.Reader) error) error {
	hub, err := hubID()
	if err != nil {
		return err
	}
	request := struct {
		Op        string `json:"op"`
		JobID     string `json:"job_id"`
		HubID     string `json:"hub_id"`
		SessionID string `json:"session_id,omitempty"`
		LaunchID  string `json:"launch_id,omitempty"`
	}{op, jobID, hub, sessionID, launchID}
	return hostCall(ctx, target, op, request, nil, answer)
}

func hostJobState(ctx context.Context, target *remoteMachine, jobID, sessionID string) (hostRun, error) {
	const op = "job_state"
	var run hostRun
	err := hostRunCall(ctx, target, op, jobID, sessionID, "", func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &run, func() bool {
			return slices.Contains([]string{"running", "finished", "stopped", "unknown"}, run.State)
		})
	})
	return run, err
}

// hostJobStop ends what runs in a checkout; with a launchID, not the omp of another launch.
func hostJobStop(ctx context.Context, target *remoteMachine, jobID, launchID string) (bool, error) {
	const op = "job_stop"
	var reply struct {
		Stopped *bool `json:"stopped"`
	}
	err := hostRunCall(ctx, target, op, jobID, "", launchID, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Stopped != nil })
	})
	return err == nil && *reply.Stopped, err
}

func hostSyncRemove(ctx context.Context, target *remoteMachine, jobID string) error {
	const op = "sync_remove"
	hub, err := hubID()
	if err != nil {
		return err
	}
	gate := removalGate(target)
	gate.Lock()
	defer gate.Unlock()
	request := struct {
		Op    string `json:"op"`
		JobID string `json:"job_id"`
		HubID string `json:"hub_id"`
		// KeepRepo leaves the managed copy for a job that is about to get its checkout from it.
		KeepRepo bool `json:"keep_repo,omitempty"`
	}{op, jobID, hub, repoInTransfer(jobID)}
	return hostCall(ctx, target, op, request, nil, nil)
}

// removalGates keeps a removal on one host apart from the start of a transfer to it.
var removalGates sync.Map

func removalGate(target *remoteMachine) *sync.RWMutex {
	gate, _ := removalGates.LoadOrStore(target.SSHHost+"\x00"+target.Command, &sync.RWMutex{})
	return gate.(*sync.RWMutex)
}

// repoInTransfer reports another job that is still preparing from the repository of jobID.
func repoInTransfer(jobID string) bool {
	if globalStore == nil {
		return false
	}
	// The checkout of a landing's check is named after its job, which has no record under that name.
	owner := strings.TrimPrefix(jobID, landCheckStem)
	own := globalStore.get(owner)
	if own == nil || own.Sync == nil {
		return false
	}
	own.mu.RLock()
	key := own.Sync.RepoKey
	own.mu.RUnlock()
	globalStore.mu.RLock()
	defer globalStore.mu.RUnlock()
	for id, j := range globalStore.jobs {
		j.mu.RLock()
		preparing := id != owner && j.Status == "running" && j.phaseLocked() == syncPreparing && j.Sync.RepoKey == key
		j.mu.RUnlock()
		if preparing {
			return true
		}
	}
	return false
}

// hostListed is one checkout a host holds for this hub.
type hostListed struct {
	JobID   string `json:"job_id"`
	Created string `json:"created"`
	// Bytes is nil where the host did not measure.
	Bytes   *int64 `json:"bytes"`
	Running bool   `json:"running"`
}

func hostSyncList(ctx context.Context, target *remoteMachine, sizes bool) ([]hostListed, error) {
	const op = "sync_list"
	hub, err := hubID()
	if err != nil {
		return nil, err
	}
	request := struct {
		Op    string `json:"op"`
		HubID string `json:"hub_id"`
		Sizes bool   `json:"sizes"`
	}{op, hub, sizes}
	var reply struct {
		Checkouts []hostListed `json:"checkouts"`
	}
	err = hostCall(ctx, target, op, request, nil, func(line []byte, _ io.Reader) error {
		return hostReply(op, line, &reply, func() bool { return reply.Checkouts != nil })
	})
	return reply.Checkouts, err
}
