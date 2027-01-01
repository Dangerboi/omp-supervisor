package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	// hostStartLimit covers the command and the wait for the host after it. A launch waits for it within syncLaunchLimit.
	hostStartLimit = 2 * time.Minute
	hostStartProbe = 3 * time.Second
	// hostStartAgain keeps a held job, which tries its host every minute, from running a failing command each time.
	hostStartAgain = 10 * time.Minute
	// hostStartFresh is for a job that asked the host just before it came up.
	hostStartFresh = 30 * time.Second
)

// hostStart is one run of a host's start command, shared by every job that needs the host. failure and ended are
// written before done is closed.
type hostStart struct {
	done    chan struct{}
	ended   time.Time
	failure string
}

func (r *hostStart) counts(now time.Time) bool {
	select {
	case <-r.done:
	default:
		return true
	}
	if r.failure != "" {
		return now.Sub(r.ended) < hostStartAgain
	}
	return now.Sub(r.ended) < hostStartFresh
}

// The command is a list and runs without a shell. Nil means that none is set.
func parseStart(raw json.RawMessage, where string) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	const want = "a list of strings, the program first"
	var command []string
	err := decodeValue(raw, &command, want)
	if err == nil && (len(command) == 0 || command[0] == "" || slices.ContainsFunc(command, func(word string) bool { return strings.Contains(word, "\x00") })) {
		err = errors.New("must be " + want)
	}
	if err != nil {
		return nil, fmt.Errorf(`%s: "start" %w`, where, err)
	}
	return command, nil
}

func machineEntry(alias string) (string, error) {
	file, err := remoteMachinesFile()
	return file + ": " + strconv.Quote(alias), err
}

// wakeHost starts a host that gave no answer and reports whether it answers now. why says what a start that was tried
// came to, and is empty for a host without a start command.
func (p *placer) wakeHost(ctx context.Context, alias string, target *remoteMachine) (answers bool, why string, err error) {
	where, err := machineEntry(alias)
	if err != nil {
		return false, "", err
	}
	command, err := parseStart(target.Start, where)
	if err != nil {
		return false, "", unreadable(err)
	}
	if command == nil {
		return false, "", nil
	}
	p.mu.Lock()
	run := p.starts[alias]
	if run == nil || !run.counts(time.Now()) {
		if p.ctx.Err() != nil {
			p.mu.Unlock()
			return false, "", nil
		}
		run = &hostStart{done: make(chan struct{})}
		if p.starts == nil {
			p.starts = map[string]*hostStart{}
		}
		p.starts[alias] = run
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			// The run is no one job's: another may wait for it after the first was canceled.
			run.failure = runHostStart(p.ctx, alias, target, command)
			run.ended = time.Now()
			close(run.done)
		}()
	}
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return false, "", nil
	case <-run.done:
	}
	return run.failure == "", run.failure, nil
}

// forgetStart lets the next try of the host run its command again.
func (p *placer) forgetStart(alias string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if run := p.starts[alias]; run != nil {
		select {
		case <-run.done:
			delete(p.starts, alias)
		default:
		}
	}
}

// runHostStart returns "" once the host answers. What the command printed goes to the log only: the reason is shown to
// every caller that may use the host.
func runHostStart(ctx context.Context, alias string, target *remoteMachine, command []string) string {
	ctx, cancel := context.WithTimeout(ctx, hostStartLimit)
	defer cancel()
	output := &tailBuffer{max: 4096}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	configureChildProcess(cmd)
	cmd.Cancel = func() error {
		killProcessGroup(cmd.Process.Pid)
		return cmd.Process.Kill()
	}
	cmd.Dir, cmd.Stdout, cmd.Stderr, cmd.WaitDelay = homeDir(), output, output, 2*time.Second
	log.Printf("%s does not answer; running its start command", alias)
	err := cmd.Run()
	// A command that leaves something running in the background has done its part.
	if errors.Is(err, exec.ErrWaitDelay) {
		err = nil
	}
	if err != nil {
		log.Printf("the start command of %s failed: %v\n%s", alias, err, sanitizeSecretString(strings.TrimSpace(output.String())))
		var exit *exec.ExitError
		switch {
		case ctx.Err() != nil:
			return fmt.Sprintf("Its start command did not finish within %s.", hostStartLimit)
		case errors.As(err, &exit):
			return fmt.Sprintf("Its start command failed (%s); the Supervisor's log has what it printed.", exit)
		}
		return "Its start command could not be run; the Supervisor's log says why."
	}
	for {
		_, err := probeHost(ctx, alias, target)
		if err == nil || ctx.Err() == nil && !hostAway(err) {
			log.Printf("%s answers after its start command", alias)
			return ""
		}
		select {
		case <-ctx.Done():
			log.Printf("%s does not answer after its start command: %v", alias, err)
			return fmt.Sprintf("Its start command ran, and it still did not answer within %s.", hostStartLimit)
		case <-time.After(hostStartProbe):
		}
	}
}

// wakeForPlacement starts the first host that is away and could take the job, one after the other. The reasons of those
// it could not start are added to candidates.
func (p *placer) wakeForPlacement(ctx context.Context, needs []string, candidates []hostCandidate, pool hostPool, used map[string]int) (woken string, tried bool, err error) {
	for i := range candidates {
		c := &candidates[i]
		target := pool.hosts[c.Machine]
		if c.Unreachable == "" || !p.couldMeet(*c, target, needs) || c.full(used, pool.config.groups, time.Now()) != "" {
			continue
		}
		answers, why, err := p.wakeHost(ctx, c.Machine, target)
		if err != nil {
			return "", tried, err
		}
		if answers {
			return c.Machine, true, nil
		}
		if why != "" {
			c.Unreachable, tried = withWhy(c.Unreachable, why), true
		}
	}
	return "", tried, nil
}

func withWhy(reason, why string) string {
	return strings.TrimSuffix(reason, ".") + ". " + why
}
