package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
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
)

// hostStart is one run of a host's start command, shared by every job that needs the host. failure and ended are
// written before done is closed.
type hostStart struct {
	// of is the host's entry in machines.json as it was.
	of      string
	done    chan struct{}
	ended   time.Time
	failure string
	// forgotten says that the user asked for another try; the placer's mu guards it.
	forgotten bool
}

// answersFor says that a job that found the host silent at asked needs no run of its own.
func (r *hostStart) answersFor(of string, asked time.Time) bool {
	select {
	case <-r.done:
	default:
		// Never two at once, whatever was changed meanwhile.
		return true
	}
	if r.of != of {
		return false
	}
	if r.failure != "" {
		return !r.forgotten && time.Since(r.ended) < hostStartAgain
	}
	return r.ended.After(asked)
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

// wakeHost starts a host that gave no answer to the question a launch asked it at asked, and reports whether it answers
// now. why says what a start that was tried came to; it is empty when none was.
func (s *JobStore) wakeHost(ctx context.Context, spec jobSpec, alias string, target *remoteMachine, asked time.Time) (answers bool, why string, err error) {
	// A canceled launch ends its question too, which then looks like a host that is away. A moved subagent goes to
	// another host instead.
	if target.Start == nil || ctx.Err() != nil || claimsNothing() || spec.Sync.Slot != "" {
		return false, "", nil
	}
	// The user may have answered while the host was asked.
	if session := sessionKey(spec.Caller, spec.RootSessionID); session != "" && s.skips().has(session, alias) {
		return false, "", nil
	}
	where, err := machineEntry(alias)
	if err != nil {
		return false, "", err
	}
	command, err := parseStart(target.Start, where)
	if err != nil {
		return false, "", unreadable(err)
	}
	run := s.placing().startOf(alias, target, command, asked)
	if run == nil {
		return false, "", nil
	}
	select {
	case <-ctx.Done():
		return false, startUnfinished, nil
	case <-run.done:
	}
	return run.failure == "", run.failure, nil
}

func (p *placer) startOf(alias string, target *remoteMachine, command []string, asked time.Time) *hostStart {
	entry, err := json.Marshal(target)
	if err != nil {
		return nil
	}
	of := string(entry)
	p.mu.Lock()
	defer p.mu.Unlock()
	if run := p.starts[alias]; run != nil && run.answersFor(of, asked) {
		return run
	}
	if p.ctx.Err() != nil {
		return nil
	}
	run := &hostStart{of: of, done: make(chan struct{})}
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
	return run
}

// forgetStart lets the next try of the host run its command again, also when the run that is under way fails.
func (p *placer) forgetStart(alias string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if run := p.starts[alias]; run != nil {
		run.forgotten = true
	}
}

const (
	startNotRun     = "Its start command could not be run; the Supervisor's log says why."
	startUnfinished = "The launch did not wait any longer for its start."
)

// runHostStart returns "" once the host answers. What the command printed goes to the log only: the reason is shown to
// every caller that may use the host.
func runHostStart(ctx context.Context, alias string, target *remoteMachine, command []string) string {
	ctx, cancel := context.WithTimeout(ctx, hostStartLimit)
	defer cancel()
	// A file and no pipe: what the command leaves running in the background may go on printing.
	output, err := os.CreateTemp("", "supervisor-start-*.log")
	if err != nil {
		log.Printf("what the start command of %s prints cannot be kept: %v", alias, err)
	} else {
		defer func() {
			output.Close()
			os.Remove(output.Name())
		}()
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	configureChildProcess(cmd)
	cmd.Cancel = func() error {
		killProcessGroup(cmd.Process.Pid)
		return cmd.Process.Kill()
	}
	cmd.Dir = homeDir()
	if output != nil {
		cmd.Stdout, cmd.Stderr = output, output
	}
	log.Printf("%s does not answer; running its start command", alias)
	if err := cmd.Run(); err != nil {
		log.Printf("the start command of %s failed: %v\n%s", alias, err, sanitizeSecretString(endOf(output, 4096)))
		var exit *exec.ExitError
		switch {
		case ctx.Err() != nil:
			return fmt.Sprintf("Its start command did not finish within %s.", hostStartLimit)
		case errors.As(err, &exit):
			return fmt.Sprintf("Its start command failed (%s); the Supervisor's log has what it printed.", exit)
		}
		return startNotRun
	}
	for {
		_, err := probeHost(ctx, alias, target)
		if err == nil || ctx.Err() == nil && !hostAway(err) {
			log.Printf("%s answers after its start command", alias)
			return ""
		}
		select {
		case <-ctx.Done():
			log.Printf("%s does not answer after its start command: %v\n%s", alias, err, sanitizeSecretString(endOf(output, 4096)))
			return fmt.Sprintf("Its start command ran, and it still did not answer within %s.", hostStartLimit)
		case <-time.After(hostStartProbe):
		}
	}
}

func endOf(file *os.File, limit int64) string {
	if file == nil {
		return ""
	}
	info, err := file.Stat()
	if err != nil {
		return ""
	}
	data, _ := io.ReadAll(io.NewSectionReader(file, max(0, info.Size()-limit), limit))
	return strings.TrimSpace(string(data))
}

func withWhy(reason, why string) string {
	return strings.TrimSuffix(reason, ".") + ". " + why
}
