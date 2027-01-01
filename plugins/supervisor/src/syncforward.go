package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var allocatedPortPattern = regexp.MustCompile(`^Allocated port (\d+) for remote forward to `)

func forwardArgs(addr string) []string {
	return []string{
		// A shared connection would own the forward, and a quiet config would hide the port.
		"-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "LogLevel=INFO",
		// The address omp connects to. Without one, sshd takes a port that is free on ::1 and calls it a success when
		// another program has the same port on 127.0.0.1, which omp would then send its token to.
		"-o", "ExitOnForwardFailure=yes", "-R", "127.0.0.1:0:" + addr,
	}
}

// wait stands for cmd.Wait: it also takes the rest of ssh's stderr, so that log holds all ssh said before it is
// read or closed. Without a wait, ssh never started.
func startForward(ctx context.Context, cmd *exec.Cmd, log *os.File, machine string, limit time.Duration) (port int, wait func() error, err error) {
	read, write, err := os.Pipe()
	if err != nil {
		return 0, nil, fmt.Errorf("failed to open stderr pipe: %w", err)
	}
	cmd.Stderr = write
	err = cmd.Start()
	write.Close()
	if err != nil {
		read.Close()
		return 0, nil, fmt.Errorf("failed to start omp: %w", err)
	}
	named := make(chan int, 1)
	// Closed once ssh and everything that inherited its stderr closed it.
	done := make(chan struct{})
	said := &tailBuffer{max: hostMessageLimit}
	go func() {
		defer close(done)
		defer read.Close()
		var line []byte
		found := false
		buf := make([]byte, 4096)
		for {
			n, err := read.Read(buf)
			if n > 0 {
				chunk := buf[:n]
				_, _ = log.Write(chunk)
				said.Write(chunk)
				for !found && len(chunk) > 0 {
					at := bytes.IndexByte(chunk, '\n')
					if at < 0 {
						if len(line) < 512 {
							line = append(line, chunk...)
						}
						break
					}
					line = append(line, chunk[:at]...)
					chunk = chunk[at+1:]
					if match := allocatedPortPattern.FindSubmatch(line); match != nil {
						if port, err := strconv.Atoi(string(match[1])); err == nil && port > 0 && port <= 65535 {
							named <- port
							found = true
						}
					}
					line = line[:0]
				}
			}
			if err != nil {
				return
			}
		}
	}()
	wait = func() error {
		err := cmd.Wait()
		select {
		case <-done:
		case <-time.After(deadlineGrace):
			read.Close()
			<-done
		}
		return err
	}

	timer := time.NewTimer(limit)
	defer timer.Stop()
	var cause string
	select {
	case port := <-named:
		return port, wait, nil
	case <-done:
		select {
		case port := <-named:
			return port, wait, nil
		default:
		}
		cause = "ssh ended"
	case <-timer.C:
		cause = fmt.Sprintf("ssh named no port within %s", limit)
	case <-ctx.Done():
		return 0, wait, ctx.Err()
	}
	text := hostText(said.String())
	if strings.Contains(text, "remote port forwarding failed") {
		return 0, wait, fmt.Errorf("the sshd on %s refused the port forward the model gateway needs: its sshd_config needs `AllowTcpForwarding yes` (or `remote`), a `PermitListen` that allows 127.0.0.1 if it has one, and an `AddressFamily` with IPv4. Then launch again. ssh said: %s", machine, text)
	}
	if text != "" {
		cause += ": " + text
	}
	return 0, wait, &hostUnreachable{Op: "launch", Err: errors.New(cause)}
}
