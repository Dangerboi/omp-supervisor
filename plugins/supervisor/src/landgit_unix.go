//go:build !windows

package main

import (
	"os/exec"
	"syscall"
)

// A session of its own, so that nothing cmd starts can prompt on the hub's terminal. Its id is also the process
// group's.
func detachFromTerminal(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Cancel = func() error {
		killProcessGroup(cmd.Process.Pid)
		return nil
	}
}

// endGently makes cancelling send TERM to the group first, on which git removes its index lock.
func endGently(cmd *exec.Cmd) {
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
}
