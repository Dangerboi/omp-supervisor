//go:build windows

package main

import "os/exec"

// The child gets no console window, and cancelling ends its whole tree.
func detachFromTerminal(cmd *exec.Cmd) {
	configureChildProcess(cmd)
}
