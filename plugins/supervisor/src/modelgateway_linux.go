package main

import (
	"os/exec"
	"runtime"
	"sync"
	"syscall"
)

// Linux ends the servers with the hub, so none is left to stop later.
const gatewayLeavesOrphans = false

var gatewaySpawner struct {
	once  sync.Once
	start chan func()
}

// startGatewayServer starts cmd so that it is signalled when the hub dies.
// Pdeathsig fires when the starting thread exits, not the process, and Go ends
// threads of its own accord: every server is started from one locked thread
// that is never given back.
func startGatewayServer(cmd *exec.Cmd) error {
	gatewaySpawner.once.Do(func() {
		gatewaySpawner.start = make(chan func())
		go func() {
			runtime.LockOSThread()
			for start := range gatewaySpawner.start {
				start()
			}
		}()
	})
	cmd.SysProcAttr.Pdeathsig = syscall.SIGTERM
	done := make(chan error, 1)
	gatewaySpawner.start <- func() { done <- cmd.Start() }
	return <-done
}
