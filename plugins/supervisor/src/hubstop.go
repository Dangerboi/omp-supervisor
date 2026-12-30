package main

import (
	"os"
	"sync/atomic"
	"time"
)

var (
	hubStopping  atomic.Bool
	hubStopLimit = 3 * time.Second
)

// Every claimer asks this. A stopping hub takes up nothing that waits on record and records no failure to start; a
// job that was preparing is ended by the next start unless it is held.
func claimsNothing() bool { return hubStopping.Load() }

// The gateway's servers outlive a stopped hub on some systems, so the hub ends them itself.
func closeGatewayOnStop(stopped <-chan os.Signal, exit func(int)) {
	<-stopped
	modelGatewayMu.Lock()
	gateway, orphans := globalModelGateway, gatewayLeavesOrphans
	modelGatewayMu.Unlock()
	if gateway != nil && orphans {
		hubStopping.Store(true)
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			gateway.Close()
		}()
		select {
		case <-closed:
		case <-stopped:
		case <-time.After(hubStopLimit):
		}
	}
	exit(0)
}
