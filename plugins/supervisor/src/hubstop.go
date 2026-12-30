package main

import (
	"os"
	"sync/atomic"
	"time"
)

var (
	hubStopping atomic.Bool
	// hubStopLimit bounds what stopping the gateway may take.
	hubStopLimit = 3 * time.Second
)

// claimsNothing says that the hub is stopping, and every claimer asks it: such a hub takes up
// nothing that waits on record and records no failure to start. What waits stays waiting; a job
// that was preparing is ended by the next start unless it is held.
func claimsNothing() bool { return hubStopping.Load() }

// closeGatewayOnStop ends the gateway's servers when the hub is told to stop, on a system where they
// would outlive it. It does not take longer than hubStopLimit or wait past a second signal, and
// nothing is claimed or launched meanwhile.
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
