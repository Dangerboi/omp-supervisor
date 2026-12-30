package main

import "time"

var (
	hourlyDelay    = 5 * time.Minute
	hourlyInterval = time.Hour
)

// hourly is everything the Supervisor does a while after it starts and then every hour.
func hourly() {
	globalStore.cleanCheckouts()
	// Each moved spawn left a key, and none matters once its job could have ended.
	if globalIdempotency != nil {
		globalIdempotency.prune(idempotencyRun, offloadKeyPrefix, time.Now().Add(-offloadKeyKept))
	}
}

// startHourly runs hourly on one goroutine, which waits for each run, so two never overlap. The
// returned func ends it.
func startHourly() (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	delay, interval := hourlyDelay, hourlyInterval
	go func() {
		defer close(done)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		for {
			select {
			case <-quit:
				return
			case <-timer.C:
			}
			ran := make(chan struct{})
			goSync(func() {
				defer close(ran)
				hourly()
			})
			<-ran
			timer.Reset(interval)
		}
	}()
	return func() {
		close(quit)
		<-done
	}
}
