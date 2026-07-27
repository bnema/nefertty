package ports

import "time"

// Timer is a controllable one-shot timer used by runtime retries and
// heartbeats.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock creates runtime timers. Production wiring owns the stdlib-backed
// implementation; use cases depend only on this port.
type Clock interface {
	NewTimer(time.Duration) Timer
}
