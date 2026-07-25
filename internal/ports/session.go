package ports

import (
	"context"
	"time"

	"github.com/bnema/nefertty/internal/domain"
)

// RuntimeState is the externally visible runtime health.
type RuntimeState uint8

const (
	RuntimeReady RuntimeState = iota + 1
	RuntimeDegraded
	// RuntimeStateRecoveryRequired is the public recovery-required state. Its
	// longer spelling avoids colliding with the stable RuntimeErrorCode name.
	RuntimeStateRecoveryRequired
)

// SessionEventKind identifies the payload populated in a SessionEvent.
type SessionEventKind uint8

const (
	SessionEventSnapshotChanged SessionEventKind = iota + 1
	SessionEventPTYOutput
	SessionEventPTYExited
	SessionEventRuntimeDegraded
	SessionEventRuntimeReady
)

// SessionEvent is a post-subscription event with a non-zero, monotonically
// increasing Sequence. State.Snapshot is immutable domain state. Runtime
// health events expose stable runtime and persistence error codes plus the
// currently scheduled RetryAfter delay; ready events clear all three values.
type SessionEvent struct {
	Sequence           uint64
	Kind               SessionEventKind
	State              PersistedState
	Output             PTYOutput
	Exit               PTYExit
	Runtime            RuntimeState
	ErrCode            RuntimeErrorCode
	PersistenceErrCode ErrorCode
	RetryAfter         time.Duration
}

// SessionSubscription is an atomic capture of durable state, PTY baseline,
// and a live-event barrier. Close is idempotent and releases its PTY baseline
// pins exactly once. Outputs already represented by PTYs().Replays are
// filtered from Events by their replay NextOffset. Events gives each subscriber
// its own event value. Immutable snapshots may be shared across subscribers;
// mutable byte data is receiver-owned and the producer never mutates or reuses
// it after publication.
type SessionSubscription interface {
	State() PersistedState
	PTYs() PTYBaseline
	Barrier() uint64
	Events() <-chan SessionEvent
	Close() error
}

// SessionService serializes calls into the session runtime. WritePTY must
// neither mutate nor retain its caller's buffer after it returns. Subscribe
// returns one atomic state, PTY baseline, and event-barrier capture rather than
// three independently observed values.
type SessionService interface {
	Current(context.Context) (PersistedState, error)
	Apply(context.Context, domain.VersionedCommand) (PersistedState, error)
	WritePTY(context.Context, domain.ObjectID, []byte) error
	ResizePTY(context.Context, domain.ObjectID, PTYSize) error
	Subscribe(context.Context) (SessionSubscription, error)
}
