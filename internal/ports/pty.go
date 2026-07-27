package ports

import (
	"context"
	"errors"

	"github.com/bnema/nefertty/internal/domain"
)

var errInvalidPTYSize = errors.New("invalid PTY size")

// PTYSize is the validated terminal geometry passed to the runtime.
type PTYSize struct {
	Rows uint16
	Cols uint16
}

// NewPTYSize constructs a non-zero geometry representable by the kernel PTY
// interface.
func NewPTYSize(rows, cols uint32) (PTYSize, error) {
	if rows == 0 || cols == 0 || rows > uint32(^uint16(0)) || cols > uint32(^uint16(0)) {
		return PTYSize{}, NewRuntimeError(ProtocolViolation, errInvalidPTYSize)
	}
	return PTYSize{Rows: uint16(rows), Cols: uint16(cols)}, nil
}

// Valid reports whether s can be applied to a PTY.
func (s PTYSize) Valid() bool { return s.Rows != 0 && s.Cols != 0 }

// PTYStatus is the runtime status for one canonical PTY.
type PTYStatus struct {
	LeafID, PTYID domain.ObjectID
	PID, PGID     int
	Size          PTYSize
}

// PTYOutput is a contiguous byte sequence at Offset. Data returned by
// PTYRuntime.NextEvent is receiver-owned: the producer neither mutates nor
// reuses it after publication, so the receiver may retain or mutate it.
type PTYOutput struct {
	PTYID  domain.ObjectID
	Offset uint64
	Data   []byte
}

// PTYExit records one PTY process exit.
type PTYExit struct {
	LeafID, PTYID domain.ObjectID
	ExitCode      int
	Signaled      bool
}

type PTYEventKind uint8

const (
	PTYEventOutput PTYEventKind = iota + 1
	PTYEventExit
)

// PTYEvent carries either Output or Exit according to Kind.
type PTYEvent struct {
	Kind   PTYEventKind
	Output PTYOutput
	Exit   PTYExit
}

// ReplayChunk is an immutable output slice. Data returned through PTYBaseline
// is reference-backed and valid until that baseline is released; callers must
// not mutate it.
type ReplayChunk struct {
	Offset uint64
	Data   []byte
}

// PTYReplay is a replay view for one PTY. Chunks returned through PTYBaseline
// share immutable Data references that are valid until baseline release;
// callers must not mutate them.
type PTYReplay struct {
	PTYID                   domain.ObjectID
	FirstOffset, NextOffset uint64
	Truncated               bool
	Chunks                  []ReplayChunk
}

// PTYBaseline is a pinned, atomic status and replay view. Statuses and replay
// metadata are copied, while nested replay Data slices share immutable pinned
// bytes. Release is idempotent, invalidates prior replay views, releases all
// replay pins and retained replay data, and causes subsequent Replays calls to
// return nil.
type PTYBaseline interface {
	Statuses() []PTYStatus
	Replays() []PTYReplay
	Release()
}

// PTYRuntime serializes PTY ownership and effects. Write must neither mutate
// nor retain its caller's buffer after it returns. NextEvent returns events
// whose byte data is receiver-owned: the runtime never mutates or reuses those
// bytes after publication. It returns a RuntimeOverflow error when the adapter
// event queue saturates; that condition is fatal to the runtime. This differs
// from a network-client queue overflow, which closes only that client.
type PTYRuntime interface {
	Ensure(ctx context.Context, leafID, ptyID domain.ObjectID, size PTYSize) (PTYStatus, error)
	Terminate(ctx context.Context, ptyID domain.ObjectID) error
	Write(ctx context.Context, ptyID domain.ObjectID, data []byte) error
	Resize(ctx context.Context, ptyID domain.ObjectID, size PTYSize) error
	Baseline(ctx context.Context) (PTYBaseline, error)
	NextEvent(ctx context.Context) (PTYEvent, error)
	Close(ctx context.Context) error
}
