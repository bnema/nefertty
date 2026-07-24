package ports

import "github.com/bnema/nefertty/internal/domain"

// PersistedState is the durable session snapshot and the allocator value that
// must be restored with it.
type PersistedState struct {
	Snapshot      *domain.Snapshot
	AllocatorNext uint64
}

// CommitRequest describes one atomic snapshot, allocator, and outbox update.
type CommitRequest struct {
	BaseRevision      uint64
	BaseAllocatorNext uint64
	CandidateState    PersistedState
	Intents           []domain.PTYIntent
}

// SessionStore persists session state and owns the durable FIFO outbox.
// Implementations must not retain caller-owned mutable data or return borrowed
// storage buffers.
type SessionStore interface {
	Load() (PersistedState, error)
	Commit(CommitRequest) error
	Head() (domain.PTYIntent, bool, error)
	AckHead(domain.IntentID) error
	Close() error
}
