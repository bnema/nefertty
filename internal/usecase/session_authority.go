package usecase

import (
	"errors"
	"sync"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

type authorityState uint8

const (
	authorityActive authorityState = iota
	authorityRecoveryRequired
	authorityClosed
)

// SessionAuthority serializes access to one durable session store and owns its
// in-memory state for the lifetime of the store.
type SessionAuthority struct {
	mu        sync.Mutex
	store     ports.SessionStore
	persisted ports.PersistedState
	state     authorityState
}

// NewSessionAuthority loads an already-open store and takes ownership of
// closing it, including when loading or validation fails.
func NewSessionAuthority(store ports.SessionStore) (*SessionAuthority, error) {
	loaded, err := store.Load()
	if err != nil {
		return nil, composeCleanupError(err, store.Close())
	}
	owned, err := copyPersistedState(loaded)
	if err != nil {
		primaryErr := ports.NewError(ports.CorruptStore, err)
		return nil, composeCleanupError(primaryErr, store.Close())
	}
	return &SessionAuthority{store: store, persisted: owned, state: authorityActive}, nil
}

// Current returns a deeply independent copy of the authoritative state.
func (a *SessionAuthority) Current() (ports.PersistedState, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.lifecycleError(); err != nil {
		return ports.PersistedState{}, err
	}
	copied, err := copyPersistedState(a.persisted)
	if err != nil {
		a.state = authorityRecoveryRequired
		return ports.PersistedState{}, ports.NewError(ports.CorruptStore, err)
	}
	return copied, nil
}

// Apply reduces one command, durably commits its complete candidate, and only
// then publishes the candidate in memory.
func (a *SessionAuthority) Apply(request domain.VersionedCommand) (ports.PersistedState, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.lifecycleError(); err != nil {
		return ports.PersistedState{}, err
	}

	allocator := domain.RestoreIDAllocator(a.persisted.AllocatorNext)
	reduction, err := domain.Reduce(a.persisted.Snapshot, allocator, request)
	if err != nil {
		return ports.PersistedState{}, err
	}
	candidate := ports.PersistedState{
		Snapshot:      reduction.Snapshot,
		AllocatorNext: reduction.Allocator.Next(),
	}
	ownedCandidate, err := copyPersistedState(candidate)
	if err != nil {
		a.state = authorityRecoveryRequired
		return ports.PersistedState{}, ports.NewError(ports.CorruptStore, err)
	}
	resultCandidate, err := copyPersistedState(candidate)
	if err != nil {
		a.state = authorityRecoveryRequired
		return ports.PersistedState{}, ports.NewError(ports.CorruptStore, err)
	}
	commitRequest := ports.CommitRequest{
		BaseRevision:      a.persisted.Snapshot.Revision(),
		BaseAllocatorNext: a.persisted.AllocatorNext,
		CandidateState:    candidate,
		Intents:           append([]domain.PTYIntent(nil), reduction.Intents...),
	}
	if err := a.store.Commit(commitRequest); err != nil {
		a.poisonIfRequired(err)
		return ports.PersistedState{}, err
	}

	a.persisted = ownedCandidate
	return resultCandidate, nil
}

// Head returns the oldest unacknowledged intent without removing it.
func (a *SessionAuthority) Head() (domain.PTYIntent, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.lifecycleError(); err != nil {
		return nil, false, err
	}
	intent, present, err := a.store.Head()
	if err != nil {
		a.poisonIfRequired(err)
		return nil, false, err
	}
	if !present {
		return nil, false, nil
	}
	copied, err := copyIntent(intent)
	if err != nil {
		a.state = authorityRecoveryRequired
		return nil, false, ports.NewError(ports.CorruptStore, err)
	}
	return copied, true, nil
}

// AckHead delegates one FIFO acknowledgement while holding the authority's
// single ordering mutex.
func (a *SessionAuthority) AckHead(id domain.IntentID) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.lifecycleError(); err != nil {
		return err
	}
	if err := a.store.AckHead(id); err != nil {
		a.poisonIfRequired(err)
		return err
	}
	return nil
}

// Close permanently closes the authority before closing its owned store. It is
// idempotent even when the first store close reports an error.
func (a *SessionAuthority) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state == authorityClosed {
		return nil
	}
	a.state = authorityClosed
	return a.store.Close()
}

func (a *SessionAuthority) lifecycleError() error {
	switch a.state {
	case authorityClosed:
		return ports.NewError(ports.Closed, nil)
	case authorityRecoveryRequired:
		return ports.NewError(ports.RecoveryRequired, nil)
	default:
		return nil
	}
}

func (a *SessionAuthority) poisonIfRequired(err error) {
	switch ports.CodeOf(err) {
	case ports.StorageCommitUncertain, ports.CorruptStore:
		a.state = authorityRecoveryRequired
	}
}

type cleanupError struct {
	primary error
	cleanup error
}

func (e *cleanupError) Error() string   { return e.primary.Error() }
func (e *cleanupError) Unwrap() []error { return []error{e.primary, e.cleanup} }

func composeCleanupError(primary, cleanup error) error {
	if cleanup == nil {
		return primary
	}
	return &cleanupError{primary: primary, cleanup: cleanup}
}

func copyPersistedState(state ports.PersistedState) (ports.PersistedState, error) {
	if state.Snapshot == nil {
		return ports.PersistedState{}, errors.New("nil snapshot")
	}
	snapshot, err := domain.NewSnapshot(state.Snapshot.Revision(), state.Snapshot.Monitors())
	if err != nil {
		return ports.PersistedState{}, err
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: state.AllocatorNext}, nil
}

func copyIntent(intent domain.PTYIntent) (domain.PTYIntent, error) {
	switch intent := intent.(type) {
	case domain.SpawnPTY:
		return intent, nil
	case domain.TerminatePTY:
		return intent, nil
	default:
		return nil, errors.New("unknown intent")
	}
}
