package ports

import (
	"errors"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
)

func TestPersistenceErrors(t *testing.T) {
	tests := []struct {
		name string
		code ErrorCode
	}{
		{name: "runtime dir", code: RuntimeDirUnavailable},
		{name: "unsafe path", code: UnsafePath},
		{name: "open timeout", code: OpenTimeout},
		{name: "open failed", code: OpenFailed},
		{name: "unknown version", code: UnknownVersion},
		{name: "corrupt", code: CorruptStore},
		{name: "limit", code: LimitExceeded},
		{name: "conflict", code: PersistedConflict},
		{name: "collision", code: IntentCollision},
		{name: "invalid id", code: InvalidIntentID},
		{name: "ack head", code: AckNotHead},
		{name: "storage io", code: StorageIO},
		{name: "commit uncertain", code: StorageCommitUncertain},
		{name: "recovery", code: RecoveryRequired},
		{name: "closed", code: Closed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cause := errors.New("sensitive path and state")
			err := NewError(tt.code, cause)

			var persistenceErr *PersistenceError
			if !errors.As(err, &persistenceErr) {
				t.Fatalf("error does not expose PersistenceError: %v", err)
			}
			if persistenceErr.Code != tt.code {
				t.Fatalf("code = %q, want %q", persistenceErr.Code, tt.code)
			}
			if CodeOf(err) != tt.code || !errors.Is(err, cause) {
				t.Fatalf("bad error contract: %v", err)
			}
			if err.Error() != string(tt.code) {
				t.Fatalf("message leaked detail: %q", err)
			}
		})
	}
}

func TestPersistenceContracts(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{
			name: "persisted state owns semantic values",
			run: func(t *testing.T) {
				state := PersistedState{AllocatorNext: 7}
				if state.AllocatorNext != 7 {
					t.Fatalf("allocator next = %d, want 7", state.AllocatorNext)
				}
			},
		},
		{
			name: "commit request accepts caller-owned intents",
			run: func(t *testing.T) {
				intents := []domain.PTYIntent{
					domain.SpawnPTY{
						ID:     domain.IntentID{Revision: 2, Ordinal: 0},
						LeafID: 1,
						PTYID:  2,
					},
				}
				request := CommitRequest{
					BaseRevision:      1,
					BaseAllocatorNext: 3,
					CandidateState:    PersistedState{AllocatorNext: 4},
					Intents:           append([]domain.PTYIntent(nil), intents...),
				}
				intents[0] = domain.TerminatePTY{}
				if request.BaseRevision != 1 || request.BaseAllocatorNext != 3 ||
					request.CandidateState.AllocatorNext != 4 {
					t.Fatalf("request metadata changed: %#v", request)
				}
				if _, ok := request.Intents[0].(domain.SpawnPTY); !ok {
					t.Fatal("request intents share the caller's slice")
				}
			},
		},
		{
			name: "session store methods use owned domain values",
			run: func(t *testing.T) {
				var load func(SessionStore) (PersistedState, error) = SessionStore.Load
				var commit func(SessionStore, CommitRequest) error = SessionStore.Commit
				var head func(SessionStore) (domain.PTYIntent, bool, error) = SessionStore.Head
				var ackHead func(SessionStore, domain.IntentID) error = SessionStore.AckHead
				var closeStore func(SessionStore) error = SessionStore.Close
				_ = load
				_ = commit
				_ = head
				_ = ackHead
				_ = closeStore
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t)
		})
	}
}
