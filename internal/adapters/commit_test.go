package adapters

import (
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func TestStoreCommit(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ports.CommitRequest)
		want   ports.ErrorCode
	}{
		{"revision conflict", func(r *ports.CommitRequest) { r.BaseRevision = 1 }, ports.PersistedConflict},
		{"allocator conflict", func(r *ports.CommitRequest) { r.BaseAllocatorNext = 2 }, ports.PersistedConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openTestStore(t)
			req := testCommit(t)
			tt.mutate(&req)
			requireStoreCode(t, store.Commit(req), tt.want)
		})
	}
}

func TestPrepareCommitRejectsOversizedIntentBatch(t *testing.T) {
	tests := []struct {
		name  string
		count int
		want  ports.ErrorCode
	}{
		{name: "one entry above outbox count limit", count: maxOutboxEntries + 1, want: ports.LimitExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := testCommit(t)
			req.Intents = make([]domain.PTYIntent, tt.count)
			for index := range req.Intents {
				req.Intents[index] = domain.SpawnPTY{
					ID:     domain.IntentID{Revision: 1, Ordinal: uint32(index)},
					LeafID: 1,
					PTYID:  2,
				}
			}
			_, err := prepareCommit(req)
			requireStoreCode(t, err, tt.want)
		})
	}
}

func TestStoreIntegrityMatrix(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T, ports.PersistedState)
	}{
		{"atomic state and intents survive reopen", func(t *testing.T, state ports.PersistedState) {
			if state.Snapshot.Revision() != 1 || state.AllocatorNext != 1 {
				t.Fatalf("state=%+v", state)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			req := testCommit(t)
			if err = store.Commit(req); err != nil {
				t.Fatal(err)
			}
			if err = store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			state, err := store.Load()
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, state)
			head, ok, err := store.Head()
			if err != nil || !ok || intentIDOf(head) != (domain.IntentID{Revision: 1, Ordinal: 0}) {
				t.Fatalf("head=%v %v %v", head, ok, err)
			}
		})
	}
}

func openTestStore(t *testing.T) ports.SessionStore {
	t.Helper()
	runtime := newTmpfsRuntime(t)
	t.Setenv("XDG_RUNTIME_DIR", runtime)
	s, err := OpenSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}
func testCommit(t *testing.T) ports.CommitRequest {
	t.Helper()
	snapshot, err := domain.NewSnapshot(1, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ports.CommitRequest{BaseRevision: 0, BaseAllocatorNext: 1, CandidateState: ports.PersistedState{Snapshot: snapshot, AllocatorNext: 1}, Intents: []domain.PTYIntent{domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 1, PTYID: 2}}}
}
