package adapters

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	bbolterrors "go.etcd.io/bbolt/errors"
)

func TestStoreLimits(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "snapshot envelope exact and plus one", run: func(t *testing.T) {
			exactPayload := make([]byte, maxSnapshotEnvelope-envelopeHeaderSize-checksumSize)
			if _, err := encodeEnvelope(kindSnapshot, exactPayload); err != nil {
				t.Fatalf("exact limit: %v", err)
			}
			_, err := encodeEnvelope(kindSnapshot, append(exactPayload, 0))
			requireStoreCode(t, err, ports.LimitExceeded)
		}},
		{name: "tree depth exact and plus one", run: func(t *testing.T) {
			if _, err := encodeSnapshot(deepTestSnapshot(t, maxTreeDepth)); err != nil {
				t.Fatalf("exact depth: %v", err)
			}
			_, err := encodeSnapshot(deepTestSnapshot(t, maxTreeDepth+1))
			requireStoreCode(t, err, ports.LimitExceeded)
		}},
		{name: "outbox count exact and plus one", run: func(t *testing.T) {
			store := openTestStore(t)
			exact := testCommit(t)
			exact.Intents = make([]domain.PTYIntent, maxOutboxEntries)
			for ordinal := range exact.Intents {
				exact.Intents[ordinal] = domain.SpawnPTY{
					ID:     domain.IntentID{Revision: 1, Ordinal: uint32(ordinal)},
					LeafID: 1,
					PTYID:  2,
				}
			}
			if err := store.Commit(exact); err != nil {
				t.Fatalf("exact outbox count: %v", err)
			}
			nextSnapshot, err := domain.NewSnapshot(2, nil)
			if err != nil {
				t.Fatal(err)
			}
			plusOne := ports.CommitRequest{
				BaseRevision:      1,
				BaseAllocatorNext: 1,
				CandidateState: ports.PersistedState{
					Snapshot:      nextSnapshot,
					AllocatorNext: 1,
				},
				Intents: []domain.PTYIntent{domain.SpawnPTY{
					ID:     domain.IntentID{Revision: 2},
					LeafID: 1,
					PTYID:  2,
				}},
			}
			requireStoreCode(t, store.Commit(plusOne), ports.LimitExceeded)
		}},
		{name: "outbox bytes exact and plus one", run: func(t *testing.T) {
			if !outboxWithinLimits(0, maxOutboxBytes) {
				t.Fatal("exact bytes rejected")
			}
			if outboxWithinLimits(0, maxOutboxBytes+1) {
				t.Fatal("bytes above limit accepted")
			}
		}},
		{name: "database file exact and plus one", run: func(t *testing.T) {
			dir := newTmpfsRuntime(t)
			path := filepath.Join(dir, "size.db")
			file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = file.Close() })
			if err = file.Truncate(maxDatabaseSize); err != nil {
				t.Fatal(err)
			}
			if err = validatePhysicalDatabase(file, false); errors.Is(err, bbolterrors.ErrMaxSizeReached) {
				t.Fatalf("exact database size classified over limit: %v", err)
			}
			if err = file.Truncate(maxDatabaseSize + 1); err != nil {
				t.Fatal(err)
			}
			if err = validatePhysicalDatabase(file, false); !errors.Is(err, bbolterrors.ErrMaxSizeReached) {
				t.Fatalf("plus one error=%v", err)
			}
		}},
		{name: "wrapped max size maps for commit and ack", run: func(t *testing.T) {
			wrapped := errors.Join(errors.New("outer"), bbolterrors.ErrMaxSizeReached)
			for operation, err := range map[string]error{
				"commit": mapCommitUpdateError(nil, wrapped),
				"ack":    mapAckUpdateError(nil, wrapped),
			} {
				if ports.CodeOf(err) != ports.LimitExceeded || !errors.Is(err, bbolterrors.ErrMaxSizeReached) {
					t.Fatalf("%s mapping=%v", operation, err)
				}
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}
