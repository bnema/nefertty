package adapters

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"reflect"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
)

func TestTransactionMatrixAtomicCommit(t *testing.T) {
	tests := []struct {
		name      string
		allocator uint64
		intents   []domain.PTYIntent
	}{
		{
			name:      "snapshot allocator and multiple intents commit together",
			allocator: 9,
			intents: []domain.PTYIntent{
				domain.SpawnPTY{ID: domain.IntentID{Revision: 1, Ordinal: 0}, LeafID: 1, PTYID: 2},
				domain.TerminatePTY{ID: domain.IntentID{Revision: 1, Ordinal: 1}, LeafID: 3, PTYID: 4},
				domain.SpawnPTY{ID: domain.IntentID{Revision: 1, Ordinal: 2}, LeafID: 5, PTYID: 6},
			},
		},
		{name: "commit without intents still advances state", allocator: 17, intents: []domain.PTYIntent{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			req := matrixCommit(t, 0, 1, 1, tt.allocator, tt.intents)
			if err := store.Commit(req); err != nil {
				t.Fatal(err)
			}

			state, err := store.Load()
			if err != nil {
				t.Fatal(err)
			}
			if state.Snapshot.Revision() != 1 || state.AllocatorNext != tt.allocator {
				t.Fatalf("persisted state revision/allocator = %d/%d", state.Snapshot.Revision(), state.AllocatorNext)
			}
			got := matrixOutbox(t, store)
			if !reflect.DeepEqual(got, tt.intents) {
				t.Fatalf("outbox = %#v, want %#v", got, tt.intents)
			}
		})
	}
}

func TestTransactionMatrixRollback(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ports.CommitRequest)
		want   ports.ErrorCode
	}{
		{
			name: "persisted revision conflict",
			mutate: func(req *ports.CommitRequest) {
				req.BaseRevision = 1
			},
			want: ports.PersistedConflict,
		},
		{
			name: "persisted allocator conflict",
			mutate: func(req *ports.CommitRequest) {
				req.BaseAllocatorNext = 2
			},
			want: ports.PersistedConflict,
		},
		{
			name: "candidate revision does not advance exactly once",
			mutate: func(req *ports.CommitRequest) {
				req.CandidateState.Snapshot = matrixSnapshot(t, 2)
				req.Intents = []domain.PTYIntent{domain.SpawnPTY{ID: domain.IntentID{Revision: 2}, LeafID: 1, PTYID: 2}}
			},
			want: ports.CorruptStore,
		},
		{
			name: "duplicate ordinal collides",
			mutate: func(req *ports.CommitRequest) {
				req.Intents = append(req.Intents,
					domain.TerminatePTY{ID: domain.IntentID{Revision: 1, Ordinal: 0}, LeafID: 3, PTYID: 4})
			},
			want: ports.IntentCollision,
		},
		{
			name: "descending intent order is refused",
			mutate: func(req *ports.CommitRequest) {
				req.Intents = []domain.PTYIntent{
					domain.SpawnPTY{ID: domain.IntentID{Revision: 1, Ordinal: 1}, LeafID: 1, PTYID: 2},
					domain.TerminatePTY{ID: domain.IntentID{Revision: 1, Ordinal: 0}, LeafID: 3, PTYID: 4},
				}
			},
			want: ports.IntentCollision,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			req := matrixCommit(t, 0, 1, 1, 3, []domain.PTYIntent{
				domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 1, PTYID: 2},
			})
			tt.mutate(&req)
			beforeDigest, beforeID := matrixDigestAndTxID(t, store)
			requireStoreCode(t, store.Commit(req), tt.want)
			afterDigest, afterID := matrixDigestAndTxID(t, store)
			if beforeDigest != afterDigest || beforeID != afterID {
				t.Fatalf("rejected commit changed database: digest %x -> %x, tx %d -> %d", beforeDigest, afterDigest, beforeID, afterID)
			}
		})
	}
}

func TestTransactionMatrixSameBase(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T, ports.PersistedState, error)
	}{
		{
			name: "only the first of two commits from one base succeeds",
			check: func(t *testing.T, state ports.PersistedState, err error) {
				if err != nil || state.AllocatorNext != 2 {
					t.Fatalf("winning state = %+v, err=%v", state, err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			first := matrixCommit(t, 0, 1, 1, 2, []domain.PTYIntent{})
			second := matrixCommit(t, 0, 1, 1, 99, []domain.PTYIntent{})
			if err := store.Commit(first); err != nil {
				t.Fatal(err)
			}
			beforeDigest, beforeID := matrixDigestAndTxID(t, store)
			requireStoreCode(t, store.Commit(second), ports.PersistedConflict)
			afterDigest, afterID := matrixDigestAndTxID(t, store)
			if beforeDigest != afterDigest || beforeID != afterID {
				t.Fatal("losing commit from the same base wrote data")
			}
			state, err := store.Load()
			tt.check(t, state, err)
		})
	}
}

func TestTransactionMatrixOutboxAccounting(t *testing.T) {
	tests := []struct {
		name        string
		intentCount int
		want        ports.ErrorCode
	}{
		{name: "entry count exactly at limit", intentCount: maxOutboxEntries, want: ""},
		{name: "entry count one above limit", intentCount: maxOutboxEntries + 1, want: ports.LimitExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			intents := make([]domain.PTYIntent, tt.intentCount)
			for ordinal := range intents {
				intents[ordinal] = domain.SpawnPTY{
					ID: domain.IntentID{Revision: 1, Ordinal: uint32(ordinal)}, LeafID: 1, PTYID: 2,
				}
			}
			err := store.Commit(matrixCommit(t, 0, 1, 1, 3, intents))
			if tt.want != "" {
				requireStoreCode(t, err, tt.want)
				if got := len(matrixOutbox(t, store)); got != 0 {
					t.Fatalf("failed boundary commit left %d intents", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			count, total := matrixOutboxUsage(t, store)
			if count != maxOutboxEntries {
				t.Fatalf("outbox count=%d want=%d", count, maxOutboxEntries)
			}
			oneValue, err := encodeIntent(intents[0])
			if err != nil {
				t.Fatal(err)
			}
			wantBytes := maxOutboxEntries * (intentIDSize + len(oneValue))
			if total != wantBytes || total > maxOutboxBytes {
				t.Fatalf("outbox bytes=%d want=%d limit=%d", total, wantBytes, maxOutboxBytes)
			}
		})
	}
}

func TestTransactionMatrixOutboxByteDelta(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T, int, int, int, int, int)
	}{
		{
			name: "one additional intent adds its exact key and value bytes",
			check: func(t *testing.T, beforeCount, beforeBytes, afterCount, afterBytes, valueBytes int) {
				if afterCount != beforeCount+1 || afterBytes != beforeBytes+intentIDSize+valueBytes {
					t.Fatalf("usage %d/%d -> %d/%d, added value bytes=%d", beforeCount, beforeBytes, afterCount, afterBytes, valueBytes)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			first := domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 1, PTYID: 2}
			if err := store.Commit(matrixCommit(t, 0, 1, 1, 3, []domain.PTYIntent{first})); err != nil {
				t.Fatal(err)
			}
			beforeCount, beforeBytes := matrixOutboxUsage(t, store)

			second := domain.TerminatePTY{ID: domain.IntentID{Revision: 2}, LeafID: 3, PTYID: 4}
			encoded, err := encodeIntent(second)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Commit(matrixCommit(t, 1, 3, 2, 5, []domain.PTYIntent{second})); err != nil {
				t.Fatal(err)
			}
			afterCount, afterBytes := matrixOutboxUsage(t, store)
			tt.check(t, beforeCount, beforeBytes, afterCount, afterBytes, len(encoded))
		})
	}
}

func TestTransactionMatrixBigEndianFIFO(t *testing.T) {
	tests := []struct {
		name string
		want []domain.IntentID
	}{
		{
			name: "multiple revisions and ordinals are lexicographic FIFO",
			want: []domain.IntentID{
				{Revision: 1, Ordinal: 0}, {Revision: 1, Ordinal: 1},
				{Revision: 2, Ordinal: 0}, {Revision: 2, Ordinal: 1},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			first := []domain.PTYIntent{
				domain.SpawnPTY{ID: tt.want[0], LeafID: 1, PTYID: 2},
				domain.TerminatePTY{ID: tt.want[1], LeafID: 3, PTYID: 4},
			}
			second := []domain.PTYIntent{
				domain.SpawnPTY{ID: tt.want[2], LeafID: 5, PTYID: 6},
				domain.TerminatePTY{ID: tt.want[3], LeafID: 7, PTYID: 8},
			}
			if err := store.Commit(matrixCommit(t, 0, 1, 1, 9, first)); err != nil {
				t.Fatal(err)
			}
			if err := store.Commit(matrixCommit(t, 1, 9, 2, 9, second)); err != nil {
				t.Fatal(err)
			}

			keys := matrixOutboxKeys(t, store)
			for index, id := range tt.want {
				wantKey := make([]byte, intentIDSize)
				binary.BigEndian.PutUint64(wantKey[:8], id.Revision)
				binary.BigEndian.PutUint32(wantKey[8:], id.Ordinal)
				if !bytes.Equal(keys[index], wantKey) {
					t.Fatalf("key[%d]=%x want=%x", index, keys[index], wantKey)
				}
				head, ok, err := store.Head()
				if err != nil || !ok || intentIDOf(head) != id {
					t.Fatalf("head[%d]=%#v present=%v err=%v", index, head, ok, err)
				}
				if err := store.AckHead(id); err != nil {
					t.Fatal(err)
				}
			}
			if _, ok, err := store.Head(); err != nil || ok {
				t.Fatalf("final head present=%v err=%v", ok, err)
			}
		})
	}
}

func TestTransactionMatrixHeadOwnership(t *testing.T) {
	tests := []struct {
		name   string
		intent domain.PTYIntent
	}{
		{name: "spawn remains owned after transaction and close", intent: domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 1, PTYID: 2}},
		{name: "terminate remains owned after transaction and close", intent: domain.TerminatePTY{ID: domain.IntentID{Revision: 1}, LeafID: 3, PTYID: 4}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			if err := store.Commit(matrixCommit(t, 0, 1, 1, 5, []domain.PTYIntent{tt.intent})); err != nil {
				t.Fatal(err)
			}
			head, ok, err := store.Head()
			if err != nil || !ok {
				t.Fatalf("head present=%v err=%v", ok, err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(head, tt.intent) {
				t.Fatalf("owned head after close=%#v want=%#v", head, tt.intent)
			}
		})
	}
}

func TestTransactionMatrixAckRefusal(t *testing.T) {
	tests := []struct {
		name      string
		withQueue bool
		id        domain.IntentID
	}{
		{name: "empty outbox refuses ack", withQueue: false, id: domain.IntentID{Revision: 1}},
		{name: "future revision refuses ack", withQueue: true, id: domain.IntentID{Revision: 2}},
		{name: "posterior ordinal refuses ack", withQueue: true, id: domain.IntentID{Revision: 1, Ordinal: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			if tt.withQueue {
				intents := []domain.PTYIntent{
					domain.SpawnPTY{ID: domain.IntentID{Revision: 1, Ordinal: 0}, LeafID: 1, PTYID: 2},
					domain.TerminatePTY{ID: domain.IntentID{Revision: 1, Ordinal: 1}, LeafID: 3, PTYID: 4},
				}
				if err := store.Commit(matrixCommit(t, 0, 1, 1, 5, intents)); err != nil {
					t.Fatal(err)
				}
			}
			beforeDigest, beforeID := matrixDigestAndTxID(t, store)
			requireStoreCode(t, store.AckHead(tt.id), ports.AckNotHead)
			afterDigest, afterID := matrixDigestAndTxID(t, store)
			if beforeDigest != afterDigest || beforeID != afterID {
				t.Fatal("refused ack changed database")
			}
		})
	}
}

func TestTransactionMatrixAckAtomicAndDuplicate(t *testing.T) {
	tests := []struct {
		name   string
		reopen bool
		ack    domain.IntentID
	}{
		{name: "duplicate equal watermark is a no-op", reopen: false, ack: domain.IntentID{Revision: 1, Ordinal: 0}},
		{name: "duplicate below watermark is a no-op", reopen: false, ack: domain.IntentID{Revision: 1, Ordinal: 0}},
		{name: "duplicate remains a no-op after reopen", reopen: true, ack: domain.IntentID{Revision: 1, Ordinal: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openMatrixStore(t)
			intents := []domain.PTYIntent{
				domain.SpawnPTY{ID: domain.IntentID{Revision: 1, Ordinal: 0}, LeafID: 1, PTYID: 2},
				domain.TerminatePTY{ID: domain.IntentID{Revision: 1, Ordinal: 1}, LeafID: 3, PTYID: 4},
				domain.SpawnPTY{ID: domain.IntentID{Revision: 1, Ordinal: 2}, LeafID: 5, PTYID: 6},
			}
			if err := store.Commit(matrixCommit(t, 0, 1, 1, 7, intents)); err != nil {
				t.Fatal(err)
			}
			if err := store.AckHead(domain.IntentID{Revision: 1, Ordinal: 0}); err != nil {
				t.Fatal(err)
			}
			watermarkWant := domain.IntentID{Revision: 1, Ordinal: 0}
			if tt.name == "duplicate below watermark is a no-op" || tt.reopen {
				if err := store.AckHead(domain.IntentID{Revision: 1, Ordinal: 1}); err != nil {
					t.Fatal(err)
				}
				watermarkWant = domain.IntentID{Revision: 1, Ordinal: 1}
			}
			matrixRequireAckState(t, store, watermarkWant)
			if tt.reopen {
				store = reopenMatrixStore(t, store)
			}
			beforeDigest, beforeID := matrixDigestAndTxID(t, store)
			if err := store.AckHead(tt.ack); err != nil {
				t.Fatal(err)
			}
			afterDigest, afterID := matrixDigestAndTxID(t, store)
			if beforeDigest != afterDigest || beforeID != afterID {
				t.Fatalf("duplicate ack changed digest or Tx.ID: %x/%d -> %x/%d", beforeDigest, beforeID, afterDigest, afterID)
			}
			matrixRequireAckState(t, store, watermarkWant)
		})
	}
}

func matrixSnapshot(t *testing.T, revision uint64) *domain.Snapshot {
	t.Helper()
	snapshot, err := domain.NewSnapshot(revision, nil)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func matrixCommit(t *testing.T, baseRevision, baseAllocator, revision, allocator uint64, intents []domain.PTYIntent) ports.CommitRequest {
	t.Helper()
	return ports.CommitRequest{
		BaseRevision:      baseRevision,
		BaseAllocatorNext: baseAllocator,
		CandidateState: ports.PersistedState{
			Snapshot:      matrixSnapshot(t, revision),
			AllocatorNext: allocator,
		},
		Intents: append([]domain.PTYIntent(nil), intents...),
	}
}

func openMatrixStore(t *testing.T) *boltSessionStore {
	t.Helper()
	runtime := newTmpfsRuntime(t)
	t.Setenv("XDG_RUNTIME_DIR", runtime)
	opened, err := OpenSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	store, ok := opened.(*boltSessionStore)
	if !ok {
		t.Fatalf("store type = %T", opened)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func reopenMatrixStore(t *testing.T, store *boltSessionStore) *boltSessionStore {
	t.Helper()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	opened, err := OpenSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	reopened, ok := opened.(*boltSessionStore)
	if !ok {
		t.Fatalf("store type = %T", opened)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	return reopened
}

func matrixOutbox(t *testing.T, store *boltSessionStore) []domain.PTYIntent {
	t.Helper()
	intents := []domain.PTYIntent{}
	if err := store.db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketOutbox)
		if bucket == nil {
			return fmt.Errorf("missing outbox")
		}
		return bucket.ForEach(func(key, value []byte) error {
			intent, err := decodeIntent(bytes.Clone(key), bytes.Clone(value))
			if err != nil {
				return err
			}
			intents = append(intents, intent)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return intents
}

func matrixOutboxKeys(t *testing.T, store *boltSessionStore) [][]byte {
	t.Helper()
	keys := [][]byte{}
	if err := store.db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketOutbox)
		if bucket == nil {
			return fmt.Errorf("missing outbox")
		}
		return bucket.ForEach(func(key, _ []byte) error {
			keys = append(keys, bytes.Clone(key))
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return keys
}

func matrixOutboxUsage(t *testing.T, store *boltSessionStore) (int, int) {
	t.Helper()
	count, total := 0, 0
	if err := store.db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketOutbox)
		if bucket == nil {
			return fmt.Errorf("missing outbox")
		}
		return bucket.ForEach(func(key, value []byte) error {
			count++
			total += len(key) + len(value)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return count, total
}

func matrixDigestAndTxID(t *testing.T, store *boltSessionStore) ([32]byte, int) {
	t.Helper()
	hash := sha256.New()
	txID := 0
	if err := store.db.View(func(tx *bbolt.Tx) error {
		txID = tx.ID()
		return tx.ForEach(func(name []byte, bucket *bbolt.Bucket) error {
			_, _ = hash.Write([]byte{byte(len(name))})
			_, _ = hash.Write(name)
			return bucket.ForEach(func(key, value []byte) error {
				var sizes [16]byte
				binary.BigEndian.PutUint64(sizes[:8], uint64(len(key)))
				binary.BigEndian.PutUint64(sizes[8:], uint64(len(value)))
				_, _ = hash.Write(sizes[:])
				_, _ = hash.Write(key)
				_, _ = hash.Write(value)
				return nil
			})
		})
	}); err != nil {
		t.Fatal(err)
	}
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return digest, txID
}

func matrixRequireAckState(t *testing.T, store *boltSessionStore, want domain.IntentID) {
	t.Helper()
	if err := store.db.View(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		outbox := tx.Bucket(bucketOutbox)
		if meta == nil || outbox == nil {
			return fmt.Errorf("missing bucket")
		}
		watermark, err := decodeAckWatermark(bytes.Clone(meta.Get(keyAckWatermark)))
		if err != nil {
			return err
		}
		if watermark != want {
			return fmt.Errorf("watermark=%v want=%v", watermark, want)
		}
		head, _ := outbox.Cursor().First()
		if head == nil {
			return fmt.Errorf("head absent")
		}
		gotHead, err := decodeIntentID(bytes.Clone(head))
		if err != nil {
			return err
		}
		wantHead := domain.IntentID{Revision: want.Revision, Ordinal: want.Ordinal + 1}
		if gotHead != wantHead {
			return fmt.Errorf("head=%v want=%v", gotHead, wantHead)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
