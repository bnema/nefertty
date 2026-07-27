package adapters

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
)

func TestInitializedSchemaExactShape(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, *bbolt.DB)
	}{
		{name: "exact top-level buckets and keys", run: func(t *testing.T, db *bbolt.DB) {
			want := map[string][]string{
				"meta":   {"allocator_next", "format_version"},
				"outbox": {},
				"state":  {"snapshot"},
			}
			if err := db.View(func(tx *bbolt.Tx) error {
				got := make(map[string][]string)
				if err := tx.ForEach(func(name []byte, bucket *bbolt.Bucket) error {
					if bucket == nil {
						return fmt.Errorf("top-level %q is not a bucket", name)
					}
					keys := []string{}
					if err := bucket.ForEach(func(key, value []byte) error {
						if value == nil {
							return fmt.Errorf("unexpected subbucket %q/%q", name, key)
						}
						keys = append(keys, string(key))
						return nil
					}); err != nil {
						return err
					}
					got[string(name)] = keys
					return nil
				}); err != nil {
					return err
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					return fmt.Errorf("schema=%v want=%v", got, want)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			dbPath := initializeSchemaDB(t, runtime)
			db := openSchemaDB(t, dbPath)
			tt.run(t, db)
		})
	}
}

func TestStartupSchemaMutationMatrix(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*testing.T, *bbolt.Tx)
		want   ports.ErrorCode
	}{
		{name: "unknown top-level bucket", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustCreateBucket(t, tx, []byte("unknown"))
		}, want: ports.CorruptStore},
		{name: "missing required bucket", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustDB(t, tx.DeleteBucket(bucketState))
		}, want: ports.CorruptStore},
		{name: "unknown meta key", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustDB(t, tx.Bucket(bucketMeta).Put([]byte("unknown"), []byte{1}))
		}, want: ports.CorruptStore},
		{name: "unknown state key", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustDB(t, tx.Bucket(bucketState).Put([]byte("unknown"), []byte{1}))
		}, want: ports.CorruptStore},
		{name: "meta subbucket", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustCreateBucket(t, tx.Bucket(bucketMeta), []byte("nested"))
		}, want: ports.CorruptStore},
		{name: "outbox subbucket", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustCreateBucket(t, tx.Bucket(bucketOutbox), []byte("nested"))
		}, want: ports.CorruptStore},
		{name: "missing format version", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustDB(t, tx.Bucket(bucketMeta).Delete(keyFormatVersion))
		}, want: ports.CorruptStore},
		{name: "missing allocator", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustDB(t, tx.Bucket(bucketMeta).Delete(keyAllocatorNext))
		}, want: ports.CorruptStore},
		{name: "missing snapshot", mutate: func(t *testing.T, tx *bbolt.Tx) {
			mustDB(t, tx.Bucket(bucketState).Delete(keySnapshot))
		}, want: ports.CorruptStore},
		{name: "future schema version", mutate: func(t *testing.T, tx *bbolt.Tx) {
			payload := make([]byte, 4)
			binary.BigEndian.PutUint32(payload, 2)
			mustDB(t, tx.Bucket(bucketMeta).Put(keyFormatVersion, testEnvelope(byte(kindSchemaVersion), payload)))
		}, want: ports.UnknownVersion},
		{name: "allocator equal to maximum object id", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, fullTestSnapshot(t), 8)
		}, want: ports.CorruptStore},
		{name: "allocator below maximum object id", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, fullTestSnapshot(t), 7)
		}, want: ports.CorruptStore},
		{name: "outbox key and payload mismatch", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 1), 1)
			putIntentAt(t, tx, domain.IntentID{Revision: 1, Ordinal: 1}, domain.IntentID{Revision: 1})
		}, want: ports.CorruptStore},
		{name: "outbox revision beyond snapshot", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putIntentAt(t, tx, domain.IntentID{Revision: 1}, domain.IntentID{Revision: 1})
		}, want: ports.CorruptStore},
		{name: "first outbox ordinal is not zero", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 1), 1)
			putIntentAt(t, tx, domain.IntentID{Revision: 1, Ordinal: 1}, domain.IntentID{Revision: 1, Ordinal: 1})
		}, want: ports.CorruptStore},
		{name: "discontinuous ordinal", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 1), 1)
			putIntentAt(t, tx, domain.IntentID{Revision: 1}, domain.IntentID{Revision: 1})
			putIntentAt(t, tx, domain.IntentID{Revision: 1, Ordinal: 2}, domain.IntentID{Revision: 1, Ordinal: 2})
		}, want: ports.CorruptStore},
		{name: "new revision starts at nonzero ordinal", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 2), 1)
			putIntentAt(t, tx, domain.IntentID{Revision: 1}, domain.IntentID{Revision: 1})
			putIntentAt(t, tx, domain.IntentID{Revision: 2, Ordinal: 1}, domain.IntentID{Revision: 2, Ordinal: 1})
		}, want: ports.CorruptStore},
		{name: "future watermark", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putWatermark(t, tx, domain.IntentID{Revision: 1})
		}, want: ports.CorruptStore},
		{name: "head equals watermark", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 1), 1)
			putWatermark(t, tx, domain.IntentID{Revision: 1})
			putIntentAt(t, tx, domain.IntentID{Revision: 1}, domain.IntentID{Revision: 1})
		}, want: ports.CorruptStore},
		{name: "head regresses behind watermark", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 2), 1)
			putWatermark(t, tx, domain.IntentID{Revision: 2})
			putIntentAt(t, tx, domain.IntentID{Revision: 1}, domain.IntentID{Revision: 1})
		}, want: ports.CorruptStore},
		{name: "head skips ordinal after watermark", mutate: func(t *testing.T, tx *bbolt.Tx) {
			putSnapshotAndAllocator(t, tx, snapshotAt(t, 1), 1)
			putWatermark(t, tx, domain.IntentID{Revision: 1})
			putIntentAt(t, tx, domain.IntentID{Revision: 1, Ordinal: 2}, domain.IntentID{Revision: 1, Ordinal: 2})
		}, want: ports.CorruptStore},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			dbPath := initializeSchemaDB(t, runtime)
			db := openSchemaDB(t, dbPath)
			mustDB(t, db.Update(func(tx *bbolt.Tx) error { tt.mutate(t, tx); return nil }))
			mustDB(t, db.Close())
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, tt.want)
		})
	}
}

func TestExhaustedAllocatorPersistence(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, string)
	}{
		{name: "loads exhausted allocator at startup", run: func(t *testing.T, runtime string) {
			dbPath := initializeSchemaDB(t, runtime)
			db := openSchemaDB(t, dbPath)
			mustDB(t, db.Update(func(tx *bbolt.Tx) error {
				putSnapshotAndAllocator(t, tx, fullTestSnapshot(t), 0)
				return nil
			}))
			mustDB(t, db.Close())

			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			mustDB(t, err)
			t.Cleanup(func() { _ = store.Close() })
			state, err := store.Load()
			mustDB(t, err)
			if state.AllocatorNext != 0 || state.Snapshot.Revision() != 9 {
				t.Fatalf("persisted state revision/allocator = %d/%d, want 9/0", state.Snapshot.Revision(), state.AllocatorNext)
			}
			if head, ok, err := store.Head(); err != nil || ok {
				t.Fatalf("outbox head = %v, present=%v, err=%v; want empty", head, ok, err)
			}
		}},
		{name: "commit preserves exhausted allocator and coherent outbox after reopen", run: func(t *testing.T, runtime string) {
			dbPath := initializeSchemaDB(t, runtime)
			db := openSchemaDB(t, dbPath)
			mustDB(t, db.Update(func(tx *bbolt.Tx) error {
				putSnapshotAndAllocator(t, tx, snapshotAt(t, 0), 0)
				return nil
			}))
			mustDB(t, db.Close())

			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			mustDB(t, err)
			candidate := snapshotAt(t, 1)
			intent := domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 1, PTYID: 2}
			mustDB(t, store.Commit(ports.CommitRequest{
				BaseRevision:      0,
				BaseAllocatorNext: 0,
				CandidateState: ports.PersistedState{
					Snapshot:      candidate,
					AllocatorNext: 0,
				},
				Intents: []domain.PTYIntent{intent},
			}))
			mustDB(t, store.Close())

			store, err = OpenSessionStore()
			mustDB(t, err)
			t.Cleanup(func() { _ = store.Close() })
			state, err := store.Load()
			mustDB(t, err)
			if state.AllocatorNext != 0 || state.Snapshot.Revision() != 1 {
				t.Fatalf("persisted state revision/allocator = %d/%d, want 1/0", state.Snapshot.Revision(), state.AllocatorNext)
			}
			head, ok, err := store.Head()
			if err != nil || !ok || intentIDOf(head) != intent.ID {
				t.Fatalf("outbox head = %v, present=%v, err=%v; want intent %v", head, ok, err, intent.ID)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t, newTmpfsRuntime(t))
		})
	}
}

func TestStartupExistingFileMatrix(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*testing.T, string)
		want    ports.ErrorCode
	}{
		{name: "valid bbolt with no application schema", arrange: func(t *testing.T, runtime string) {
			path := schemaDBPath(t, runtime)
			db := openSchemaDB(t, path)
			mustDB(t, db.Close())
		}, want: ports.CorruptStore},
		{name: "valid bbolt with partial application schema", arrange: func(t *testing.T, runtime string) {
			path := schemaDBPath(t, runtime)
			db := openSchemaDB(t, path)
			mustDB(t, db.Update(func(tx *bbolt.Tx) error { _, err := tx.CreateBucket(bucketMeta); return err }))
			mustDB(t, db.Close())
		}, want: ports.CorruptStore},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			tt.arrange(t, runtime)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, tt.want)
		})
	}
}

func TestStartupTruncatedDatabase(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "truncated initialized database is rejected without process fault", run: func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			path := initializeSchemaDB(t, runtime)
			info, err := os.Stat(path)
			mustDB(t, err)
			mustDB(t, os.Truncate(path, info.Size()/2))
			cmd := exec.Command(os.Args[0], "-test.run=^TestStartupTruncatedDatabaseProbe$")
			cmd.Env = append(os.Environ(), "NEFERTTY_TRUNCATED_DB_RUNTIME="+runtime)
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("opening truncated database crashed or returned the wrong result: %v\n%s", err, output)
			}
			if !bytes.Contains(output, []byte("truncated-database-probe-ran")) {
				t.Fatalf("truncated database probe did not run: %q", output)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

func TestStartupTruncatedDatabaseProbe(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, string)
	}{
		{name: "open", run: func(t *testing.T, runtime string) {
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, ports.CorruptStore)
		}},
	}
	runtime := os.Getenv("NEFERTTY_TRUNCATED_DB_RUNTIME")
	if runtime == "" {
		t.Skip("probe runs only in the subprocess launched by TestStartupTruncatedDatabase")
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t, runtime) })
	}
	if _, err := fmt.Fprintln(os.Stdout, "truncated-database-probe-ran"); err != nil {
		t.Fatalf("write probe sentinel: %v", err)
	}
}

func TestStartupPathPermissionMatrix(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*testing.T, string)
		want    ports.ErrorCode
	}{
		{name: "runtime is group accessible", arrange: func(t *testing.T, runtime string) {
			mustDB(t, os.Chmod(runtime, 0o750))
		}, want: ports.RuntimeDirUnavailable},
		{name: "session directory is group accessible", arrange: func(t *testing.T, runtime string) {
			mustDB(t, os.Mkdir(filepath.Join(runtime, "nefertty"), 0o750))
		}, want: ports.UnsafePath},
		{name: "existing database is group readable", arrange: func(t *testing.T, runtime string) {
			path := initializeSchemaDB(t, runtime)
			mustDB(t, os.Chmod(path, 0o640))
		}, want: ports.UnsafePath},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			tt.arrange(t, runtime)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, tt.want)
		})
	}
}

func TestStartupPathOwnerMatrix(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*testing.T, string)
		want    ports.ErrorCode
	}{
		{name: "runtime owned by another user", arrange: func(t *testing.T, runtime string) {
			chownToDifferentUID(t, runtime)
		}, want: ports.RuntimeDirUnavailable},
		{name: "session directory owned by another user", arrange: func(t *testing.T, runtime string) {
			mustDB(t, os.Mkdir(filepath.Join(runtime, "nefertty"), 0o700))
			chownToDifferentUID(t, filepath.Join(runtime, "nefertty"))
		}, want: ports.UnsafePath},
		{name: "database owned by another user", arrange: func(t *testing.T, runtime string) {
			chownToDifferentUID(t, initializeSchemaDB(t, runtime))
		}, want: ports.UnsafePath},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			tt.arrange(t, runtime)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
				t.Fatal("OpenSessionStore returned a usable store for a wrong-owner path")
			}
			requireStoreCode(t, err, tt.want)
		})
	}
}

func chownToDifferentUID(t *testing.T, path string) {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has unsupported stat metadata", path)
	}
	uid := 65534
	if uid == os.Geteuid() {
		uid = 65533
	}
	if err = os.Chown(path, uid, int(stat.Gid)); err != nil {
		if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
			t.Skipf("CAP_CHOWN unavailable: cannot chown %s to different UID %d: %v", path, uid, err)
		}
		t.Fatalf("chown %s to different UID %d: %v", path, uid, err)
	}
	t.Cleanup(func() { _ = os.Chown(path, int(stat.Uid), int(stat.Gid)) })
}

func TestStartupTxCheckCorruption(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, string)
	}{
		{name: "reachable leaf is also listed free", run: func(t *testing.T, path string) {
			db := openSchemaDB(t, path)
			var leafPage, freelistPage int
			mustDB(t, db.View(func(tx *bbolt.Tx) error {
				for id := 0; ; id++ {
					info, err := tx.Page(id)
					if err != nil {
						return err
					}
					if info == nil {
						break
					}
					switch info.Type {
					case "leaf":
						if leafPage == 0 {
							leafPage = id
						}
					case "freelist":
						freelistPage = id
					}
				}
				return nil
			}))
			if leafPage == 0 || freelistPage == 0 {
				t.Fatalf("leaf=%d freelist=%d", leafPage, freelistPage)
			}
			pageSize := db.Info().PageSize
			mustDB(t, db.Close())
			file, err := os.OpenFile(path, os.O_RDWR, 0)
			mustDB(t, err)
			var count [2]byte
			binary.LittleEndian.PutUint16(count[:], 1)
			_, err = file.WriteAt(count[:], int64(freelistPage*pageSize+10))
			mustDB(t, err)
			var freeID [8]byte
			binary.LittleEndian.PutUint64(freeID[:], uint64(leafPage))
			_, err = file.WriteAt(freeID[:], int64(freelistPage*pageSize+16))
			mustDB(t, err)
			mustDB(t, file.Sync())
			mustDB(t, file.Close())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			path := initializeSchemaDB(t, runtime)
			tt.run(t, path)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, ports.CorruptStore)
		})
	}
}

func TestStartupOutboxCountBoundary(t *testing.T) {
	tests := []struct {
		name  string
		count int
		want  ports.ErrorCode
	}{
		{name: "entry count above boundary is rejected", count: maxOutboxEntries + 1, want: ports.LimitExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			path := initializeSchemaDB(t, runtime)
			db := openSchemaDB(t, path)
			mustDB(t, db.Update(func(tx *bbolt.Tx) error {
				putSnapshotAndAllocator(t, tx, snapshotAt(t, 1), 1)
				outbox := tx.Bucket(bucketOutbox)
				for ordinal := range tt.count {
					id := domain.IntentID{Revision: 1, Ordinal: uint32(ordinal)}
					value, err := encodeIntent(domain.SpawnPTY{ID: id, LeafID: 1, PTYID: 2})
					if err != nil {
						return err
					}
					if err := outbox.Put(encodeIntentID(id), value); err != nil {
						return err
					}
				}
				return nil
			}))
			mustDB(t, db.Close())
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, tt.want)
		})
	}
}

func initializeSchemaDB(t *testing.T, runtime string) string {
	t.Helper()
	t.Setenv("XDG_RUNTIME_DIR", runtime)
	store, err := OpenSessionStore()
	mustDB(t, err)
	mustDB(t, store.Close())
	return filepath.Join(runtime, "nefertty", "session.db")
}

func schemaDBPath(t *testing.T, runtime string) string {
	t.Helper()
	dir := filepath.Join(runtime, "nefertty")
	mustDB(t, os.Mkdir(dir, 0o700))
	return filepath.Join(dir, "session.db")
}

func openSchemaDB(t *testing.T, path string) *bbolt.DB {
	t.Helper()
	db, err := bbolt.Open(path, 0o600, nil)
	mustDB(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func snapshotAt(t *testing.T, revision uint64) *domain.Snapshot {
	t.Helper()
	snapshot, err := domain.NewSnapshot(revision, nil)
	mustDB(t, err)
	return snapshot
}

func putSnapshotAndAllocator(t *testing.T, tx *bbolt.Tx, snapshot *domain.Snapshot, allocator uint64) {
	t.Helper()
	rawSnapshot, err := encodeSnapshot(snapshot)
	mustDB(t, err)
	rawAllocator, err := encodeAllocatorNext(allocator)
	mustDB(t, err)
	mustDB(t, tx.Bucket(bucketState).Put(keySnapshot, rawSnapshot))
	mustDB(t, tx.Bucket(bucketMeta).Put(keyAllocatorNext, rawAllocator))
}

func putIntentAt(t *testing.T, tx *bbolt.Tx, keyID, payloadID domain.IntentID) {
	t.Helper()
	value, err := encodeIntent(domain.SpawnPTY{ID: payloadID, LeafID: 1, PTYID: 2})
	mustDB(t, err)
	mustDB(t, tx.Bucket(bucketOutbox).Put(encodeIntentID(keyID), value))
}

func putWatermark(t *testing.T, tx *bbolt.Tx, id domain.IntentID) {
	t.Helper()
	value, err := encodeAckWatermark(id)
	mustDB(t, err)
	mustDB(t, tx.Bucket(bucketMeta).Put(keyAckWatermark, value))
}

type bucketCreator interface {
	CreateBucket([]byte) (*bbolt.Bucket, error)
}

func mustCreateBucket(t *testing.T, parent bucketCreator, name []byte) {
	t.Helper()
	_, err := parent.CreateBucket(name)
	mustDB(t, err)
}

func mustDB(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
