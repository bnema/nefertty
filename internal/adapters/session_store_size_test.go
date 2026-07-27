package adapters

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
)

func TestValidatePhysicalDatabaseMetaSelection(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "newer second meta exceeds truncated file", check: checkNewerSecondMetaTruncation},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func checkNewerSecondMetaTruncation(t *testing.T) {
	runtime := newTmpfsRuntime(t)
	t.Setenv("XDG_RUNTIME_DIR", runtime)
	store, err := OpenSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	concrete := store.(*boltSessionStore)
	if err = concrete.db.Update(func(tx *bbolt.Tx) error {
		bucket, createErr := tx.CreateBucket([]byte("force-growth"))
		if createErr != nil {
			return createErr
		}
		return bucket.Put([]byte("value"), make([]byte, 2*os.Getpagesize()))
	}); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(runtime, "nefertty", "session.db")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const pageHeaderSize = 16
	pageSize := binary.LittleEndian.Uint32(data[pageHeaderSize+8 : pageHeaderSize+12])
	meta0 := data[pageHeaderSize:]
	meta1 := data[int(pageSize)+pageHeaderSize:]
	txid0 := binary.LittleEndian.Uint64(meta0[48:56])
	txid1 := binary.LittleEndian.Uint64(meta1[48:56])
	if txid1 <= txid0 {
		t.Fatalf("test requires second meta to be newer: txids %d, %d", txid0, txid1)
	}
	highWater0 := binary.LittleEndian.Uint64(meta0[40:48])
	highWater1 := binary.LittleEndian.Uint64(meta1[40:48])
	if highWater1 <= highWater0 {
		t.Fatalf("test requires newer high-water mark: pgids %d, %d", highWater0, highWater1)
	}
	if err = os.Truncate(path, int64(highWater1*uint64(pageSize)-1)); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			t.Errorf("close truncated database: %v", closeErr)
		}
	}()
	if err = validatePhysicalDatabase(file, false); !errors.Is(err, bbolterrors.ErrInvalidMapping) {
		t.Fatalf("validatePhysicalDatabase() error = %v, want ErrInvalidMapping", err)
	}
}

func TestStartupDatabaseSize(t *testing.T) {
	tests := []struct {
		name     string
		size     int64
		wantCode ports.ErrorCode
	}{
		{name: "exactly at limit", size: maxDatabaseSize},
		{name: "one byte over limit", size: maxDatabaseSize + 1, wantCode: ports.LimitExceeded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtime)

			store, err := OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			if err = store.Close(); err != nil {
				t.Fatal(err)
			}

			path := filepath.Join(runtime, "nefertty", "session.db")
			if err = os.Truncate(path, tt.size); err != nil {
				t.Fatal(err)
			}

			store, err = OpenSessionStore()
			if store != nil {
				if closeErr := store.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
			}
			if tt.wantCode == "" {
				if err != nil {
					t.Fatalf("OpenSessionStore() error = %v", err)
				}
				return
			}
			requireStoreCode(t, err, tt.wantCode)
		})
	}
}
