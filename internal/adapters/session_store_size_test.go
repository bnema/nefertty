package adapters

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bnema/nefertty/internal/ports"
)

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
