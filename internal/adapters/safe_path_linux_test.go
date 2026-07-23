//go:build linux

package adapters

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bnema/nefertty/internal/ports"
)

func TestOpenSessionStoreRequiresRuntimeEnvironment(t *testing.T) {
	tests := []struct {
		name  string
		unset func(*testing.T)
	}{
		{"missing variable", func(t *testing.T) {
			t.Setenv("XDG_RUNTIME_DIR", "restore")
			if err := os.Unsetenv("XDG_RUNTIME_DIR"); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.unset(t)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, ports.RuntimeDirUnavailable)
		})
	}
}

func TestSafePathRejectsNonRegularDatabase(t *testing.T) {
	tests := []struct {
		name   string
		create func(*testing.T, string)
	}{
		{"database directory", func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			session := filepath.Join(runtime, "nefertty")
			if err := os.Mkdir(session, 0o700); err != nil {
				t.Fatal(err)
			}
			tt.create(t, filepath.Join(session, "session.db"))
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, ports.UnsafePath)
		})
	}
}
