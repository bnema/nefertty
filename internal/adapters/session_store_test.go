package adapters

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bnema/nefertty/internal/ports"
)

func TestOpenSessionStore(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*testing.T) string
		want    ports.ErrorCode
	}{
		{"empty runtime", func(t *testing.T) string { return "" }, ports.RuntimeDirUnavailable},
		{"relative runtime", func(t *testing.T) string { return "relative" }, ports.RuntimeDirUnavailable},
		{"non tmpfs runtime", func(t *testing.T) string { return t.TempDir() }, ports.RuntimeDirUnavailable},
		{"existing store under runtime not owner writable", func(t *testing.T) string {
			r := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", r)
			store, err := OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(r, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(r, 0o700) })
			return r
		}, ports.RuntimeDirUnavailable},
		{"session symlink", func(t *testing.T) string {
			r := newTmpfsRuntime(t)
			if err := os.Symlink(r, filepath.Join(r, "nefertty")); err != nil {
				t.Fatal(err)
			}
			return r
		}, ports.UnsafePath},
		{"database symlink", func(t *testing.T) string {
			r := newTmpfsRuntime(t)
			if err := os.Mkdir(filepath.Join(r, "nefertty"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("target", filepath.Join(r, "nefertty", "session.db")); err != nil {
				t.Fatal(err)
			}
			return r
		}, ports.UnsafePath},
		{"database permissive mode", func(t *testing.T) string {
			r := newTmpfsRuntime(t)
			if err := os.Mkdir(filepath.Join(r, "nefertty"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(r, "nefertty", "session.db"), nil, 0o644); err != nil {
				t.Fatal(err)
			}
			return r
		}, ports.UnsafePath},
		{"existing empty database", func(t *testing.T) string {
			r := newTmpfsRuntime(t)
			if err := os.Mkdir(filepath.Join(r, "nefertty"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(r, "nefertty", "session.db"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			return r
		}, ports.CorruptStore},
		{"lock timeout", func(t *testing.T) string {
			r := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", r)
			held, err := OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = held.Close() })
			return r
		}, ports.OpenTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("XDG_RUNTIME_DIR", tt.arrange(t))
			store, err := OpenSessionStore()
			if store != nil {
				_ = store.Close()
			}
			requireStoreCode(t, err, tt.want)
		})
	}
}

func TestSafeRuntimePath(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T, string)
	}{
		{"creates private database", func(t *testing.T, runtime string) {
			for path, mode := range map[string]os.FileMode{filepath.Join(runtime, "nefertty"): 0700, filepath.Join(runtime, "nefertty", "session.db"): 0600} {
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if info.Mode().Perm() != mode {
					t.Fatalf("%s mode=%o", path, info.Mode().Perm())
				}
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
			t.Cleanup(func() { _ = store.Close() })
			tt.check(t, runtime)
		})
	}
}

func TestStartupIntegrity(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T, ports.PersistedState)
	}{
		{"empty state initialized and restored", func(t *testing.T, state ports.PersistedState) {
			if state.Snapshot.Revision() != 0 || state.AllocatorNext != 1 {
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
			state, err := store.Load()
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, state)
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store, err = OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
		})
	}
}
