package adapters

import (
	"os"
	"testing"

	"github.com/bnema/nefertty/internal/ports"
	"golang.org/x/sys/unix"
)

func newTmpfsRuntime(t *testing.T) string {
	t.Helper()
	base, err := os.MkdirTemp("/dev/shm", "nefertty-test-")
	if err != nil {
		t.Skipf("tmpfs unavailable: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0o700); err != nil {
		t.Fatal(err)
	}
	var stat unix.Statfs_t
	if err := unix.Statfs(base, &stat); err != nil || stat.Type != unix.TMPFS_MAGIC {
		t.Skip("/dev/shm is not tmpfs")
	}
	return base
}

func requireStoreCode(t *testing.T, err error, want ports.ErrorCode) {
	t.Helper()
	if ports.CodeOf(err) != want {
		t.Fatalf("code=%q err=%v want=%q", ports.CodeOf(err), err, want)
	}
}
