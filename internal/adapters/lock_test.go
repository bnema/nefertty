package adapters

import (
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/ports"
)

func TestStoreLockAndOptions(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "safe options and bounded lock timeout", run: func(t *testing.T) {
			options := newSessionStoreOptions(-1, false)
			if options.Timeout != time.Second || options.NoSync || options.NoGrowSync || options.MaxSize != maxDatabaseSize || options.OpenFile == nil {
				t.Fatalf("unsafe options: %+v", options)
			}

			runtime := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			held, err := OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = held.Close() })

			started := time.Now()
			second, err := OpenSessionStore()
			elapsed := time.Since(started)
			if second != nil {
				_ = second.Close()
			}
			requireStoreCode(t, err, ports.OpenTimeout)
			if elapsed < 900*time.Millisecond || elapsed > 4*time.Second {
				t.Fatalf("lock timeout elapsed=%s", elapsed)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}
