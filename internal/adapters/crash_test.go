package adapters

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
)

const crashHelperEnvironment = "NEFERTTY_CRASH_HELPER"

func TestCrashMatrix(t *testing.T) {
	if os.Getenv(crashHelperEnvironment) == "1" {
		tests := []struct {
			name string
			run  func(*testing.T)
		}{{name: "subprocess", run: runCrashScenario}}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) { tt.run(t) })
		}
		return
	}

	tests := []struct {
		name          string
		barrier       string
		wantRevision  uint64
		wantAllocator uint64
		wantHead      bool
	}{
		{name: "before apply update reloads old commit", barrier: "apply-before-update", wantRevision: 0, wantAllocator: 1},
		{name: "during apply callback rolls back complete candidate", barrier: "apply-during-update", wantRevision: 0, wantAllocator: 1},
		{name: "after apply commit reloads complete candidate", barrier: "apply-after-update", wantRevision: 1, wantAllocator: 3, wantHead: true},
		{name: "effect before ack redelivers same head", barrier: "effect-before-ack", wantRevision: 1, wantAllocator: 3, wantHead: true},
		{name: "during ack callback retains old head", barrier: "ack-during-update", wantRevision: 1, wantAllocator: 3, wantHead: true},
		{name: "after ack commit does not redeliver head", barrier: "ack-after-update", wantRevision: 1, wantAllocator: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			barrierPath := filepath.Join(runtime, tt.barrier+".ready")
			helper := newCrashHelper(os.Args[0], runtime, tt.barrier)
			if err := helper.cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { helper.cleanup(t) })
			go func() { helper.exitResult <- helper.cmd.Wait() }()

			waitForCrashBarrier(t, helper, barrierPath)
			if err := helper.cmd.Process.Kill(); err != nil {
				t.Fatalf("kill crash helper: %v; %s", err, helper.diagnostics())
			}
			if err, ok := helper.collectExit(crashExitTimeout); !ok {
				t.Fatalf("timed out reaping killed crash helper; %s", helper.diagnostics())
			} else if err == nil {
				t.Fatalf("crash helper exited without being killed; %s", helper.diagnostics())
			}

			t.Setenv("XDG_RUNTIME_DIR", runtime)
			store, err := OpenSessionStore()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			state, err := store.Load()
			if err != nil {
				t.Fatal(err)
			}
			if state.Snapshot.Revision() != tt.wantRevision || state.AllocatorNext != tt.wantAllocator {
				t.Fatalf("state revision/allocator=%d/%d want=%d/%d", state.Snapshot.Revision(), state.AllocatorNext, tt.wantRevision, tt.wantAllocator)
			}
			head, present, err := store.Head()
			if err != nil {
				t.Fatal(err)
			}
			if present != tt.wantHead {
				t.Fatalf("head present=%v want=%v", present, tt.wantHead)
			}
			if present && intentIDOf(head) != (domain.IntentID{Revision: 1}) {
				t.Fatalf("redelivered id=%+v", intentIDOf(head))
			}
			if tt.barrier == "ack-after-update" {
				if err := store.AckHead(domain.IntentID{Revision: 1}); err != nil {
					t.Fatalf("durable watermark did not make duplicate ack idempotent: %v", err)
				}
			}
		})
	}
}

func runCrashScenario(t *testing.T) {
	runtime := os.Getenv("NEFERTTY_CRASH_RUNTIME")
	barrier := os.Getenv("NEFERTTY_CRASH_BARRIER")
	t.Setenv("XDG_RUNTIME_DIR", runtime)
	storePort, err := OpenSessionStore()
	if err != nil {
		t.Fatal(err)
	}
	store := storePort.(*boltSessionStore)

	reach := func() {
		if err := os.WriteFile(filepath.Join(runtime, barrier+".ready"), []byte("ready"), 0o600); err != nil {
			t.Fatal(err)
		}
		for {
			time.Sleep(time.Second)
		}
	}

	switch barrier {
	case "apply-before-update":
		reach()
	case "apply-during-update":
		req := crashCommit(t)
		prepared, err := prepareCommit(req)
		if err != nil {
			t.Fatal(err)
		}
		err = store.db.Update(func(tx *bbolt.Tx) error {
			if commitErr := store.commitTx(tx, req, prepared); commitErr != nil {
				return commitErr
			}
			reach()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	case "apply-after-update":
		if err := store.Commit(crashCommit(t)); err != nil {
			t.Fatal(err)
		}
		reach()
	case "effect-before-ack":
		if err := store.Commit(crashCommit(t)); err != nil {
			t.Fatal(err)
		}
		if _, present, err := store.Head(); err != nil || !present {
			t.Fatalf("head present=%v err=%v", present, err)
		}
		reach()
	case "ack-during-update":
		if err := store.Commit(crashCommit(t)); err != nil {
			t.Fatal(err)
		}
		err = store.db.Update(func(tx *bbolt.Tx) error {
			if ackErr := store.ackHeadTx(tx, domain.IntentID{Revision: 1}); ackErr != nil {
				return ackErr
			}
			reach()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	case "ack-after-update":
		if err := store.Commit(crashCommit(t)); err != nil {
			t.Fatal(err)
		}
		if err := store.AckHead(domain.IntentID{Revision: 1}); err != nil {
			t.Fatal(err)
		}
		reach()
	default:
		t.Fatalf("unknown barrier %q", barrier)
	}
}

func crashCommit(t *testing.T) ports.CommitRequest {
	t.Helper()
	req := testCommit(t)
	req.CandidateState.AllocatorNext = 3
	return req
}

const (
	crashBarrierTimeout = 10 * time.Second
	crashExitTimeout    = 2 * time.Second
	crashOutputLimit    = 4 << 10
)

type crashHelper struct {
	cmd         *exec.Cmd
	stdout      bytes.Buffer
	stderr      bytes.Buffer
	exitResult  chan error
	waited      bool
	waitErr     error
	waitRunning bool
}

func newCrashHelper(executable, runtime, barrier string) *crashHelper {
	helper := &crashHelper{exitResult: make(chan error, 1), waitRunning: true}
	helper.cmd = exec.Command(executable, "-test.run=^TestCrashMatrix$", "-test.count=1")
	helper.cmd.Env = append(os.Environ(),
		crashHelperEnvironment+"=1",
		"NEFERTTY_CRASH_RUNTIME="+runtime,
		"NEFERTTY_CRASH_BARRIER="+barrier,
	)
	helper.cmd.Stdout = &helper.stdout
	helper.cmd.Stderr = &helper.stderr
	return helper
}

func (h *crashHelper) collectExit(timeout time.Duration) (error, bool) {
	if h.waited {
		return h.waitErr, true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case h.waitErr = <-h.exitResult:
		h.waited = true
		h.waitRunning = false
		return h.waitErr, true
	case <-timer.C:
		return nil, false
	}
}

func (h *crashHelper) cleanup(t *testing.T) {
	t.Helper()
	if err := h.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("cleanup could not kill crash helper: %v", err)
	}
	if _, ok := h.collectExit(crashExitTimeout); !ok {
		t.Errorf("cleanup timed out reaping crash helper; %s", h.diagnostics())
	}
}

func (h *crashHelper) diagnostics() string {
	if h.waitRunning {
		return "child output unavailable while process is still running"
	}
	return "stdout=" + boundedCrashOutput(h.stdout.Bytes()) + "; stderr=" + boundedCrashOutput(h.stderr.Bytes())
}

func boundedCrashOutput(output []byte) string {
	if len(output) > crashOutputLimit {
		output = output[len(output)-crashOutputLimit:]
		return "<truncated> " + string(output)
	}
	if len(output) == 0 {
		return "<empty>"
	}
	return string(output)
}

func waitForCrashBarrier(t *testing.T, helper *crashHelper, path string) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(crashBarrierTimeout)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			if _, err := os.Stat(path); err == nil {
				return
			}
		case helper.waitErr = <-helper.exitResult:
			helper.waited = true
			helper.waitRunning = false
			t.Fatalf("crash helper exited before barrier %s: %v; %s", path, helper.waitErr, helper.diagnostics())
		case <-timer.C:
			killErr := helper.cmd.Process.Kill()
			waitErr, reaped := helper.collectExit(crashExitTimeout)
			t.Fatalf("timed out waiting for barrier %s (kill error=%v, reaped=%v, exit error=%v); %s", path, killErr, reaped, waitErr, helper.diagnostics())
		}
	}
}

// Compile-time guard that crash orchestration uses only the public store shape
// outside the two transaction rollback scenarios.
var _ ports.SessionStore = (*boltSessionStore)(nil)
