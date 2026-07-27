//go:build linux

package adapters

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"github.com/creack/pty"
)

func TestPTYSupervisor(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "ensure is idempotent and rejects a conflicting leaf", run: testPTYEnsureIdentity},
		{name: "cancels ensure while preserving late launch cleanup ownership", run: testPTYLaunchCancellation},
		{name: "bounds close while an accepted launch is blocked", run: testPTYBlockedLaunchClose},
		{name: "bounds post-start cleanup while Wait is blocked", run: testPTYBlockedLaunchCollection},
		{name: "bounds termination while process collection is blocked", run: testPTYBlockedProcessCollection},
		{name: "bounds close while process collection is blocked", run: testPTYBlockedProcessClose},
		{name: "bounds termination while writer shutdown is stalled", run: testPTYStalledWriterTermination},
		{name: "bounds termination while reader shutdown is stalled", run: testPTYStalledReaderTermination},
		{name: "bounds close while launcher join is stalled", run: testPTYStalledLauncherClose},
		{name: "round trips full input through real PTY output", run: testPTYInputOutput},
		{name: "retries interrupted and idle nonblocking reads", run: testPTYRetryableRead},
		{name: "retries short writes until the complete input is written", run: testPTYShortWrite},
		{name: "interrupts blocked and queued writes on cancellation", run: testPTYBlockedWriteCancellation},
		{name: "applies initial live and pending resize", run: testPTYResize},
		{name: "reports spontaneous exit once after EOF or EIO", run: testPTYSpontaneousExit},
		{name: "treats EOF and EIO reads independently as normal", run: testPTYReadEnd},
		{name: "kills a producer after an unexpected read failure", run: testPTYReadFailure},
		{name: "unblocks a blocked master read during termination", run: testPTYBlockedReadTermination},
		{name: "interrupts a blocked master write during termination and close", run: testPTYBlockedWriteShutdown},
		{name: "waits exactly once for a registered process", run: testPTYUniqueWait},
		{name: "terminates absent PTYs and escalates TERM to KILL", run: testPTYTerminate},
		{name: "returns sorted status and immutable replay baseline", run: testPTYBaseline},
		{name: "retires replay metadata for terminal PTYs", run: testPTYReplayRetirement},
		{name: "marks event queue saturation fatal", run: testPTYEventOverflow},
		{name: "reports start failure and validates unavailable operations", run: testPTYFailures},
		{name: "collects process and master after post-start resize failure", run: testPTYPostStartCleanup},
		{name: "retries shell resolution after an unavailable spawn", run: testPTYResolveRetry},
		{name: "closes every process and the launcher idempotently", run: testPTYClose},
		{name: "reports signal failure after fallback cleanup", run: testPTYCloseSignalFailure},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

func testPTYLaunchCancellation(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	var waits atomic.Int32
	var signals atomic.Int32
	var pgid atomic.Int64
	supervisor := newTestPTYSupervisor(t, "trap '' HUP TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.beforeStart = func() {
			close(entered)
			<-release
		}
		config.signalGroup = func(processGroup int, signal syscall.Signal) error {
			signals.Add(1)
			pgid.Store(int64(processGroup))
			return signalProcessGroup(processGroup, signal)
		}
		config.waitCommand = func(command *exec.Cmd) error {
			waits.Add(1)
			return command.Wait()
		}
	})

	ensureCtx, cancelEnsure := context.WithCancel(context.Background())
	ensureResult := make(chan error, 1)
	go func() {
		_, err := supervisor.Ensure(ensureCtx, 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
		ensureResult <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("launcher did not reach blocked start")
	}

	cancelEnsure()
	var ensureErr error
	ensureReturned := false
	select {
	case ensureErr = <-ensureResult:
		ensureReturned = true
	case <-time.After(500 * time.Millisecond):
		t.Error("canceled Ensure remained blocked waiting for its launch result")
	}

	closeResult := make(chan error, 1)
	go func() { closeResult <- supervisor.Close(context.Background()) }()
	select {
	case err := <-closeResult:
		t.Fatalf("Close completed before the accepted launch resolved: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	releaseOnce.Do(func() { close(release) })
	if !ensureReturned {
		select {
		case ensureErr = <-ensureResult:
		case <-time.After(5 * time.Second):
			t.Fatal("Ensure did not complete after the launch resolved")
		}
	}
	if !errors.Is(ensureErr, context.Canceled) {
		t.Errorf("canceled Ensure error = %v, want context canceled", ensureErr)
	}
	select {
	case err := <-closeResult:
		if err != nil {
			t.Fatalf("Close after late launch cleanup: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not complete after the accepted launch resolved")
	}

	if got := waits.Load(); got != 1 {
		t.Errorf("late launch Wait calls = %d, want 1", got)
	}
	if got := signals.Load(); got != 1 {
		t.Errorf("late launch cleanup signals = %d, want 1", got)
	}
	if got := int(pgid.Load()); got <= 0 {
		t.Errorf("late launch process group = %d, want positive", got)
	} else if err := signalProcessGroup(got, 0); !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("late launch process group %d remains after Close: %v", got, err)
	}
	supervisor.mu.Lock()
	processes := len(supervisor.processes)
	pending := len(supervisor.pending)
	supervisor.mu.Unlock()
	if processes != 0 || pending != 0 {
		t.Errorf("process/pending entries after Close = %d/%d, want 0/0", processes, pending)
	}
}

func testPTYBlockedLaunchClose(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	supervisor := newTestPTYSupervisor(t, "trap '' HUP TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.beforeStart = func() {
			close(entered)
			<-release
		}
	})
	ensureResult := make(chan error, 1)
	go func() {
		_, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
		ensureResult <- err
	}()
	awaitTestSignal(t, entered, "launcher did not accept blocked launch")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := supervisor.Close(ctx)
	if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v, want typed PTYUnavailable deadline", err)
	}

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-ensureResult:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Ensure after concurrent Close = %v, want closed pipe", err)
		}
	case <-time.After(time.Second):
		t.Fatal("accepted launch did not finish after release")
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := supervisor.Close(ctx); err != nil {
		t.Fatalf("Close after accepted launch cleanup: %v", err)
	}
}

func testPTYBlockedLaunchCollection(t *testing.T) {
	resizeErr := errors.New("injected initial resize failure")
	waitEntered := make(chan struct{})
	releaseWait := make(chan struct{})
	var waits atomic.Int32
	var resizeCalls atomic.Int32
	var waitEnteredOnce sync.Once
	supervisor := newTestPTYSupervisor(t, "trap '' HUP TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.resizeFile = func(file *os.File, size *pty.Winsize) error {
			if resizeCalls.Add(1) == 1 {
				return resizeErr
			}
			return pty.Setsize(file, size)
		}
		config.waitCommand = func(command *exec.Cmd) error {
			waits.Add(1)
			waitEnteredOnce.Do(func() { close(waitEntered) })
			<-releaseWait
			return command.Wait()
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := supervisor.Ensure(ctx, 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
		result <- err
	}()
	awaitTestSignal(t, waitEntered, "post-start cleanup did not begin Wait")
	select {
	case err := <-result:
		if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, resizeErr) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Ensure cleanup error = %v, want resize failure joined with typed deadline", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Ensure remained blocked by launch collection")
	}
	if got := waits.Load(); got != 1 {
		t.Fatalf("blocked launch Wait calls = %d, want 1", got)
	}
	close(releaseWait)
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), time.Second)
	defer cancelRetry()
	status, err := supervisor.Ensure(retryCtx, 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
	if err != nil || status.PID <= 0 {
		t.Fatalf("Ensure retry after late Wait = %#v, %v", status, err)
	}
	awaitAtomicCount(t, &waits, 2, "registered retry did not take Wait ownership")
	supervisor.mu.Lock()
	process, pending := supervisor.processes[2], supervisor.pending[2]
	supervisor.mu.Unlock()
	if process == nil || pending != nil {
		t.Fatalf("retry ownership process/pending = %v/%v, want present/nil", process != nil, pending != nil)
	}
}

func testPTYBlockedProcessCollection(t *testing.T) {
	waitEntered := make(chan struct{})
	releaseWait := make(chan struct{})
	var waits atomic.Int32
	var waitEnteredOnce sync.Once
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.waitCommand = func(command *exec.Cmd) error {
			waits.Add(1)
			waitEnteredOnce.Do(func() { close(waitEntered) })
			<-releaseWait
			return command.Wait()
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	awaitTestSignal(t, waitEntered, "registered process collection did not enter Wait")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := supervisor.Terminate(ctx, 2)
	if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Terminate error = %v, want typed PTYUnavailable deadline", err)
	}
	if got := waits.Load(); got != 1 {
		t.Fatalf("blocked process Wait calls = %d, want 1", got)
	}
	close(releaseWait)
	collectionCtx, cancelCollection := context.WithTimeout(context.Background(), time.Second)
	defer cancelCollection()
	if err := supervisor.Terminate(collectionCtx, 2); err != nil {
		t.Fatalf("Terminate after releasing process collection: %v", err)
	}
	supervisor.mu.Lock()
	remaining := supervisor.processes[2]
	supervisor.mu.Unlock()
	if remaining != nil || waits.Load() != 1 {
		t.Fatalf("late collection process/waits = %v/%d, want nil/1", remaining != nil, waits.Load())
	}
}

func testPTYBlockedProcessClose(t *testing.T) {
	waitEntered := make(chan struct{})
	releaseWait := make(chan struct{})
	var waits atomic.Int32
	var waitEnteredOnce sync.Once
	supervisor := newTestPTYSupervisor(t, "trap '' HUP TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.waitCommand = func(command *exec.Cmd) error {
			waits.Add(1)
			waitEnteredOnce.Do(func() { close(waitEntered) })
			<-releaseWait
			return command.Wait()
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	awaitTestSignal(t, waitEntered, "Close collection process did not enter Wait")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := supervisor.Close(ctx)
	if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v, want typed PTYUnavailable deadline", err)
	}
	if waits.Load() != 1 {
		t.Fatalf("Close process Wait calls = %d, want 1", waits.Load())
	}
	close(releaseWait)
	collectionCtx, cancelCollection := context.WithTimeout(context.Background(), time.Second)
	defer cancelCollection()
	if err := supervisor.Close(collectionCtx); err != nil {
		t.Fatalf("Close retry after late Wait: %v", err)
	}
	supervisor.mu.Lock()
	remaining := supervisor.processes[2]
	supervisor.mu.Unlock()
	if remaining != nil || waits.Load() != 1 {
		t.Fatalf("Close late collection process/waits = %v/%d, want nil/1", remaining != nil, waits.Load())
	}
}

func testPTYStalledWriterTermination(t *testing.T) {
	writeEntered := make(chan struct{})
	releaseWrite := make(chan struct{})
	var enterOnce sync.Once
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.writeFile = func(file *os.File, data []byte) (int, error) {
			enterOnce.Do(func() { close(writeEntered) })
			<-releaseWrite
			return syscall.Write(int(file.Fd()), data)
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	writeResult := make(chan error, 1)
	go func() { writeResult <- supervisor.Write(context.Background(), 2, []byte("blocked")) }()
	awaitTestSignal(t, writeEntered, "writer did not enter stalled write")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	err := supervisor.Terminate(ctx, 2)
	cancel()
	if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, context.DeadlineExceeded) {
		close(releaseWrite)
		t.Fatalf("Terminate error = %v, want typed PTYUnavailable deadline", err)
	}
	close(releaseWrite)
	collectionCtx, cancelCollection := context.WithTimeout(context.Background(), time.Second)
	defer cancelCollection()
	if err := supervisor.Terminate(collectionCtx, 2); err != nil {
		t.Fatalf("Terminate after releasing writer: %v", err)
	}
	select {
	case <-writeResult:
	case <-collectionCtx.Done():
		t.Fatalf("stalled Write did not finish: %v", collectionCtx.Err())
	}
}

func testPTYStalledReaderTermination(t *testing.T) {
	readEntered := make(chan struct{})
	releaseRead := make(chan struct{})
	var enterOnce sync.Once
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.readFile = func(*os.File, []byte) (int, error) {
			enterOnce.Do(func() { close(readEntered) })
			<-releaseRead
			return 0, io.EOF
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	awaitTestSignal(t, readEntered, "reader did not enter stalled read")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	err := supervisor.Terminate(ctx, 2)
	cancel()
	if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, context.DeadlineExceeded) {
		close(releaseRead)
		t.Fatalf("Terminate error = %v, want typed PTYUnavailable deadline", err)
	}
	close(releaseRead)
	collectionCtx, cancelCollection := context.WithTimeout(context.Background(), time.Second)
	defer cancelCollection()
	if err := supervisor.Terminate(collectionCtx, 2); err != nil {
		t.Fatalf("Terminate after releasing reader: %v", err)
	}
}

func testPTYStalledLauncherClose(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "exit 0", nil)
	realLauncherDone := supervisor.launcherDone
	stalledLauncherDone := make(chan struct{})
	supervisor.launcherDone = stalledLauncherDone

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	err := supervisor.Close(ctx)
	cancel()
	if ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, context.DeadlineExceeded) {
		close(stalledLauncherDone)
		t.Fatalf("Close error = %v, want typed PTYUnavailable deadline", err)
	}
	supervisor.launcherDone = realLauncherDone
	collectionCtx, cancelCollection := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelCollection()
	if err := supervisor.Close(collectionCtx); err != nil {
		close(stalledLauncherDone)
		t.Fatalf("Close did not retry the launcher join with its caller context: %v", err)
	}
	close(stalledLauncherDone)
}

func awaitTestSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal(message)
	}
}

func awaitAtomicCount(t *testing.T, value *atomic.Int32, want int32, message string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for value.Load() != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s: got %d, want %d", message, value.Load(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func testPTYPostStartCleanup(t *testing.T) {
	resizeErr := errors.New("injected initial resize failure")
	var master *os.File
	var pgid atomic.Int64
	var waits atomic.Int32
	supervisor := newTestPTYSupervisor(t, "trap '' HUP TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.resizeFile = func(file *os.File, _ *pty.Winsize) error {
			master = file
			return resizeErr
		}
		config.signalGroup = func(processGroup int, signal syscall.Signal) error {
			pgid.Store(int64(processGroup))
			return signalProcessGroup(processGroup, signal)
		}
		config.waitCommand = func(command *exec.Cmd) error {
			waits.Add(1)
			return command.Wait()
		}
	})

	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, resizeErr) {
		t.Fatalf("Ensure error = %v, want PTYUnavailable wrapping resize failure", err)
	}
	if master == nil {
		t.Fatal("resize was not attempted with the launched master")
	}
	if _, err := master.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("master Stat after cleanup = %v, want closed file", err)
	}
	if got := waits.Load(); got != 1 {
		t.Fatalf("post-start Wait calls = %d, want 1", got)
	}
	if got := int(pgid.Load()); got <= 0 {
		t.Fatalf("cleanup process group = %d, want positive", got)
	} else if err := signalProcessGroup(got, 0); !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("process group %d remains after cleanup: %v", got, err)
	}
	supervisor.mu.Lock()
	process := supervisor.processes[2]
	supervisor.mu.Unlock()
	if process != nil {
		t.Fatal("post-start failure left a registered process")
	}
}

func testPTYUniqueWait(t *testing.T) {
	var waits atomic.Int32
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.waitCommand = func(command *exec.Cmd) error {
			waits.Add(1)
			return command.Wait()
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := supervisor.Terminate(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if got := waits.Load(); got != 1 {
		t.Fatalf("Wait calls = %d, want 1", got)
	}
}

func testPTYBlockedReadTermination(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	supervisor.mu.Lock()
	process := supervisor.processes[2]
	supervisor.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := supervisor.Terminate(ctx, 2); err != nil {
		t.Fatal(err)
	}
	select {
	case <-process.readerDone:
	case <-ctx.Done():
		t.Fatalf("blocked master read did not unblock: %v", ctx.Err())
	}
}

func testPTYBlockedWriteShutdown(t *testing.T) {
	tests := []struct {
		name string
		stop func(context.Context, *PTYSupervisor) error
	}{
		{name: "terminate", stop: func(ctx context.Context, supervisor *PTYSupervisor) error {
			return supervisor.Terminate(ctx, 2)
		}},
		{name: "close", stop: func(ctx context.Context, supervisor *PTYSupervisor) error {
			return supervisor.Close(ctx)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			waiting := make(chan struct{})
			var waitingOnce sync.Once
			supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
				config.writeFile = func(*os.File, []byte) (int, error) {
					return 0, syscall.EAGAIN
				}
				config.waitWritable = func(_ *os.File, ctx context.Context, stop <-chan struct{}) error {
					waitingOnce.Do(func() { close(waiting) })
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-stop:
						return os.ErrClosed
					}
				}
			})
			if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
				t.Fatal(err)
			}
			writeResult := make(chan error, 1)
			go func() { writeResult <- supervisor.Write(context.Background(), 2, []byte("blocked")) }()
			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("write did not block waiting for a writable master")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := test.stop(ctx, supervisor); err != nil {
				t.Fatalf("shutdown with blocked write: %v", err)
			}
			select {
			case err := <-writeResult:
				if ports.RuntimeCodeOf(err) != ports.PTYUnavailable {
					t.Fatalf("blocked Write code = %v, want PTYUnavailable", ports.RuntimeCodeOf(err))
				}
			case <-ctx.Done():
				t.Fatalf("blocked Write remained active after shutdown: %v", ctx.Err())
			}
		})
	}
}

func testPTYReadEnd(t *testing.T) {
	tests := []struct {
		name    string
		readErr error
	}{
		{name: "EOF", readErr: io.EOF},
		{name: "EIO", readErr: syscall.EIO},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
				config.readFile = func(*os.File, []byte) (int, error) { return 0, test.readErr }
			})
			if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := supervisor.Terminate(ctx, 2); err != nil {
				t.Fatal(err)
			}
			event, err := supervisor.NextEvent(ctx)
			if err != nil {
				t.Fatalf("normal %v read returned error: %v", test.readErr, err)
			}
			if event.Kind != ports.PTYEventExit {
				t.Fatalf("event after %v read = %#v, want exit", test.readErr, event)
			}
		})
	}
}

func testPTYReadFailure(t *testing.T) {
	readErr := errors.New("injected PTY read failure")
	supervisor := newTestPTYSupervisor(t, "trap '' HUP TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
		config.readFile = func(*os.File, []byte) (int, error) { return 0, readErr }
	})
	status, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := supervisor.NextEvent(ctx); ports.RuntimeCodeOf(err) != ports.PTYUnavailable || !errors.Is(err, readErr) {
		t.Fatalf("NextEvent error = %v, want PTYUnavailable wrapping read failure", err)
	}
	for {
		if err := signalProcessGroup(status.PGID, 0); errors.Is(err, os.ErrProcessDone) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("process group survived terminal read failure: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestLaunchLoopTeardown(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "publishes completion only after unlocking its OS thread", run: func(t *testing.T) {
			requests := make(chan launchRequest)
			stop := make(chan struct{})
			close(stop)
			done := make(chan struct{})
			var unlocked atomic.Bool
			go launchLoopWithThreadHooks(requests, stop, done, func() {}, func() { unlocked.Store(true) })
			select {
			case <-done:
				if !unlocked.Load() {
					t.Fatal("launcher completion published before OS thread unlock")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("launcher did not complete")
			}
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { test.run(t) })
	}
}

func testPTYResolveRetry(t *testing.T) {
	shell := writeTestShell(t, "printf ready\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done")
	home := t.TempDir()
	var attempts atomic.Int32
	supervisor := newPTYSupervisor(supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			if attempts.Add(1) == 1 {
				return shellSpec{}, errors.New("passwd temporarily unavailable")
			}
			return shellSpec{Path: shell, Home: home, Args: []string{"-test-shell"}, Env: os.Environ()}, nil
		},
		replayLimits: defaultReplayLimits(),
		eventLimit:   maxPTYEvents,
	})
	t.Cleanup(func() { closePTYSupervisor(t, supervisor) })

	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); ports.RuntimeCodeOf(err) != ports.PTYUnavailable {
		t.Fatalf("first Ensure code = %v, want PTYUnavailable", ports.RuntimeCodeOf(err))
	}
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatalf("retry Ensure: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("resolver attempts = %d, want 2", got)
	}
}

func testPTYEnsureIdentity(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	type ensureResult struct {
		status ports.PTYStatus
		err    error
	}
	results := make(chan ensureResult, 8)
	var wait sync.WaitGroup
	for range 8 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			status, err := supervisor.Ensure(context.Background(), 10, 20, ports.PTYSize{Rows: 24, Cols: 80})
			results <- ensureResult{status: status, err: err}
		}()
	}
	wait.Wait()
	close(results)
	var first ports.PTYStatus
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if first.PID == 0 {
			first = result.status
		}
		if result.status.PID != first.PID || result.status.PGID != first.PGID {
			t.Fatalf("concurrent Ensure started another process: first=%#v result=%#v", first, result.status)
		}
	}
	second, err := supervisor.Ensure(context.Background(), 10, 20, ports.PTYSize{Rows: 50, Cols: 100})
	if err != nil {
		t.Fatal(err)
	}
	if first.PID != second.PID || first.PGID != second.PGID {
		t.Fatalf("idempotent Ensure started another process: first=%#v second=%#v", first, second)
	}
	if _, err := supervisor.Ensure(context.Background(), 11, 20, ports.PTYSize{Rows: 24, Cols: 80}); ports.RuntimeCodeOf(err) != ports.RuntimeInvariant {
		t.Fatalf("conflicting Ensure code = %v, want RuntimeInvariant", ports.RuntimeCodeOf(err))
	}
}

func testPTYInputOutput(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "IFS= read -r line\nprintf 'reply:%s\\n' \"$line\"\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	input := []byte("hello\n")
	if err := supervisor.Write(context.Background(), 2, input); err != nil {
		t.Fatal(err)
	}
	input[0] = 'X'
	output := awaitPTYOutputContaining(t, supervisor, 2, "reply:hello")
	output.Data[0] = 'X'
	baseline, err := supervisor.Baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Release()
	if strings.Contains(string(replayData(baseline.Replays()[0])), "Xello") {
		t.Fatal("published output mutation changed replay storage")
	}
}

func testPTYRetryableRead(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "publishes later output once after EAGAIN and EINTR", run: func(t *testing.T) {
			var reads atomic.Int32
			var waits atomic.Int32
			supervisor := newTestPTYSupervisor(t, "printf 'later\\n'\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
				config.readFile = func(file *os.File, data []byte) (int, error) {
					switch reads.Add(1) {
					case 1:
						return 0, syscall.EAGAIN
					case 2:
						return 0, syscall.EINTR
					default:
						return file.Read(data)
					}
				}
				config.waitCommand = func(command *exec.Cmd) error {
					waits.Add(1)
					return command.Wait()
				}
			})
			if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			event, err := supervisor.NextEvent(ctx)
			if err != nil {
				t.Fatalf("NextEvent after retryable reads: %v", err)
			}
			if event.Kind != ports.PTYEventOutput || event.Output.PTYID != 2 || event.Output.Offset != 0 || !strings.Contains(string(event.Output.Data), "later") {
				t.Fatalf("event after retryable reads = %#v, want first later output", event)
			}
			if reads.Load() < 3 {
				t.Fatalf("read calls = %d, want EAGAIN, EINTR, and output read", reads.Load())
			}
			baseline, err := supervisor.Baseline(ctx)
			if err != nil {
				t.Fatal(err)
			}
			replays := baseline.Replays()
			if len(replays) != 1 || replays[0].PTYID != 2 || replays[0].FirstOffset != event.Output.Offset || !strings.Contains(string(replayData(replays[0])), "later") {
				baseline.Release()
				t.Fatalf("replay after retryable reads = %#v, want published output", replays)
			}
			baseline.Release()
			supervisor.mu.Lock()
			process := supervisor.processes[2]
			supervisor.mu.Unlock()
			if process == nil {
				t.Fatal("retryable read prematurely retired the live process")
			}
			probeCtx, cancelProbe := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancelProbe()
			if duplicate, err := supervisor.NextEvent(probeCtx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("event after first output = %#v, %v; want no duplicate or fatal event", duplicate, err)
			}
			if err := supervisor.Terminate(ctx, 2); err != nil {
				t.Fatal(err)
			}
			if waits.Load() != 1 {
				t.Fatalf("Wait calls = %d, want 1", waits.Load())
			}
		}},
		{name: "termination bounds an idle EAGAIN reader", run: func(t *testing.T) {
			readEntered := make(chan struct{})
			var enterOnce sync.Once
			var waits atomic.Int32
			supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
				config.readFile = func(*os.File, []byte) (int, error) {
					enterOnce.Do(func() { close(readEntered) })
					return 0, syscall.EAGAIN
				}
				config.waitCommand = func(command *exec.Cmd) error {
					waits.Add(1)
					return command.Wait()
				}
			})
			if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
				t.Fatal(err)
			}
			awaitTestSignal(t, readEntered, "reader did not observe idle EAGAIN")
			supervisor.mu.Lock()
			process := supervisor.processes[2]
			supervisor.mu.Unlock()
			if process == nil {
				t.Fatal("idle EAGAIN retired the process before termination")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			if err := supervisor.Terminate(ctx, 2); err != nil {
				t.Fatalf("Terminate idle reader: %v", err)
			}
			for _, done := range []<-chan struct{}{process.readerDone, process.done} {
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatalf("idle reader lifecycle remained active: %v", ctx.Err())
				}
			}
			if _, err := process.master.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("master Stat after idle reader termination = %v, want closed", err)
			}
			if waits.Load() != 1 {
				t.Fatalf("Wait calls = %d, want 1", waits.Load())
			}
			event, err := supervisor.NextEvent(ctx)
			if err != nil || event.Kind != ports.PTYEventExit {
				t.Fatalf("event after idle reader termination = %#v, %v; want normal exit", event, err)
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { test.run(t) })
	}
}

func testPTYShortWrite(t *testing.T) {
	var calls atomic.Int32
	supervisor := newTestPTYSupervisor(t, "IFS= read -r line\nprintf 'seen:%s\\n' \"$line\"", func(config *supervisorConfig) {
		config.writeFile = func(file *os.File, data []byte) (int, error) {
			if calls.Add(1) == 1 {
				return 0, syscall.EINTR
			}
			if len(data) > 2 {
				data = data[:2]
			}
			return syscall.Write(int(file.Fd()), data)
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	if err := supervisor.Write(context.Background(), 2, []byte("ping\n")); err != nil {
		t.Fatal(err)
	}
	awaitPTYOutputContaining(t, supervisor, 2, "seen:ping")
	if calls.Load() < 4 {
		t.Fatalf("write calls = %d, want at least 4", calls.Load())
	}
}

func testPTYBlockedWriteCancellation(t *testing.T) {
	waiting := make(chan struct{})
	var waitingOnce sync.Once
	var calls atomic.Int32
	var writtenMu sync.Mutex
	var written []byte
	supervisor := newTestPTYSupervisor(t, "IFS= read -r line\nprintf 'seen:%s\\n' \"$line\"", func(config *supervisorConfig) {
		config.writeFile = func(file *os.File, data []byte) (int, error) {
			if calls.Add(1) == 1 {
				writtenMu.Lock()
				written = append([]byte(nil), data...)
				writtenMu.Unlock()
				return 0, syscall.EAGAIN
			}
			return syscall.Write(int(file.Fd()), data)
		}
		config.waitWritable = func(_ *os.File, ctx context.Context, stop <-chan struct{}) error {
			waitingOnce.Do(func() { close(waiting) })
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-stop:
				return os.ErrClosed
			}
		}
	})
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}

	firstData := []byte("first\n")
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstResult := make(chan error, 1)
	go func() { firstResult <- supervisor.Write(firstCtx, 2, firstData) }()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("first write did not block waiting for a writable master")
	}
	firstData[0] = 'X'

	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	queuedResult := make(chan error, 1)
	go func() { queuedResult <- supervisor.Write(queuedCtx, 2, []byte("queued\n")) }()
	cancelQueued()
	select {
	case err := <-queuedResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queued Write error = %v, want context canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued Write did not return after cancellation")
	}

	cancelFirst()
	select {
	case err := <-firstResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocking Write error = %v, want context canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocking Write did not return after cancellation")
	}
	if err := supervisor.Write(context.Background(), 2, []byte("next\n")); err != nil {
		t.Fatalf("Write after interrupted request: %v", err)
	}
	awaitPTYOutputContaining(t, supervisor, 2, "seen:next")

	writtenMu.Lock()
	gotWritten := append([]byte(nil), written...)
	writtenMu.Unlock()
	if !bytes.Equal(gotWritten, []byte("first\n")) {
		t.Fatalf("writer retained caller bytes = %q, want first\\n", gotWritten)
	}
}

func testPTYResize(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "live", run: func(t *testing.T) {
			supervisor := newTestPTYSupervisor(t, "printf 'initial:'; stty size\nwhile IFS= read -r line; do [ \"$line\" = size ] && { printf 'size:'; stty size; }; done", nil)
			if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
				t.Fatal(err)
			}
			awaitPTYOutputContaining(t, supervisor, 2, "24 80")
			if err := supervisor.Resize(context.Background(), 2, ports.PTYSize{Rows: 40, Cols: 100}); err != nil {
				t.Fatal(err)
			}
			if err := supervisor.Write(context.Background(), 2, []byte("size\n")); err != nil {
				t.Fatal(err)
			}
			awaitPTYOutputContaining(t, supervisor, 2, "40 100")
		}},
		{name: "pending", run: func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			supervisor := newTestPTYSupervisor(t, "stty size\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
				config.beforeStart = func() {
					close(entered)
					<-release
				}
			})
			result := make(chan error, 1)
			go func() {
				_, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
				result <- err
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("launcher did not reach pending start")
			}
			if err := supervisor.Resize(context.Background(), 2, ports.PTYSize{Rows: 40, Cols: 100}); err != nil {
				close(release)
				t.Fatal(err)
			}
			close(release)
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("pending Ensure did not complete")
			}
			awaitPTYOutputContaining(t, supervisor, 2, "40 100")
		}},
		{name: "concurrent live calls publish in kernel order", run: func(t *testing.T) {
			first := ports.PTYSize{Rows: 40, Cols: 100}
			second := ports.PTYSize{Rows: 50, Cols: 120}
			firstApplied := make(chan struct{})
			releaseFirst := make(chan struct{})
			secondStarted := make(chan struct{})
			secondApplied := make(chan struct{})
			var callMu sync.Mutex
			var calls []ports.PTYSize
			var liveCalls atomic.Int32
			supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", func(config *supervisorConfig) {
				config.resizeFile = func(_ *os.File, window *pty.Winsize) error {
					if liveCalls.Add(1) == 1 {
						return nil
					}
					size := ports.PTYSize{Rows: window.Rows, Cols: window.Cols}
					callMu.Lock()
					calls = append(calls, size)
					callMu.Unlock()
					switch size {
					case first:
						close(firstApplied)
						<-releaseFirst
					case second:
						close(secondApplied)
					}
					return nil
				}
			})
			if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
				t.Fatal(err)
			}

			results := make(chan error, 2)
			go func() { results <- supervisor.Resize(context.Background(), 2, first) }()
			select {
			case <-firstApplied:
			case <-time.After(5 * time.Second):
				t.Fatal("first resize did not reach the kernel effect")
			}
			go func() {
				close(secondStarted)
				results <- supervisor.Resize(context.Background(), 2, second)
			}()
			select {
			case <-secondStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("second resize did not start")
			}
			select {
			case <-secondApplied:
				t.Fatal("second resize reached the kernel effect while first held serialization")
			case err := <-results:
				t.Fatalf("second resize completed while first held serialization: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			close(releaseFirst)
			for range 2 {
				select {
				case err := <-results:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("concurrent resize did not complete")
				}
			}
			baseline, err := supervisor.Baseline(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer baseline.Release()
			callMu.Lock()
			gotCalls := append([]ports.PTYSize(nil), calls...)
			callMu.Unlock()
			if want := []ports.PTYSize{first, second}; !reflect.DeepEqual(gotCalls, want) {
				t.Fatalf("kernel resize order = %#v, want %#v", gotCalls, want)
			}
			if got := baseline.Statuses()[0].Size; got != second {
				t.Fatalf("reported final size = %#v, want final kernel size %#v", got, second)
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

func testPTYSpontaneousExit(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "printf goodbye\nexit 7", nil)
	if _, err := supervisor.Ensure(context.Background(), 4, 5, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	var exits []ports.PTYExit
	deadline := time.Now().Add(5 * time.Second)
	for len(exits) == 0 && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Until(deadline))
		event, err := supervisor.NextEvent(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if event.Kind == ports.PTYEventExit {
			exits = append(exits, event.Exit)
		}
	}
	if len(exits) != 1 || exits[0].ExitCode != 7 || exits[0].Signaled {
		t.Fatalf("exits = %#v", exits)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if event, err := supervisor.NextEvent(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second exit event = %#v, error = %v", event, err)
	}
}

func testPTYTerminate(t *testing.T) {
	var signalMu sync.Mutex
	var signals []syscall.Signal
	supervisor := newTestPTYSupervisor(t, "trap '' TERM\nsleep 1000 &\nchild=$!\nprintf 'ready:%s\\n' \"$child\"\nwait \"$child\"", func(config *supervisorConfig) {
		config.terminationGrace = 50 * time.Millisecond
		config.signalGroup = func(pgid int, signal syscall.Signal) error {
			signalMu.Lock()
			signals = append(signals, signal)
			signalMu.Unlock()
			return signalProcessGroup(pgid, signal)
		}
	})
	if err := supervisor.Terminate(context.Background(), 999); err != nil {
		t.Fatalf("Terminate(absent) = %v", err)
	}
	if err := signalProcessGroup(1<<30, syscall.SIGTERM); !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("signal absent group = %v, want process done", err)
	}
	status, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
	if err != nil {
		t.Fatal(err)
	}
	awaitPTYOutputContaining(t, supervisor, 2, "ready")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := supervisor.Terminate(ctx, 2); err != nil {
		t.Fatal(err)
	}
	signalMu.Lock()
	gotSignals := append([]syscall.Signal(nil), signals...)
	signalMu.Unlock()
	if want := []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}; !reflect.DeepEqual(gotSignals, want) {
		t.Fatalf("termination signals = %v, want %v", gotSignals, want)
	}
	if err := supervisor.Terminate(context.Background(), 2); err != nil {
		t.Fatalf("Terminate(redelivery) = %v", err)
	}
	event, err := supervisor.NextEvent(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if event.Kind != ports.PTYEventExit || !event.Exit.Signaled || event.Exit.ExitCode != -1 {
		t.Fatalf("escalated exit = %#v", event)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := signalProcessGroup(status.PGID, 0)
		if errors.Is(err, os.ErrProcessDone) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("group %d remains after escalation: %v", status.PGID, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func testPTYBaseline(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "printf ready\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	high, err := supervisor.Ensure(context.Background(), 7, 9, ports.PTYSize{Rows: 24, Cols: 80})
	if err != nil {
		t.Fatal(err)
	}
	awaitPTYOutputContaining(t, supervisor, 9, "ready")
	low, err := supervisor.Ensure(context.Background(), 2, 3, ports.PTYSize{Rows: 30, Cols: 90})
	if err != nil {
		t.Fatal(err)
	}
	awaitPTYOutputContaining(t, supervisor, 3, "ready")
	baseline, err := supervisor.Baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Release()
	statuses := baseline.Statuses()
	replays := baseline.Replays()
	if want := []ports.PTYStatus{low, high}; !reflect.DeepEqual(statuses, want) {
		t.Fatalf("statuses = %#v, want %#v", statuses, want)
	}
	if len(replays) != 2 || replays[0].PTYID != 3 || replays[1].PTYID != 9 || !strings.Contains(string(replayData(replays[0])), "ready") || !strings.Contains(string(replayData(replays[1])), "ready") {
		t.Fatalf("replays = %#v", replays)
	}
	repeated := baseline.Replays()
	if &replays[0].Chunks[0].Data[0] != &repeated[0].Chunks[0].Data[0] {
		t.Fatal("baseline Replays copied immutable pinned data")
	}
}

func testPTYReplayRetirement(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "printf ready\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	var pinned ports.PTYBaseline
	for ptyID := domain.ObjectID(1); ptyID <= 8; ptyID++ {
		if _, err := supervisor.Ensure(context.Background(), ptyID+100, ptyID, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
			t.Fatal(err)
		}
		awaitPTYOutputContaining(t, supervisor, ptyID, "ready")
		if pinned == nil {
			var err error
			pinned, err = supervisor.Baseline(context.Background())
			if err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := supervisor.Terminate(ctx, ptyID); err != nil {
			cancel()
			t.Fatal(err)
		}
		for {
			event, err := supervisor.NextEvent(ctx)
			if err != nil {
				cancel()
				t.Fatalf("terminal event for PTY %d: %v", ptyID, err)
			}
			if event.Kind == ports.PTYEventExit && event.Exit.PTYID == ptyID {
				break
			}
		}
		cancel()
	}

	supervisor.replay.mu.Lock()
	metadata := len(supervisor.replay.byPTY)
	live := supervisor.replay.liveByteCount
	pinnedBytes := supervisor.replay.pinnedByteCount
	globalChunks := supervisor.replay.global.Len()
	supervisor.replay.mu.Unlock()
	if metadata != 0 || live != 0 || globalChunks != 0 || pinnedBytes == 0 {
		t.Fatalf("metadata/live/global/pinned after churn = %d/%d/%d/%d, want 0/0/0/positive", metadata, live, globalChunks, pinnedBytes)
	}
	if got := replayData(pinned.Replays()[0]); !strings.Contains(string(got), "ready") {
		t.Fatalf("pinned retired replay = %q, want ready", got)
	}
	pinned.Release()
	if replays := pinned.Replays(); replays != nil {
		t.Fatalf("released pinned Replays = %#v, want nil", replays)
	}
	supervisor.replay.mu.Lock()
	pinnedBytes, pinnedRefs := supervisor.replay.pinnedByteCount, supervisor.replay.pinnedRefBytes
	supervisor.replay.mu.Unlock()
	if pinnedBytes != 0 || pinnedRefs != 0 {
		t.Fatalf("pinned bytes/refs after release = %d/%d, want 0/0", pinnedBytes, pinnedRefs)
	}
}

func testPTYEventOverflow(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "while :; do printf xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done", func(config *supervisorConfig) {
		config.eventLimit = 1
	})
	statuses := make([]ports.PTYStatus, 0, 2)
	for _, ptyID := range []domain.ObjectID{2, 4} {
		status, err := supervisor.Ensure(context.Background(), ptyID-1, ptyID, ports.PTYSize{Rows: 24, Cols: 80})
		if err != nil {
			t.Fatal(err)
		}
		statuses = append(statuses, status)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		_, err := supervisor.NextEvent(ctx)
		if err == nil {
			continue
		}
		if ports.RuntimeCodeOf(err) != ports.RuntimeOverflow {
			t.Fatalf("NextEvent overflow error = %v, want RuntimeOverflow", err)
		}
		break
	}
	for _, status := range statuses {
		for {
			if err := signalProcessGroup(status.PGID, 0); errors.Is(err, os.ErrProcessDone) {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("overflow producer group %d did not quiesce: %v", status.PGID, ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

func TestBoundedPTYEvents(t *testing.T) {
	tests := []struct {
		name    string
		finish  func(*boundedPTYEvents)
		wantErr error
	}{
		{name: "failure wakes every blocked caller", finish: func(events *boundedPTYEvents) { events.fail(errPTYAbsent) }, wantErr: errPTYAbsent},
		{name: "close wakes every blocked caller", finish: func(events *boundedPTYEvents) { events.close() }, wantErr: io.EOF},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			events := newBoundedPTYEvents(1)
			const waiters = 8
			waiting := make(chan struct{}, waiters)
			results := make(chan error, waiters)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			for range waiters {
				go func() {
					_, err := events.next(eventWaitContext{Context: ctx, waiting: waiting})
					results <- err
				}()
			}
			for range waiters {
				select {
				case <-waiting:
				case <-ctx.Done():
					t.Fatalf("waiter did not reach event wait: %v", ctx.Err())
				}
			}
			test.finish(events)
			for range waiters {
				if err := <-results; !errors.Is(err, test.wantErr) {
					t.Fatalf("blocked NextEvent error = %v, want %v", err, test.wantErr)
				}
			}
		})
	}
}

type eventWaitContext struct {
	context.Context
	waiting chan<- struct{}
}

func (ctx eventWaitContext) Done() <-chan struct{} {
	ctx.waiting <- struct{}{}
	return ctx.Context.Done()
}

func testPTYFailures(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	if err := supervisor.Write(context.Background(), 77, []byte("x")); ports.RuntimeCodeOf(err) != ports.PTYUnavailable {
		t.Fatalf("Write absent code = %v", ports.RuntimeCodeOf(err))
	}
	if err := supervisor.Write(context.Background(), 77, make([]byte, ports.MaxPTYChunkBytes+1)); ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
		t.Fatalf("Write oversize code = %v", ports.RuntimeCodeOf(err))
	}
	if err := supervisor.Resize(context.Background(), 77, ports.PTYSize{Rows: 24, Cols: 80}); ports.RuntimeCodeOf(err) != ports.PTYNotFound {
		t.Fatalf("Resize absent code = %v", ports.RuntimeCodeOf(err))
	}
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{}); ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
		t.Fatalf("Ensure invalid size code = %v", ports.RuntimeCodeOf(err))
	}

	failing := newPTYSupervisor(supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			return shellSpec{Path: "/definitely/missing/nefertty-shell", Home: os.TempDir(), Args: []string{"-missing"}, Env: os.Environ()}, nil
		},
		replayLimits: defaultReplayLimits(),
		eventLimit:   maxPTYEvents,
	})
	t.Cleanup(func() { closePTYSupervisor(t, failing) })
	if _, err := failing.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); ports.RuntimeCodeOf(err) != ports.PTYUnavailable {
		t.Fatalf("Ensure missing shell code = %v, want PTYUnavailable", ports.RuntimeCodeOf(err))
	}
}

func testPTYClose(t *testing.T) {
	supervisor := newTestPTYSupervisor(t, "trap 'exit 0' TERM\nwhile :; do sleep 1; done", nil)
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := supervisor.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := supervisor.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Ensure after Close = %v, want closed pipe", err)
	}
}

func testPTYCloseSignalFailure(t *testing.T) {
	signalErr := errors.New("injected process-group signal failure")
	var failSignals atomic.Bool
	var waits atomic.Int32
	var status ports.PTYStatus
	var process *ptyProcess
	shell := writeTestShell(t, "trap '' HUP TERM\nwhile :; do :; done")
	home := t.TempDir()
	supervisor := newPTYSupervisor(supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			return shellSpec{Path: shell, Home: home, Args: []string{"-test-shell"}, Env: os.Environ()}, nil
		},
		replayLimits:     defaultReplayLimits(),
		eventLimit:       maxPTYEvents,
		terminationGrace: 50 * time.Millisecond,
		signalGroup: func(pgid int, signal syscall.Signal) error {
			if failSignals.Load() {
				return signalErr
			}
			return signalProcessGroup(pgid, signal)
		},
		waitCommand: func(command *exec.Cmd) error {
			waits.Add(1)
			return command.Wait()
		},
	})
	t.Cleanup(func() {
		failSignals.Store(false)
		if status.PGID > 0 {
			_ = signalProcessGroup(status.PGID, syscall.SIGKILL)
		}
		if process != nil {
			_ = process.master.Close()
			_ = process.cmd.Process.Kill()
			select {
			case <-process.done:
			case <-time.After(5 * time.Second):
				t.Errorf("cleanup timed out waiting for signal-failure process")
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = supervisor.Close(ctx)
	})
	var err error
	status, err = supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
	if err != nil {
		t.Fatal(err)
	}
	supervisor.mu.Lock()
	process = supervisor.processes[2]
	supervisor.mu.Unlock()
	failSignals.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstErr := supervisor.Close(ctx)
	if ports.RuntimeCodeOf(firstErr) != ports.PTYUnavailable || !errors.Is(firstErr, signalErr) {
		t.Fatalf("Close error = %v, want PTYUnavailable wrapping signal failure", firstErr)
	}
	if secondErr := supervisor.Close(ctx); secondErr != firstErr {
		t.Fatalf("idempotent Close error = %v, want same error %v", secondErr, firstErr)
	}
	for name, done := range map[string]<-chan struct{}{
		"process": process.done,
		"reader":  process.readerDone,
		"writer":  process.writerDone,
	} {
		select {
		case <-done:
		default:
			t.Fatalf("%s remained active after Close", name)
		}
	}
	if _, err := process.master.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("master Stat after Close = %v, want closed file", err)
	}
	if err := signalProcessGroup(status.PGID, 0); !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("fallback left process group %d alive: %v", status.PGID, err)
	}
	supervisor.mu.Lock()
	remaining := len(supervisor.processes)
	supervisor.mu.Unlock()
	if remaining != 0 || waits.Load() != 1 {
		t.Fatalf("remaining processes/Wait calls = %d/%d, want 0/1", remaining, waits.Load())
	}
}

func newTestPTYSupervisor(t *testing.T, shellBody string, mutate func(*supervisorConfig)) *PTYSupervisor {
	t.Helper()
	shell := writeTestShell(t, shellBody)
	home := t.TempDir()
	config := supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			return shellSpec{Path: shell, Home: home, Args: []string{"-test-shell"}, Env: os.Environ()}, nil
		},
		replayLimits:     defaultReplayLimits(),
		eventLimit:       maxPTYEvents,
		terminationGrace: 100 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&config)
	}
	supervisor := newPTYSupervisor(config)
	t.Cleanup(func() { closePTYSupervisor(t, supervisor) })
	return supervisor
}

func writeTestShell(t *testing.T, body string) string {
	t.Helper()
	path := fmt.Sprintf("%s/shell", t.TempDir())
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func closePTYSupervisor(t *testing.T, supervisor *PTYSupervisor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := supervisor.Close(ctx); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func awaitPTYOutputContaining(t *testing.T, supervisor *PTYSupervisor, ptyID domain.ObjectID, needle string) ports.PTYOutput {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var combined strings.Builder
	for {
		event, err := supervisor.NextEvent(ctx)
		if err != nil {
			t.Fatalf("NextEvent waiting for %q after %q: %v", needle, combined.String(), err)
		}
		if event.Kind == ports.PTYEventExit {
			t.Fatalf("PTY exited waiting for %q after %q: %#v", needle, combined.String(), event.Exit)
		}
		if event.Output.PTYID != ptyID {
			continue
		}
		combined.Write(event.Output.Data)
		if strings.Contains(combined.String(), needle) {
			return event.Output
		}
	}
}
