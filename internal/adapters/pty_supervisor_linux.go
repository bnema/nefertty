//go:build linux

package adapters

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"github.com/creack/pty"
	"github.com/moby/sys/user"
	"golang.org/x/sys/unix"
)

const (
	maxPTYEvents       = 256
	ptyWritePollMillis = 100
)

var (
	errPTYIdentityConflict = errors.New("PTY ID is already owned by another leaf")
	errPTYAbsent           = errors.New("PTY is not available")
	errPTYEventOverflow    = errors.New("PTY event queue overflow")
	errPTYInvalidIdentity  = errors.New("invalid PTY identity")
	errPTYInvalidInput     = errors.New("invalid PTY input size")
	errPTYInvalidSize      = errors.New("invalid PTY size")
)

// PTYSupervisorOption configures process-lifecycle details for an embedded
// session runner. Production callers use the passwd-derived defaults.
type PTYSupervisorOption func(*supervisorConfig) error

// WithPTYShell configures a deterministic shell executable. It is intended for
// process-level integration runners that must not depend on interactive shell
// startup files.
func WithPTYShell(path, home string, env []string) PTYSupervisorOption {
	return func(config *supervisorConfig) error {
		if !filepath.IsAbs(path) || !filepath.IsAbs(home) {
			return errors.New("PTY shell and home must be absolute")
		}
		shellInfo, err := os.Stat(path)
		if err != nil {
			return err
		}
		homeInfo, err := os.Stat(home)
		if err != nil {
			return err
		}
		if !shellInfo.Mode().IsRegular() || shellInfo.Mode().Perm()&0o111 == 0 || !homeInfo.IsDir() {
			return errors.New("invalid PTY shell or home")
		}
		shell := shellSpec{Path: path, Home: home, Args: []string{"-" + filepath.Base(path)}, Env: append([]string(nil), env...)}
		config.resolveShell = func() (shellSpec, error) { return shell, nil }
		return nil
	}
}

// WithPTYTerminationGrace overrides TERM escalation for an embedded runner.
func WithPTYTerminationGrace(duration time.Duration) PTYSupervisorOption {
	return func(config *supervisorConfig) error {
		if duration <= 0 {
			return errors.New("PTY termination grace must be positive")
		}
		config.terminationGrace = duration
		return nil
	}
}

type supervisorConfig struct {
	resolveShell     func() (shellSpec, error)
	replayLimits     replayLimits
	eventLimit       int
	terminationGrace time.Duration
	readFile         func(*os.File, []byte) (int, error)
	writeFile        func(*os.File, []byte) (int, error)
	waitWritable     func(*os.File, context.Context, <-chan struct{}) error
	resizeFile       func(*os.File, *pty.Winsize) error
	signalGroup      func(int, syscall.Signal) error
	waitCommand      func(*exec.Cmd) error
	beforeStart      func()
}

type pendingPTY struct {
	leafID domain.ObjectID
	size   ports.PTYSize
	done   chan struct{}
}

type PTYSupervisor struct {
	mu      sync.Mutex
	barrier sync.Mutex

	processes    map[domain.ObjectID]*ptyProcess
	pending      map[domain.ObjectID]*pendingPTY
	replay       *replayStore
	events       *boundedPTYEvents
	resolveShell func() (shellSpec, error)

	launchRequests   chan launchRequest
	launcherStop     chan struct{}
	launcherStopOnce sync.Once
	launcherDone     chan struct{}
	launchCount      int
	launchIdle       chan struct{}

	terminationGrace time.Duration
	readFile         func(*os.File, []byte) (int, error)
	writeFile        func(*os.File, []byte) (int, error)
	waitWritable     func(*os.File, context.Context, <-chan struct{}) error
	resizeFile       func(*os.File, *pty.Winsize) error
	signalGroup      func(int, syscall.Signal) error
	waitCommand      func(*exec.Cmd) error
	beforeStart      func()

	closing       bool
	closeOnce     sync.Once
	closeDone     chan struct{}
	closeErr      error
	shutdownToken chan struct{}
}

func NewPTYSupervisor(options ...PTYSupervisorOption) (*PTYSupervisor, error) {
	config := supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			return resolveShell(user.LookupUid, os.Stat, os.Geteuid(), os.Environ())
		},
		replayLimits: defaultReplayLimits(), eventLimit: maxPTYEvents,
		terminationGrace: ports.TerminationGrace,
	}
	for _, option := range options {
		if option == nil {
			return nil, errors.New("nil PTY supervisor option")
		}
		if err := option(&config); err != nil {
			return nil, err
		}
	}
	return newPTYSupervisor(config), nil
}

func newPTYSupervisor(config supervisorConfig) *PTYSupervisor {
	applyPTYDefaults(&config)
	launchIdle := make(chan struct{})
	close(launchIdle)
	shutdownToken := make(chan struct{}, 1)
	shutdownToken <- struct{}{}
	supervisor := &PTYSupervisor{
		processes: make(map[domain.ObjectID]*ptyProcess), pending: make(map[domain.ObjectID]*pendingPTY),
		replay: newReplayStore(config.replayLimits), events: newBoundedPTYEvents(config.eventLimit),
		resolveShell: config.resolveShell, launchRequests: make(chan launchRequest), launcherStop: make(chan struct{}),
		launcherDone: make(chan struct{}), launchIdle: launchIdle,
		terminationGrace: config.terminationGrace, readFile: config.readFile, writeFile: config.writeFile,
		waitWritable: config.waitWritable, resizeFile: config.resizeFile, signalGroup: config.signalGroup,
		waitCommand: config.waitCommand, beforeStart: config.beforeStart, closeDone: make(chan struct{}),
		shutdownToken: shutdownToken,
	}
	go launchLoop(supervisor.launchRequests, supervisor.launcherStop, supervisor.launcherDone)
	return supervisor
}

func applyPTYDefaults(config *supervisorConfig) {
	if config.eventLimit <= 0 {
		config.eventLimit = maxPTYEvents
	}
	if config.terminationGrace <= 0 {
		config.terminationGrace = ports.TerminationGrace
	}
	if config.writeFile == nil {
		config.writeFile = func(file *os.File, data []byte) (int, error) { return unix.Write(int(file.Fd()), data) }
	}
	if config.readFile == nil {
		config.readFile = func(file *os.File, data []byte) (int, error) { return file.Read(data) }
	}
	if config.waitWritable == nil {
		config.waitWritable = waitPTYWritable
	}
	if config.resizeFile == nil {
		config.resizeFile = pty.Setsize
	}
	if config.signalGroup == nil {
		config.signalGroup = signalProcessGroup
	}
	if config.waitCommand == nil {
		config.waitCommand = func(command *exec.Cmd) error { return command.Wait() }
	}
	if config.resolveShell == nil {
		config.resolveShell = func() (shellSpec, error) {
			return resolveShell(user.LookupUid, os.Stat, os.Geteuid(), os.Environ())
		}
	}
}

func (s *PTYSupervisor) Write(ctx context.Context, ptyID domain.ObjectID, data []byte) error {
	if len(data) > ports.MaxPTYChunkBytes {
		return ports.NewRuntimeError(ports.ProtocolViolation, errPTYInvalidInput)
	}
	s.mu.Lock()
	process := s.processes[ptyID]
	s.mu.Unlock()
	if process == nil {
		return ports.NewRuntimeError(ports.PTYUnavailable, errPTYAbsent)
	}
	request := ptyWriteRequest{ctx: ctx, data: append([]byte(nil), data...), result: make(chan error, 1)}
	select {
	case process.writeRequests <- request:
	case <-ctx.Done():
		return ctx.Err()
	case <-process.done:
		return ports.NewRuntimeError(ports.PTYUnavailable, errPTYAbsent)
	}
	select {
	case err := <-request.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-process.done:
		return ports.NewRuntimeError(ports.PTYUnavailable, errPTYAbsent)
	}
}

func (s *PTYSupervisor) Resize(ctx context.Context, ptyID domain.ObjectID, size ports.PTYSize) error {
	if !size.Valid() {
		return ports.NewRuntimeError(ports.ProtocolViolation, errPTYInvalidSize)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	process, err := s.resizeTarget(ptyID, size)
	if err != nil || process == nil {
		return err
	}
	process.resizeMu.Lock()
	defer process.resizeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	current := s.processes[ptyID] == process
	s.mu.Unlock()
	if !current {
		return ports.NewRuntimeError(ports.PTYNotFound, errPTYAbsent)
	}
	if err := s.resizeFile(process.master, &pty.Winsize{Rows: size.Rows, Cols: size.Cols}); err != nil {
		return ports.NewRuntimeError(ports.PTYUnavailable, err)
	}
	s.mu.Lock()
	if s.processes[ptyID] == process {
		process.size = size
	}
	s.mu.Unlock()
	return nil
}

func (s *PTYSupervisor) resizeTarget(ptyID domain.ObjectID, size ports.PTYSize) (*ptyProcess, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	process := s.processes[ptyID]
	if process != nil {
		return process, nil
	}
	pending := s.pending[ptyID]
	if pending == nil {
		return nil, ports.NewRuntimeError(ports.PTYNotFound, errPTYAbsent)
	}
	pending.size = size
	return nil, nil
}

func (s *PTYSupervisor) Baseline(ctx context.Context) (ports.PTYBaseline, error) {
	s.barrier.Lock()
	defer s.barrier.Unlock()
	baseline, err := s.replay.baseline(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	baseline.statuses = make([]ports.PTYStatus, 0, len(s.processes))
	for _, process := range s.processes {
		baseline.statuses = append(baseline.statuses, process.status())
	}
	s.mu.Unlock()
	sort.Slice(baseline.statuses, func(i, j int) bool { return baseline.statuses[i].PTYID < baseline.statuses[j].PTYID })
	return baseline, nil
}

func (s *PTYSupervisor) NextEvent(ctx context.Context) (ports.PTYEvent, error) {
	return s.events.next(ctx)
}

func (s *PTYSupervisor) Close(ctx context.Context) error {
	s.closeOnce.Do(s.beginShutdown)
	select {
	case <-s.closeDone:
		return s.closeErr
	default:
	}
	select {
	case <-s.closeDone:
		return s.closeErr
	case <-ctx.Done():
		return ptyContextError(ctx.Err())
	case <-s.shutdownToken:
	}
	defer func() { s.shutdownToken <- struct{}{} }()
	select {
	case <-s.closeDone:
		return s.closeErr
	default:
	}
	return s.shutdown(ctx)
}

func (s *PTYSupervisor) beginShutdown() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
}

func (s *PTYSupervisor) shutdown(ctx context.Context) error {
	var cleanupErr error
	if err := s.waitLaunchIdle(ctx); err != nil {
		return ptyContextError(err, cleanupErr)
	}
	processes := s.shutdownProcesses()
	for _, process := range processes {
		if err := s.Terminate(ctx, process.ptyID); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
		if err := waitPTYLifecycle(ctx, process.done); err != nil {
			return ptyContextError(err, cleanupErr)
		}
	}
	s.launcherStopOnce.Do(func() { close(s.launcherStop) })
	if err := waitPTYLifecycle(ctx, s.launcherDone); err != nil {
		return ptyContextError(err, cleanupErr)
	}
	s.events.close()
	s.closeErr = cleanupErr
	close(s.closeDone)
	return s.closeErr
}

func (s *PTYSupervisor) waitLaunchIdle(ctx context.Context) error {
	s.mu.Lock()
	idle := s.launchIdle
	s.mu.Unlock()
	return waitPTYLifecycle(ctx, idle)
}

func (s *PTYSupervisor) shutdownProcesses() []*ptyProcess {
	s.mu.Lock()
	defer s.mu.Unlock()
	processes := make([]*ptyProcess, 0, len(s.processes))
	for _, process := range s.processes {
		processes = append(processes, process)
	}
	for ptyID, pending := range s.pending {
		if pending.done == nil {
			delete(s.pending, ptyID)
		}
	}
	return processes
}

type boundedPTYEvents struct {
	mu     sync.Mutex
	queue  []ports.PTYEvent
	limit  int
	err    error
	closed bool
	wake   chan struct{}
}

func newBoundedPTYEvents(limit int) *boundedPTYEvents {
	return &boundedPTYEvents{limit: limit, wake: make(chan struct{})}
}

// push takes ownership of event, including its already isolated output bytes.
func (events *boundedPTYEvents) push(event ports.PTYEvent) error {
	events.mu.Lock()
	defer events.mu.Unlock()
	if events.err != nil {
		return events.err
	}
	if events.closed {
		return io.ErrClosedPipe
	}
	if len(events.queue) >= events.limit {
		events.err = ports.NewRuntimeError(ports.RuntimeOverflow, errPTYEventOverflow)
		events.queue = nil
		events.notify()
		return events.err
	}
	events.queue = append(events.queue, event)
	events.notify()
	return nil
}

func (events *boundedPTYEvents) fail(err error) {
	events.mu.Lock()
	defer events.mu.Unlock()
	if events.err != nil || events.closed {
		return
	}
	events.err = err
	events.queue = nil
	events.notify()
}

func (events *boundedPTYEvents) close() {
	events.mu.Lock()
	defer events.mu.Unlock()
	if events.closed || events.err != nil {
		return
	}
	events.closed = true
	events.notify()
}

func (events *boundedPTYEvents) notify() {
	close(events.wake)
	events.wake = make(chan struct{})
}

func (events *boundedPTYEvents) next(ctx context.Context) (ports.PTYEvent, error) {
	for {
		events.mu.Lock()
		if events.err != nil {
			err := events.err
			events.mu.Unlock()
			return ports.PTYEvent{}, err
		}
		if len(events.queue) != 0 {
			event := events.queue[0]
			events.queue[0] = ports.PTYEvent{}
			events.queue = events.queue[1:]
			events.mu.Unlock()
			return event, nil
		}
		if events.closed {
			events.mu.Unlock()
			return ports.PTYEvent{}, io.EOF
		}
		wake := events.wake
		events.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return ports.PTYEvent{}, ctx.Err()
		}
	}
}
