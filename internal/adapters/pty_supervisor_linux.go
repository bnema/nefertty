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

	launchRequests chan launchRequest
	launcherDone   chan struct{}
	launchWG       sync.WaitGroup

	terminationGrace time.Duration
	readFile         func(*os.File, []byte) (int, error)
	writeFile        func(*os.File, []byte) (int, error)
	waitWritable     func(*os.File, context.Context, <-chan struct{}) error
	resizeFile       func(*os.File, *pty.Winsize) error
	signalGroup      func(int, syscall.Signal) error
	waitCommand      func(*exec.Cmd) error
	beforeStart      func()

	closing   bool
	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

func NewPTYSupervisor(options ...PTYSupervisorOption) (*PTYSupervisor, error) {
	config := supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			return resolveShell(user.LookupUid, os.Stat, os.Geteuid(), os.Environ())
		},
		replayLimits:     defaultReplayLimits(),
		eventLimit:       maxPTYEvents,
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
	if config.eventLimit <= 0 {
		config.eventLimit = maxPTYEvents
	}
	if config.terminationGrace <= 0 {
		config.terminationGrace = ports.TerminationGrace
	}
	if config.writeFile == nil {
		config.writeFile = func(file *os.File, data []byte) (int, error) {
			return unix.Write(int(file.Fd()), data)
		}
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
	supervisor := &PTYSupervisor{
		processes:        make(map[domain.ObjectID]*ptyProcess),
		pending:          make(map[domain.ObjectID]*pendingPTY),
		replay:           newReplayStore(config.replayLimits),
		events:           newBoundedPTYEvents(config.eventLimit),
		resolveShell:     config.resolveShell,
		launchRequests:   make(chan launchRequest),
		launcherDone:     make(chan struct{}),
		terminationGrace: config.terminationGrace,
		readFile:         config.readFile,
		writeFile:        config.writeFile,
		waitWritable:     config.waitWritable,
		resizeFile:       config.resizeFile,
		signalGroup:      config.signalGroup,
		waitCommand:      config.waitCommand,
		beforeStart:      config.beforeStart,
		closeDone:        make(chan struct{}),
	}
	go launchLoop(supervisor.launchRequests, supervisor.launcherDone)
	return supervisor
}

func (s *PTYSupervisor) Ensure(
	ctx context.Context,
	leafID domain.ObjectID,
	ptyID domain.ObjectID,
	size ports.PTYSize,
) (ports.PTYStatus, error) {
	if !leafID.Valid() || !ptyID.Valid() {
		return ports.PTYStatus{}, ports.NewRuntimeError(ports.ProtocolViolation, errPTYInvalidIdentity)
	}
	if !size.Valid() {
		return ports.PTYStatus{}, ports.NewRuntimeError(ports.ProtocolViolation, errPTYInvalidSize)
	}

	for {
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			return ports.PTYStatus{}, io.ErrClosedPipe
		}
		if process := s.processes[ptyID]; process != nil {
			if process.leafID != leafID {
				s.mu.Unlock()
				return ports.PTYStatus{}, ports.NewRuntimeError(ports.RuntimeInvariant, errPTYIdentityConflict)
			}
			status := process.status()
			s.mu.Unlock()
			return status, nil
		}
		pending := s.pending[ptyID]
		if pending != nil && pending.leafID != leafID {
			s.mu.Unlock()
			return ports.PTYStatus{}, ports.NewRuntimeError(ports.RuntimeInvariant, errPTYIdentityConflict)
		}
		if pending != nil && pending.done != nil {
			done := pending.done
			s.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return ports.PTYStatus{}, ctx.Err()
			}
		}
		if pending == nil {
			pending = &pendingPTY{leafID: leafID, size: size}
			s.pending[ptyID] = pending
		}
		pending.done = make(chan struct{})
		done := pending.done
		s.launchWG.Add(1)
		s.mu.Unlock()
		launchOwnershipTransferred := false
		defer func() {
			if !launchOwnershipTransferred {
				s.launchWG.Done()
			}
		}()

		shell, err := s.resolveShell()
		if err != nil {
			s.finishPendingLaunch(ptyID, pending, done, false)
			return ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, err)
		}

		result := make(chan launchResult, 1)
		request := launchRequest{
			cmd:         newPTYCommand(shell),
			waitCommand: s.waitCommand,
			size: func() ports.PTYSize {
				s.mu.Lock()
				defer s.mu.Unlock()
				if current := s.pending[ptyID]; current != nil {
					return current.size
				}
				return size
			},
			beforeStart: s.beforeStart,
			result:      result,
		}
		select {
		case s.launchRequests <- request:
		case <-ctx.Done():
			s.finishPendingLaunch(ptyID, pending, done, false)
			return ports.PTYStatus{}, ctx.Err()
		}
		var launched launchResult
		select {
		case launched = <-result:
		case <-ctx.Done():
			launchOwnershipTransferred = true
			go s.cleanupCanceledLaunch(ptyID, pending, done, result)
			return ports.PTYStatus{}, ctx.Err()
		}
		if launched.err != nil {
			s.finishPendingLaunch(ptyID, pending, done, false)
			return ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, launched.err)
		}

		status, err := s.registerLaunched(ptyID, pending, done, launched)
		if err != nil {
			return ports.PTYStatus{}, err
		}
		return status, nil
	}
}

func (s *PTYSupervisor) cleanupCanceledLaunch(
	ptyID domain.ObjectID,
	pending *pendingPTY,
	done chan struct{},
	result <-chan launchResult,
) {
	defer s.launchWG.Done()
	launched := <-result
	if launched.err == nil {
		s.cleanupLaunched(launched)
	}
	// Keep the reservation until cleanup completes so no replacement launch can
	// overlap the child whose result was handed off by the canceled caller.
	s.finishPendingLaunch(ptyID, pending, done, true)
}

func (s *PTYSupervisor) registerLaunched(
	ptyID domain.ObjectID,
	pending *pendingPTY,
	done chan struct{},
	launched launchResult,
) (ports.PTYStatus, error) {
	for {
		s.mu.Lock()
		current := s.pending[ptyID]
		closing := s.closing
		if current != pending {
			s.mu.Unlock()
			s.cleanupLaunched(launched)
			return ports.PTYStatus{}, ports.NewRuntimeError(ports.RuntimeInvariant, errPTYIdentityConflict)
		}
		size := pending.size
		s.mu.Unlock()

		if closing {
			s.cleanupLaunched(launched)
			s.finishPendingLaunch(ptyID, pending, done, true)
			return ports.PTYStatus{}, io.ErrClosedPipe
		}
		if err := s.resizeFile(launched.master, &pty.Winsize{Rows: size.Rows, Cols: size.Cols}); err != nil {
			s.cleanupLaunched(launched)
			s.finishPendingLaunch(ptyID, pending, done, false)
			return ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, err)
		}
		if err := unix.SetNonblock(int(launched.master.Fd()), true); err != nil {
			s.cleanupLaunched(launched)
			s.finishPendingLaunch(ptyID, pending, done, false)
			return ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, err)
		}

		s.barrier.Lock()
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			s.barrier.Unlock()
			s.cleanupLaunched(launched)
			s.finishPendingLaunch(ptyID, pending, done, true)
			return ports.PTYStatus{}, io.ErrClosedPipe
		}
		if pending.size != size {
			s.mu.Unlock()
			s.barrier.Unlock()
			continue
		}
		process := &ptyProcess{
			leafID:        pending.leafID,
			ptyID:         ptyID,
			cmd:           launched.cmd,
			master:        launched.master,
			pid:           launched.pid,
			pgid:          launched.pgid,
			size:          size,
			writeRequests: make(chan ptyWriteRequest),
			writerStop:    make(chan struct{}),
			writerDone:    make(chan struct{}),
			done:          make(chan struct{}),
			readerDone:    make(chan struct{}),
			waitCommand:   s.waitCommand,
		}
		s.processes[ptyID] = process
		delete(s.pending, ptyID)
		pending.done = nil
		close(done)
		status := process.status()
		s.startProcess(process)
		s.mu.Unlock()
		s.barrier.Unlock()
		return status, nil
	}
}

func (s *PTYSupervisor) finishPendingLaunch(
	ptyID domain.ObjectID,
	pending *pendingPTY,
	done chan struct{},
	remove bool,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending[ptyID] != pending || pending.done != done {
		return
	}
	pending.done = nil
	close(done)
	if remove {
		delete(s.pending, ptyID)
	}
}

func (s *PTYSupervisor) cleanupLaunched(launched launchResult) {
	_ = launched.master.Close()
	_ = s.signalGroup(launched.pgid, syscall.SIGKILL)
	_ = launched.cmd.Process.Kill()
	_ = s.waitCommand(launched.cmd)
}

func (s *PTYSupervisor) startProcess(process *ptyProcess) {
	go s.readProcess(process)
	go s.writeProcess(process)
	go s.waitProcess(process)
}

func (s *PTYSupervisor) writeProcess(process *ptyProcess) {
	defer close(process.writerDone)
	for {
		select {
		case <-process.writerStop:
			return
		default:
		}
		select {
		case request := <-process.writeRequests:
			request.result <- s.writeFull(request.ctx, process, request.data)
		case <-process.writerStop:
			return
		}
	}
}

func (s *PTYSupervisor) writeFull(ctx context.Context, process *ptyProcess, data []byte) error {
	for written := 0; written < len(data); {
		if err := ptyWriteInterrupted(ctx, process.writerStop); err != nil {
			return writeRuntimeError(err)
		}
		n, err := s.writeFile(process.master, data[written:])
		if n < 0 || n > len(data)-written {
			return ports.NewRuntimeError(ports.PTYUnavailable, io.ErrShortWrite)
		}
		written += n
		if err == nil {
			if n == 0 {
				return ports.NewRuntimeError(ports.PTYUnavailable, io.ErrShortWrite)
			}
			continue
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EWOULDBLOCK) {
			return ports.NewRuntimeError(ports.PTYUnavailable, err)
		}
		if written == len(data) {
			return nil
		}
		if err := s.waitWritable(process.master, ctx, process.writerStop); err != nil {
			return writeRuntimeError(err)
		}
	}
	return nil
}

func writeRuntimeError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ports.NewRuntimeError(ports.PTYUnavailable, err)
}

func ptyWriteInterrupted(ctx context.Context, stop <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return os.ErrClosed
	default:
		return nil
	}
}

func waitPTYWritable(master *os.File, ctx context.Context, stop <-chan struct{}) error {
	pollFDs := []unix.PollFd{{Fd: int32(master.Fd()), Events: unix.POLLOUT}}
	for {
		if err := ptyWriteInterrupted(ctx, stop); err != nil {
			return err
		}
		pollFDs[0].Revents = 0
		ready, err := unix.Poll(pollFDs, ptyWritePollMillis)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if ready == 0 {
			continue
		}
		events := pollFDs[0].Revents
		if events&unix.POLLOUT != 0 {
			return nil
		}
		if events&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return os.ErrClosed
		}
	}
}

func (s *PTYSupervisor) readProcess(process *ptyProcess) {
	defer close(process.readerDone)
	buffer := make([]byte, ports.MaxPTYChunkBytes)
	for {
		n, err := s.readFile(process.master, buffer)
		if n > 0 {
			s.barrier.Lock()
			output, appendErr := s.replay.append(process.ptyID, buffer[:n])
			publishErr := appendErr
			if appendErr != nil {
				s.events.fail(appendErr)
			} else {
				publishErr = s.events.push(ports.PTYEvent{Kind: ports.PTYEventOutput, Output: output})
			}
			s.barrier.Unlock()
			if publishErr != nil {
				s.stopTerminalProducer(process)
				return
			}
		}
		if err == nil {
			continue
		}
		if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.EIO) && !errors.Is(err, os.ErrClosed) {
			s.events.fail(ports.NewRuntimeError(ports.PTYUnavailable, err))
			s.stopTerminalProducer(process)
		}
		return
	}
}

func (s *PTYSupervisor) stopTerminalProducer(process *ptyProcess) {
	if err := s.signalGroup(process.pgid, syscall.SIGKILL); err == nil || errors.Is(err, os.ErrProcessDone) {
		return
	}
	process.stopWriter()
	<-process.writerDone
	_ = process.master.Close()
	_ = process.cmd.Process.Kill()
}

func (s *PTYSupervisor) waitProcess(process *ptyProcess) {
	_ = process.waitCommand(process.cmd)
	process.stopWriter()
	<-process.writerDone
	_ = process.master.Close()
	<-process.readerDone

	s.barrier.Lock()
	s.replay.retire(process.ptyID)
	_ = s.events.push(ports.PTYEvent{Kind: ports.PTYEventExit, Exit: process.exit()})
	s.mu.Lock()
	if s.processes[process.ptyID] == process {
		delete(s.processes, process.ptyID)
	}
	s.mu.Unlock()
	close(process.done)
	s.barrier.Unlock()
}

func (process *ptyProcess) status() ports.PTYStatus {
	return ports.PTYStatus{
		LeafID: process.leafID,
		PTYID:  process.ptyID,
		PID:    process.pid,
		PGID:   process.pgid,
		Size:   process.size,
	}
}

func (process *ptyProcess) exit() ports.PTYExit {
	exit := ports.PTYExit{LeafID: process.leafID, PTYID: process.ptyID, ExitCode: -1}
	if process.cmd.ProcessState == nil {
		return exit
	}
	exit.ExitCode = process.cmd.ProcessState.ExitCode()
	if status, ok := process.cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
		exit.Signaled = status.Signaled()
	}
	return exit
}

func (s *PTYSupervisor) Terminate(ctx context.Context, ptyID domain.ObjectID) error {
	for {
		s.mu.Lock()
		process := s.processes[ptyID]
		pending := s.pending[ptyID]
		if process == nil && pending == nil {
			s.mu.Unlock()
			return nil
		}
		if process == nil && pending.done == nil {
			delete(s.pending, ptyID)
			s.mu.Unlock()
			return nil
		}
		if process == nil {
			done := pending.done
			s.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		done := process.done
		pgid := process.pgid
		s.mu.Unlock()

		if err := s.signalGroup(pgid, syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return s.fallbackSignalFailure(process, err)
		}
		timer := time.NewTimer(s.terminationGrace)
		select {
		case <-done:
			stopTimer(timer)
			return nil
		case <-timer.C:
			if err := s.signalGroup(pgid, syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
				return s.fallbackSignalFailure(process, err)
			}
		case <-ctx.Done():
			stopTimer(timer)
			return ctx.Err()
		}
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *PTYSupervisor) fallbackSignalFailure(process *ptyProcess, signalErr error) error {
	process.stopWriter()
	<-process.writerDone
	var cleanupErr error
	if err := process.master.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	if err := process.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	<-process.done
	return ports.NewRuntimeError(ports.PTYUnavailable, errors.Join(signalErr, cleanupErr))
}

func stopTimer(timer *time.Timer) {
	if timer.Stop() {
		return
	}
	select {
	case <-timer.C:
	default:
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

	request := ptyWriteRequest{
		ctx:    ctx,
		data:   append([]byte(nil), data...),
		result: make(chan error, 1),
	}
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
	s.mu.Lock()
	process := s.processes[ptyID]
	if process == nil {
		pending := s.pending[ptyID]
		if pending == nil {
			s.mu.Unlock()
			return ports.NewRuntimeError(ports.PTYNotFound, errPTYAbsent)
		}
		pending.size = size
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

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
	sort.Slice(baseline.statuses, func(i, j int) bool {
		return baseline.statuses[i].PTYID < baseline.statuses[j].PTYID
	})
	return baseline, nil
}

func (s *PTYSupervisor) NextEvent(ctx context.Context) (ports.PTYEvent, error) {
	return s.events.next(ctx)
}

func (s *PTYSupervisor) Close(ctx context.Context) error {
	s.closeOnce.Do(func() { go s.shutdown() })
	select {
	case <-s.closeDone:
		return s.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *PTYSupervisor) shutdown() {
	defer close(s.closeDone)
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()

	s.launchWG.Wait()
	s.mu.Lock()
	ptyIDs := make([]domain.ObjectID, 0, len(s.processes))
	for ptyID := range s.processes {
		ptyIDs = append(ptyIDs, ptyID)
	}
	for ptyID, pending := range s.pending {
		if pending.done == nil {
			delete(s.pending, ptyID)
		}
	}
	s.mu.Unlock()

	var wait sync.WaitGroup
	errorsByProcess := make(chan error, len(ptyIDs))
	for _, ptyID := range ptyIDs {
		wait.Add(1)
		go func() {
			defer wait.Done()
			errorsByProcess <- s.Terminate(context.Background(), ptyID)
		}()
	}
	wait.Wait()
	close(errorsByProcess)
	for err := range errorsByProcess {
		if err == nil {
			continue
		}
		if s.closeErr == nil {
			s.closeErr = err
		} else {
			s.closeErr = errors.Join(s.closeErr, err)
		}
	}
	close(s.launchRequests)
	<-s.launcherDone
	s.events.close()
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
