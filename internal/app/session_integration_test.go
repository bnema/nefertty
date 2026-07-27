//go:build linux

package app

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/adapters"
	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"github.com/bnema/nefertty/internal/usecase"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

const (
	sessionProcessHelperEnv    = "NEFERTTY_SESSION_PROCESS_HELPER"
	sessionProcessShellEnv     = "NEFERTTY_SESSION_PROCESS_SHELL"
	compositorProcessHelperEnv = "NEFERTTY_COMPOSITOR_PROCESS_HELPER"
)

func TestCompositorRestartPreservesPTY(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "signal restart preserves leaf pty process and synchronized replay", run: testCompositorRestartPreservesPTY},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

func testCompositorRestartPreservesPTY(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtimeDir := newIntegrationRuntimeDir(t)
	leafID, ptyID := seedShellSession(t)
	helper := writeIntegrationShell(t, runtimeDir)
	session := startInProcessSession(t, ctx, helper, runtimeDir)

	seed := dialIntegrationClient(t, ctx, runtimeDir)
	seedBaseline := seed.readBaseline(t)
	seedStatus := requireSinglePTY(t, seedBaseline, leafID, ptyID)
	token := "compositor-restart-replay-token"
	seed.writePTYAndAwaitOutput(t, ptyID, "hold "+token+"\n", "HELPER:"+token)
	seed.disconnect(t)

	first := startCompositorProcess(t, ctx, runtimeDir)
	first.signalAndWait(t, syscall.SIGTERM)
	intermediate := dialIntegrationClient(t, ctx, runtimeDir)
	intermediateBaseline := intermediate.readBaseline(t)
	intermediateStatus := requireSinglePTY(t, intermediateBaseline, leafID, ptyID)
	requirePreservedCompositorPTY(t, intermediateBaseline, intermediateStatus, seedStatus, token)
	intermediate.disconnect(t)

	replacement := startCompositorProcess(t, ctx, runtimeDir)
	replacement.signalAndWait(t, syscall.SIGTERM)
	audit := dialIntegrationClient(t, ctx, runtimeDir)
	auditBaseline := audit.readBaseline(t)
	auditStatus := requireSinglePTY(t, auditBaseline, leafID, ptyID)
	requirePreservedCompositorPTY(t, auditBaseline, auditStatus, seedStatus, token)
	audit.disconnect(t)
	session.stop(t)
}

func TestSessionGracefulRestartRespawnsPTY(t *testing.T) {
	tests := []struct {
		name   string
		signal os.Signal
		killed bool
	}{
		{name: "graceful restart", signal: syscall.SIGTERM},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testSessionRestartRespawnsPTY(t, tt.signal, tt.killed)
		})
	}
}

func TestSessionKilledRestartRespawnsPTY(t *testing.T) {
	tests := []struct {
		name   string
		signal os.Signal
		killed bool
	}{
		{name: "SIGKILL restart and parent death", signal: syscall.SIGKILL, killed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testSessionRestartRespawnsPTY(t, tt.signal, tt.killed)
		})
	}
}

func testSessionRestartRespawnsPTY(t *testing.T, restartSignal os.Signal, killed bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtimeDir := newIntegrationRuntimeDir(t)
	leafID, ptyID := seedShellSession(t)
	helper := writeIntegrationShell(t, runtimeDir)

	firstSession := startSessionProcess(t, ctx, runtimeDir, helper)
	firstClient := dialIntegrationClient(t, ctx, runtimeDir)
	firstBaseline := firstClient.readBaseline(t)
	firstStatus := requireSinglePTY(t, firstBaseline, leafID, ptyID)
	firstClient.writePTYAndAwaitOutput(t, ptyID, "hold first-owner-ready\n", "HELPER:first-owner-ready")
	firstClient.disconnect(t)

	pidfd, err := unix.PidfdOpen(firstStatus.pid, 0)
	if err != nil {
		t.Fatalf("pidfd_open shell leader %d: %v", firstStatus.pid, err)
	}
	defer func() {
		if err := unix.Close(pidfd); err != nil {
			t.Errorf("close pidfd: %v", err)
		}
	}()
	firstSession.signalAndWait(t, restartSignal, killed)
	awaitPIDFDExit(t, ctx, pidfd, firstStatus.pid)

	secondSession := startSessionProcess(t, ctx, runtimeDir, helper)
	secondClient := dialIntegrationClient(t, ctx, runtimeDir)
	secondBaseline := secondClient.readBaseline(t)
	secondStatus := requireSinglePTY(t, secondBaseline, leafID, ptyID)
	if secondStatus.pid == firstStatus.pid {
		t.Fatalf("replacement PID = old PID %d", firstStatus.pid)
	}
	secondClient.writePTYAndAwaitOutput(t, ptyID, "hold replacement-ready\n", "HELPER:replacement-ready")
	secondClient.disconnect(t)

	auditClient := dialIntegrationClient(t, ctx, runtimeDir)
	auditBaseline := auditClient.readBaseline(t)
	auditStatus := requireSinglePTY(t, auditBaseline, leafID, ptyID)
	if auditStatus.pid != secondStatus.pid {
		t.Fatalf("replacement changed during reconnect: first replacement PID %d, audit PID %d", secondStatus.pid, auditStatus.pid)
	}
	auditClient.disconnect(t)
	secondSession.signalAndWait(t, syscall.SIGTERM, false)
}

func TestShellExitClosesLeaf(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "spontaneous leader exit persists close and acknowledges stale terminate", run: testShellExitClosesLeaf},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

func testShellExitClosesLeaf(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtimeDir := newIntegrationRuntimeDir(t)
	leafID, ptyID := seedShellSession(t)
	helper := writeIntegrationShell(t, runtimeDir)
	session := startInProcessSession(t, ctx, helper, runtimeDir)

	client := dialIntegrationClient(t, ctx, runtimeDir)
	baseline := client.readBaseline(t)
	requireSinglePTY(t, baseline, leafID, ptyID)
	exit, snapshot := client.exitPTYAndAwaitSnapshot(t, ptyID, "exit exit-ready\n")
	if exit.leafID != leafID || exit.ptyID != ptyID || exit.exitCode != 23 || exit.signaled {
		t.Fatalf("PTY exit = %#v, want leaf=%d pty=%d code=23 unsignaled", exit, leafID, ptyID)
	}
	if snapshot.Revision != 3 || len(snapshot.Monitors) != 1 || len(snapshot.Monitors[0].Screens) != 1 || snapshot.Monitors[0].Screens[0].Root != nil {
		t.Fatalf("snapshot after shell exit = %#v, want revision 3 empty screen", snapshot)
	}
	client.disconnect(t)
	session.stop(t)

	store, err := adapters.OpenSessionStore()
	if err != nil {
		t.Fatalf("reopen session store: %v", err)
	}
	state, loadErr := store.Load()
	_, present, headErr := store.Head()
	closeErr := store.Close()
	if err := errors.Join(loadErr, headErr, closeErr); err != nil {
		t.Fatalf("inspect persisted exit: %v", err)
	}
	if _, exists := state.Snapshot.FindNode(leafID); exists {
		t.Fatalf("exited leaf %d remains in persisted snapshot", leafID)
	}
	if present {
		t.Fatal("stale terminate intent remains pending after shell exit")
	}
}

func TestSessionProcessHelper(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "serve production session", run: testSessionProcessHelper},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

func testSessionProcessHelper(t *testing.T) {
	if os.Getenv(sessionProcessHelperEnv) != "1" {
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	deps := productionSessionDependencies()
	shell := os.Getenv(sessionProcessShellEnv)
	if shell == "" {
		t.Fatal("missing deterministic PTY shell")
	}
	deps.newPTYRuntime = func() (ports.PTYRuntime, error) {
		return adapters.NewPTYSupervisor(
			adapters.WithPTYShell(shell, os.Getenv("XDG_RUNTIME_DIR"), os.Environ()),
			adapters.WithPTYTerminationGrace(50*time.Millisecond),
		)
	}
	newServer := deps.newServer
	deps.newServer = func(service ports.SessionService, clock ports.Clock) (sessionServer, error) {
		server, err := newServer(service, clock)
		if err == nil {
			_, err = fmt.Fprintln(os.Stdout, "READY")
		}
		return server, err
	}
	if err := runSession(ctx, nil, deps); err != nil {
		t.Fatal(err)
	}
}

func TestCompositorProcessHelper(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "run synchronized production compositor", run: testCompositorProcessHelper},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

func testCompositorProcessHelper(t *testing.T) {
	if os.Getenv(compositorProcessHelperEnv) != "1" {
		return
	}
	if err := RunCompositor(nil, WithCompositorReady(func() {
		_, _ = fmt.Fprintln(os.Stdout, "READY")
	})); err != nil {
		t.Fatal(err)
	}
}

type integrationSession struct {
	cancel  context.CancelFunc
	done    <-chan error
	stopped bool
}

func startInProcessSession(t *testing.T, ctx context.Context, shell, home string) *integrationSession {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	ready := make(chan struct{})
	deps := productionSessionDependencies()
	deps.newPTYRuntime = func() (ports.PTYRuntime, error) {
		return adapters.NewPTYSupervisor(
			adapters.WithPTYShell(shell, home, os.Environ()),
			adapters.WithPTYTerminationGrace(50*time.Millisecond),
		)
	}
	newServer := deps.newServer
	deps.newServer = func(service ports.SessionService, clock ports.Clock) (sessionServer, error) {
		server, err := newServer(service, clock)
		if err == nil {
			close(ready)
		}
		return server, err
	}
	done := make(chan error, 1)
	go func() { done <- runSession(runCtx, nil, deps) }()
	session := &integrationSession{cancel: cancel, done: done}
	t.Cleanup(func() {
		if !session.stopped {
			session.stop(t)
		}
	})
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("session stopped before readiness: %v", err)
	case <-ctx.Done():
		t.Fatalf("session readiness: %v", ctx.Err())
	}
	return session
}

func (s *integrationSession) stop(t *testing.T) {
	t.Helper()
	if s.stopped {
		return
	}
	s.stopped = true
	s.cancel()
	select {
	case err := <-s.done:
		if err != nil {
			t.Fatalf("stop session: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop session timed out")
	}
}

type compositorProcess struct {
	command *exec.Cmd
	wait    <-chan error
	stderr  *lockedBuffer
	waited  bool
}

func startCompositorProcess(t *testing.T, ctx context.Context, runtimeDir string) *compositorProcess {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestCompositorProcessHelper$", "-test.v=false")
	command.Env = append(os.Environ(), compositorProcessHelperEnv+"=1", "XDG_RUNTIME_DIR="+runtimeDir)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &lockedBuffer{limit: 32 << 10}
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { wait <- command.Wait() }()
	process := &compositorProcess{command: command, wait: wait, stderr: stderr}
	t.Cleanup(func() {
		if process.waited {
			return
		}
		_ = process.command.Process.Kill()
		select {
		case <-process.wait:
			process.waited = true
		case <-time.After(5 * time.Second):
			t.Errorf("reap compositor helper timed out; stderr=%q", stderr.String())
		}
	})
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- strings.TrimSpace(line)
	}()
	select {
	case got := <-ready:
		if got != "READY" {
			t.Fatalf("compositor helper readiness = %q; stderr=%q", got, stderr.String())
		}
	case err := <-wait:
		process.waited = true
		t.Fatalf("compositor helper exited before synchronization: %v; stderr=%q", err, stderr.String())
	case <-ctx.Done():
		t.Fatalf("compositor helper synchronization: %v; stderr=%q", ctx.Err(), stderr.String())
	}
	return process
}

func (p *compositorProcess) signalAndWait(t *testing.T, signal os.Signal) {
	t.Helper()
	if p.waited {
		t.Fatal("compositor helper already waited")
	}
	if err := p.command.Process.Signal(signal); err != nil {
		t.Fatalf("signal compositor helper: %v", err)
	}
	select {
	case err := <-p.wait:
		p.waited = true
		if err != nil {
			t.Fatalf("compositor helper exit: %v; stderr=%q", err, p.stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("compositor helper wait timed out; stderr=%q", p.stderr.String())
	}
}

type sessionProcess struct {
	command *exec.Cmd
	wait    <-chan error
	stderr  *lockedBuffer
	waited  bool
}

func startSessionProcess(t *testing.T, ctx context.Context, runtimeDir, shell string) *sessionProcess {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestSessionProcessHelper$", "-test.v=false")
	command.Env = append(os.Environ(), sessionProcessHelperEnv+"=1", sessionProcessShellEnv+"="+shell, "XDG_RUNTIME_DIR="+runtimeDir)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &lockedBuffer{limit: 32 << 10}
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { wait <- command.Wait() }()
	process := &sessionProcess{command: command, wait: wait, stderr: stderr}
	t.Cleanup(func() {
		if process.waited {
			return
		}
		_ = process.command.Process.Kill()
		select {
		case <-process.wait:
			process.waited = true
		case <-time.After(5 * time.Second):
			t.Errorf("reap session helper timed out; stderr=%q", stderr.String())
		}
	})
	// READY is written before the helper blocks in runSession; read one line
	// without waiting for the process-owned stdout descriptor to close.
	line := make(chan string, 1)
	go func() {
		buffer := make([]byte, 1)
		var value strings.Builder
		for {
			n, readErr := stdout.Read(buffer)
			if n > 0 {
				if buffer[0] == '\n' {
					line <- value.String()
					return
				}
				value.WriteByte(buffer[0])
			}
			if readErr != nil {
				line <- value.String()
				return
			}
		}
	}()
	select {
	case got := <-line:
		if got != "READY" {
			t.Fatalf("session helper readiness = %q; stderr=%q", got, stderr.String())
		}
	case err := <-wait:
		process.waited = true
		t.Fatalf("session helper exited before readiness: %v; stderr=%q", err, stderr.String())
	case <-ctx.Done():
		t.Fatalf("session helper readiness: %v; stderr=%q", ctx.Err(), stderr.String())
	}
	return process
}

func (p *sessionProcess) signalAndWait(t *testing.T, signal os.Signal, wantKilled bool) {
	t.Helper()
	if p.waited {
		t.Fatal("session helper already waited")
	}
	if err := p.command.Process.Signal(signal); err != nil {
		t.Fatalf("signal session helper: %v", err)
	}
	select {
	case err := <-p.wait:
		p.waited = true
		if wantKilled && err == nil {
			t.Fatal("SIGKILL session helper exited successfully")
		}
		if !wantKilled && err != nil {
			t.Fatalf("graceful session helper exit: %v; stderr=%q", err, p.stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("session helper wait timed out; stderr=%q", p.stderr.String())
	}
}

func awaitPIDFDExit(t *testing.T, ctx context.Context, pidfd, pid int) {
	t.Helper()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("PID wait requires a deadline")
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		t.Fatalf("await shell leader %d: %v", pid, ctx.Err())
	}
	poll := []unix.PollFd{{Fd: int32(pidfd), Events: unix.POLLIN}}
	for {
		remaining = time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("attached shell leader %d did not exit after owner death", pid)
		}
		timeout := int(remaining.Milliseconds())
		if timeout <= 0 {
			timeout = 1
		}
		poll[0].Revents = 0
		ready, err := unix.Poll(poll, timeout)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			t.Fatalf("poll shell leader %d: %v", pid, err)
		}
		if ready == 1 && poll[0].Revents&unix.POLLIN != 0 {
			return
		}
		t.Fatalf("attached shell leader %d did not exit after owner death; poll=%#v", pid, poll[0])
	}
}

func newIntegrationRuntimeDir(t *testing.T) string {
	t.Helper()
	base := os.Getenv("XDG_RUNTIME_DIR")
	if base == "" {
		t.Skip("XDG_RUNTIME_DIR is unavailable")
	}
	runtimeDir, err := os.MkdirTemp(base, "nefertty-app-integration-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(runtimeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(runtimeDir) })
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	return runtimeDir
}

func seedShellSession(t *testing.T) (domain.ObjectID, domain.ObjectID) {
	t.Helper()
	store, err := adapters.OpenSessionStore()
	if err != nil {
		t.Fatalf("open seed store: %v", err)
	}
	authority, err := usecase.NewSessionAuthority(store)
	if err != nil {
		t.Fatalf("create seed authority: %v", err)
	}
	defer func() {
		if err := authority.Close(); err != nil {
			t.Fatalf("close seed authority: %v", err)
		}
	}()
	state, err := authority.Apply(domain.VersionedCommand{ExpectedRevision: 0, Command: domain.NewCreateMonitor()})
	if err != nil {
		t.Fatal(err)
	}
	screenID := state.Snapshot.Monitors()[0].Screens()[0].ID()
	createLeaf, err := domain.NewCreateLeaf(screenID)
	if err != nil {
		t.Fatal(err)
	}
	state, err = authority.Apply(domain.VersionedCommand{ExpectedRevision: 1, Command: createLeaf})
	if err != nil {
		t.Fatal(err)
	}
	leaf := state.Snapshot.LeavesDepthFirst()[0]
	return leaf.ID(), leaf.PTY()
}

func writeIntegrationShell(t *testing.T, runtimeDir string) string {
	t.Helper()
	path := filepath.Join(runtimeDir, "pty-helper.sh")
	contents := "#!/bin/sh\n" +
		"trap 'exit 0' HUP TERM\n" +
		"printf 'HELPER:READY\\n'\n" +
		"while IFS= read -r line; do\n" +
		"  case \"$line\" in\n" +
		"    'hold '*) printf 'HELPER:%s\\n' \"${line#hold }\" ;;\n" +
		"    'exit '*) printf 'HELPER:%s\\n' \"${line#exit }\"; exit 23 ;;\n" +
		"    *) exit 64 ;;\n" +
		"  esac\n" +
		"done\n"
	if err := os.WriteFile(path, []byte(contents), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

type lockedBuffer struct {
	mu    sync.Mutex
	data  []byte
	limit int
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	written := len(data)
	if remaining := b.limit - len(b.data); remaining > 0 {
		if len(data) > remaining {
			data = data[:remaining]
		}
		b.data = append(b.data, data...)
	}
	return written, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.data)
}

type integrationPTYStatus struct {
	leafID domain.ObjectID
	ptyID  domain.ObjectID
	pid    int
}

type integrationExit struct {
	leafID   domain.ObjectID
	ptyID    domain.ObjectID
	exitCode int
	signaled bool
}

type integrationBaseline struct {
	snapshot *sessionproto.Snapshot
	statuses []integrationPTYStatus
	replays  map[domain.ObjectID][]byte
}

type rawIntegrationClient struct {
	conn      *net.UnixConn
	reader    *sessionproto.Reader
	requestID uint64
}

func dialIntegrationClient(t *testing.T, ctx context.Context, runtimeDir string) *rawIntegrationClient {
	t.Helper()
	connection, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(runtimeDir, "nefertty", "session.sock"))
	if err != nil {
		t.Fatalf("dial session protocol: %v", err)
	}
	conn, ok := connection.(*net.UnixConn)
	if !ok {
		_ = connection.Close()
		t.Fatal("session protocol did not return a Unix connection")
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	client := &rawIntegrationClient{conn: conn, reader: sessionproto.NewReader(conn), requestID: 1}
	err = sessionproto.Write(conn, &sessionproto.ClientEnvelope{RequestId: 1, Body: &sessionproto.ClientEnvelope_Hello{Hello: &sessionproto.Hello{
		ProtocolMajor: 1,
		ProtocolMinor: 0,
		ClientNonce:   []byte("app-integration"),
		Capabilities: []sessionproto.Capability{
			sessionproto.Capability_SESSION_COMMANDS,
			sessionproto.Capability_PTY_IO,
			sessionproto.Capability_RAW_REPLAY,
			sessionproto.Capability_RUNTIME_ERRORS,
		},
	}}})
	if err != nil {
		t.Fatalf("write protocol hello: %v", err)
	}
	welcome := client.read(t)
	if welcome.ResponseTo != 1 || welcome.GetWelcome() == nil || welcome.GetWelcome().ProtocolMajor != 1 {
		t.Fatalf("protocol welcome = %#v", welcome)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return client
}

func (c *rawIntegrationClient) read(t *testing.T) *sessionproto.ServerEnvelope {
	t.Helper()
	envelope := &sessionproto.ServerEnvelope{}
	if err := c.reader.Read(envelope); err != nil {
		t.Fatalf("read session protocol: %v", err)
	}
	return envelope
}

func (c *rawIntegrationClient) readBaseline(t *testing.T) integrationBaseline {
	t.Helper()
	baseline := integrationBaseline{replays: make(map[domain.ObjectID][]byte)}
	var snapshotBytes []byte
	var replayPTY domain.ObjectID
	for {
		envelope := c.read(t)
		switch body := envelope.Body.(type) {
		case *sessionproto.ServerEnvelope_SnapshotBegin:
			snapshotBytes = make([]byte, 0, body.SnapshotBegin.TotalBytes)
		case *sessionproto.ServerEnvelope_SnapshotChunk:
			if body.SnapshotChunk.Offset != uint64(len(snapshotBytes)) {
				t.Fatalf("snapshot chunk offset = %d, want %d", body.SnapshotChunk.Offset, len(snapshotBytes))
			}
			snapshotBytes = append(snapshotBytes, body.SnapshotChunk.Data...)
		case *sessionproto.ServerEnvelope_SnapshotEnd:
			baseline.snapshot = unmarshalIntegrationSnapshot(t, snapshotBytes)
		case *sessionproto.ServerEnvelope_PtyStatus:
			baseline.statuses = append(baseline.statuses, integrationPTYStatus{
				leafID: domain.ObjectID(body.PtyStatus.LeafId),
				ptyID:  domain.ObjectID(body.PtyStatus.PtyId),
				pid:    int(body.PtyStatus.Pid),
			})
		case *sessionproto.ServerEnvelope_ReplayBegin:
			replayPTY = domain.ObjectID(body.ReplayBegin.PtyId)
		case *sessionproto.ServerEnvelope_PtyOutput:
			baseline.replays[domain.ObjectID(body.PtyOutput.PtyId)] = append(baseline.replays[domain.ObjectID(body.PtyOutput.PtyId)], body.PtyOutput.Data...)
		case *sessionproto.ServerEnvelope_ReplayEnd:
			if domain.ObjectID(body.ReplayEnd.PtyId) != replayPTY {
				t.Fatalf("replay end PTY = %d, want %d", body.ReplayEnd.PtyId, replayPTY)
			}
			replayPTY = 0
		case *sessionproto.ServerEnvelope_SyncComplete:
			if baseline.snapshot == nil || replayPTY != 0 {
				t.Fatalf("incomplete baseline: snapshot=%v replayPTY=%d", baseline.snapshot != nil, replayPTY)
			}
			return baseline
		default:
			t.Fatalf("unexpected baseline envelope %T", envelope.Body)
		}
	}
}

func (c *rawIntegrationClient) writePTYAndAwaitOutput(t *testing.T, ptyID domain.ObjectID, input, token string) {
	t.Helper()
	requestID := c.nextRequestID()
	if err := sessionproto.Write(c.conn, &sessionproto.ClientEnvelope{RequestId: requestID, Body: &sessionproto.ClientEnvelope_WritePty{WritePty: &sessionproto.WritePTY{PtyId: uint64(ptyID), Data: []byte(input)}}}); err != nil {
		t.Fatal(err)
	}
	var output []byte
	responded := false
	for !responded || !bytes.Contains(output, []byte(token)) {
		envelope := c.read(t)
		if envelope.ResponseTo == requestID {
			if envelope.GetError() != nil || envelope.GetCommandResult() == nil {
				t.Fatalf("WritePTY response = %#v", envelope)
			}
			responded = true
			continue
		}
		if body := envelope.GetPtyOutput(); body != nil && domain.ObjectID(body.PtyId) == ptyID {
			output = append(output, body.Data...)
		}
	}
}

func (c *rawIntegrationClient) exitPTYAndAwaitSnapshot(t *testing.T, ptyID domain.ObjectID, input string) (integrationExit, *sessionproto.Snapshot) {
	t.Helper()
	requestID := c.nextRequestID()
	if err := sessionproto.Write(c.conn, &sessionproto.ClientEnvelope{RequestId: requestID, Body: &sessionproto.ClientEnvelope_WritePty{WritePty: &sessionproto.WritePTY{PtyId: uint64(ptyID), Data: []byte(input)}}}); err != nil {
		t.Fatal(err)
	}
	var exit integrationExit
	var snapshotBytes []byte
	responded := false
	for {
		envelope := c.read(t)
		if envelope.ResponseTo == requestID {
			if envelope.GetError() != nil || envelope.GetCommandResult() == nil {
				t.Fatalf("exit WritePTY response = %#v", envelope)
			}
			responded = true
			continue
		}
		switch body := envelope.Body.(type) {
		case *sessionproto.ServerEnvelope_PtyOutput:
		case *sessionproto.ServerEnvelope_PtyExited:
			exit = integrationExit{leafID: domain.ObjectID(body.PtyExited.LeafId), ptyID: domain.ObjectID(body.PtyExited.PtyId), exitCode: int(body.PtyExited.ExitCode), signaled: body.PtyExited.Signaled}
		case *sessionproto.ServerEnvelope_SnapshotBegin:
			snapshotBytes = make([]byte, 0, body.SnapshotBegin.TotalBytes)
		case *sessionproto.ServerEnvelope_SnapshotChunk:
			if body.SnapshotChunk.Offset != uint64(len(snapshotBytes)) {
				t.Fatalf("live snapshot offset = %d, want %d", body.SnapshotChunk.Offset, len(snapshotBytes))
			}
			snapshotBytes = append(snapshotBytes, body.SnapshotChunk.Data...)
		case *sessionproto.ServerEnvelope_SnapshotEnd:
			if responded && exit.ptyID != 0 {
				return exit, unmarshalIntegrationSnapshot(t, snapshotBytes)
			}
		case *sessionproto.ServerEnvelope_RuntimeState:
		default:
			t.Fatalf("unexpected exit envelope %T", envelope.Body)
		}
	}
}

func (c *rawIntegrationClient) nextRequestID() uint64 {
	c.requestID++
	return c.requestID
}

func (c *rawIntegrationClient) disconnect(t *testing.T) {
	t.Helper()
	requestID := c.nextRequestID()
	if err := sessionproto.Write(c.conn, &sessionproto.ClientEnvelope{RequestId: requestID, Body: &sessionproto.ClientEnvelope_Disconnect{Disconnect: &sessionproto.Disconnect{}}}); err != nil {
		t.Fatalf("write disconnect: %v", err)
	}
	for {
		envelope := &sessionproto.ServerEnvelope{}
		err := c.reader.Read(envelope)
		if err == nil {
			continue
		}
		if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("disconnect read error = %v", err)
		}
		break
	}
	if err := c.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("close client: %v", err)
	}
}

func unmarshalIntegrationSnapshot(t *testing.T, data []byte) *sessionproto.Snapshot {
	t.Helper()
	snapshot := &sessionproto.Snapshot{}
	if err := proto.Unmarshal(data, snapshot); err != nil {
		t.Fatalf("unmarshal protocol snapshot: %v", err)
	}
	return snapshot
}

func requirePreservedCompositorPTY(t *testing.T, baseline integrationBaseline, got, want integrationPTYStatus, token string) {
	t.Helper()
	if got.leafID != want.leafID || got.ptyID != want.ptyID || got.pid != want.pid {
		t.Fatalf("PTY after compositor restart = %#v, want identity and PID %#v", got, want)
	}
	if !bytes.Contains(baseline.replays[got.ptyID], []byte(token)) {
		t.Fatalf("replay after compositor restart = %q, want token %q", baseline.replays[got.ptyID], token)
	}
	if err := unix.Kill(got.pid, 0); err != nil {
		t.Fatalf("preserved shell PID %d is not alive: %v", got.pid, err)
	}
}

func requireSinglePTY(t *testing.T, baseline integrationBaseline, leafID, ptyID domain.ObjectID) integrationPTYStatus {
	t.Helper()
	if len(baseline.statuses) != 1 {
		t.Fatalf("baseline PTY statuses = %#v, want exactly one", baseline.statuses)
	}
	status := baseline.statuses[0]
	if status.leafID != leafID || status.ptyID != ptyID || status.pid <= 0 {
		t.Fatalf("baseline PTY status = %#v, want leaf=%d pty=%d positive PID", status, leafID, ptyID)
	}
	if baseline.snapshot == nil || len(baseline.snapshot.Monitors) != 1 || len(baseline.snapshot.Monitors[0].Screens) != 1 {
		t.Fatalf("baseline snapshot = %#v", baseline.snapshot)
	}
	root := baseline.snapshot.Monitors[0].Screens[0].Root
	if root == nil || domain.ObjectID(root.Id) != leafID || root.GetShell() == nil || domain.ObjectID(root.GetShell().PtyId) != ptyID {
		t.Fatalf("baseline shell = %#v, want leaf=%d pty=%d", root, leafID, ptyID)
	}
	return status
}
