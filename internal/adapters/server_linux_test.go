//go:build linux

package adapters

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
	"github.com/stretchr/testify/mock"
)

func TestProtocolServerHandshakeCorrelationBusyAndRecovery(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{
			name: "serves one correlated client and continues after disconnect",
			run: func(t *testing.T) {
				runtimeDir := newTmpfsRuntime(t)
				t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
				state := emptyProtocolState(t, 7)
				events := make(chan ports.SessionEvent)
				baseline := portsmocks.NewMockPTYBaseline(t)
				baseline.EXPECT().Statuses().Return(nil).Twice()
				baseline.EXPECT().Replays().Return(nil).Twice()
				baseline.EXPECT().Release().Twice()
				subscription := portsmocks.NewMockSessionSubscription(t)
				subscription.EXPECT().State().Return(state).Twice()
				subscription.EXPECT().PTYs().Return(baseline).Twice()
				subscription.EXPECT().Barrier().Return(uint64(41)).Twice()
				subscription.EXPECT().Events().Return((<-chan ports.SessionEvent)(events)).Twice()
				subscription.EXPECT().Close().Return(nil).Twice()
				service := portsmocks.NewMockSessionService(t)
				service.EXPECT().Subscribe(mock.Anything).Return(subscription, nil).Twice()
				service.EXPECT().WritePTY(mock.Anything, domain.ObjectID(9), []byte("input")).Return(nil).Once()
				clock := quietProtocolClock(t)

				server, err := NewProtocolServer(service, clock)
				if err != nil {
					t.Fatalf("NewProtocolServer() error = %v", err)
				}
				t.Cleanup(func() { _ = server.Close() })
				serveCtx, cancelServe := context.WithCancel(context.Background())
				defer cancelServe()
				serveErr := make(chan error, 1)
				go func() { serveErr <- server.Serve(serveCtx) }()

				first := dialRawProtocol(t, runtimeDir)
				writeRawHello(t, first, 1)
				firstReader := sessionproto.NewReader(first)
				welcome := readUntilWelcome(t, firstReader)
				if welcome.ResponseTo != 1 || welcome.GetWelcome().ProtocolMajor != protocolMajor || welcome.GetWelcome().ServerGeneration == 0 {
					t.Fatalf("welcome = %#v", welcome)
				}
				readUntilSyncComplete(t, firstReader, 41)

				second := dialRawProtocol(t, runtimeDir)
				defer func() { _ = second.Close() }()
				writeRawHello(t, second, 1)
				busy := &sessionproto.ServerEnvelope{}
				if err := sessionproto.NewReader(second).Read(busy); err != nil {
					t.Fatalf("read Busy: %v", err)
				}
				if busy.ResponseTo != 1 || busy.GetBusy() == nil {
					t.Fatalf("second client response = %#v, want Busy", busy)
				}

				request := &sessionproto.ClientEnvelope{RequestId: 2, Body: &sessionproto.ClientEnvelope_WritePty{WritePty: &sessionproto.WritePTY{PtyId: 9, Data: []byte("input")}}}
				if err := sessionproto.Write(first, request); err != nil {
					t.Fatalf("write PTY request: %v", err)
				}
				response := &sessionproto.ServerEnvelope{}
				if err := firstReader.Read(response); err != nil {
					t.Fatalf("read correlated response: %v", err)
				}
				if response.ResponseTo != 2 || response.GetCommandResult() == nil {
					t.Fatalf("response = %#v", response)
				}
				duplicate := &sessionproto.ClientEnvelope{RequestId: 2, Body: &sessionproto.ClientEnvelope_Ping{Ping: &sessionproto.Ping{Nonce: []byte("duplicate")}}}
				if err := sessionproto.Write(first, duplicate); err != nil {
					t.Fatalf("write duplicate request id: %v", err)
				}
				if err := firstReader.Read(&sessionproto.ServerEnvelope{}); err == nil {
					t.Fatal("duplicate request id did not close the connection")
				}
				_ = first.Close()

				third, thirdReader, thirdWelcome := dialUntilProtocolWelcome(t, runtimeDir)
				defer func() { _ = third.Close() }()
				if thirdWelcome.GetWelcome().ServerGeneration <= welcome.GetWelcome().ServerGeneration {
					t.Fatalf("generation did not advance: first=%d third=%d", welcome.GetWelcome().ServerGeneration, thirdWelcome.GetWelcome().ServerGeneration)
				}
				readUntilSyncComplete(t, thirdReader, 41)

				cancelServe()
				if err := server.Stop(context.Background()); err != nil {
					t.Fatalf("Stop() error = %v", err)
				}
				select {
				case err := <-serveErr:
					if err != nil && !errors.Is(err, context.Canceled) {
						t.Fatalf("Serve() error = %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Serve did not stop")
				}
				if _, err := os.Lstat(filepath.Join(runtimeDir, "nefertty", sessionSocketFilename)); err != nil {
					t.Fatalf("Stop removed owned socket: %v", err)
				}
				if err := server.Close(); err != nil {
					t.Fatalf("Close() error = %v", err)
				}
				if _, err := os.Lstat(filepath.Join(runtimeDir, "nefertty", sessionSocketFilename)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("Close did not remove owned socket: %v", err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestProtocolServerJoinsSubscriptionCloseErrors(t *testing.T) {
	closeFailure := errors.New("subscription close failed")
	tests := []struct {
		name              string
		request           *sessionproto.ClientEnvelope
		wantProtocolError bool
	}{
		{
			name:    "returns close failure after clean disconnect",
			request: &sessionproto.ClientEnvelope{RequestId: 2, Body: &sessionproto.ClientEnvelope_Disconnect{Disconnect: &sessionproto.Disconnect{}}},
		},
		{
			name:              "preserves protocol failure while joining close failure",
			request:           &sessionproto.ClientEnvelope{RequestId: 1, Body: &sessionproto.ClientEnvelope_Ping{Ping: &sessionproto.Ping{Nonce: []byte("duplicate")}}},
			wantProtocolError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := emptyProtocolState(t, 1)
			baseline := portsmocks.NewMockPTYBaseline(t)
			baseline.EXPECT().Statuses().Return(nil).Once()
			baseline.EXPECT().Replays().Return(nil).Once()
			baseline.EXPECT().Release().Once()
			events := make(chan ports.SessionEvent)
			subscription := portsmocks.NewMockSessionSubscription(t)
			subscription.EXPECT().PTYs().Return(baseline).Once()
			subscription.EXPECT().State().Return(state).Once()
			subscription.EXPECT().Barrier().Return(uint64(0)).Once()
			subscription.EXPECT().Events().Return((<-chan ports.SessionEvent)(events)).Once()
			subscription.EXPECT().Close().Return(closeFailure).Once()
			service := portsmocks.NewMockSessionService(t)
			service.EXPECT().Subscribe(mock.Anything).Return(subscription, nil).Once()
			server := &ProtocolServer{service: service, clock: quietProtocolClock(t), handshakeTime: time.Second}

			socket, serverConn, clientConn := realSessionSocketPair(t)
			t.Cleanup(func() { _ = socket.Close() })
			t.Cleanup(func() { _ = serverConn.Close() })
			t.Cleanup(func() { _ = clientConn.Close() })
			if err := clientConn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatalf("set client deadline: %v", err)
			}
			result := make(chan error, 1)
			go func() { result <- server.handleConnection(context.Background(), serverConn, func() {}) }()

			writeRawHello(t, clientConn, 1)
			reader := sessionproto.NewReader(clientConn)
			readUntilWelcome(t, reader)
			readUntilSyncComplete(t, reader, 0)
			if err := sessionproto.Write(clientConn, tt.request); err != nil {
				t.Fatalf("write terminating request: %v", err)
			}

			select {
			case err := <-result:
				if !errors.Is(err, closeFailure) {
					t.Fatalf("handleConnection() error = %v, want joined close failure", err)
				}
				if got := ports.RuntimeCodeOf(err) == ports.ProtocolViolation; got != tt.wantProtocolError {
					t.Fatalf("protocol failure = %v, want %v (err=%v)", got, tt.wantProtocolError, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("handleConnection did not return")
			}
		})
	}
}

func TestProtocolServerBoundsBusyHandshakeWrites(t *testing.T) {
	tests := []struct {
		name             string
		handshakeTimeout time.Duration
	}{
		{name: "blocked Busy write expires and releases handshake slot", handshakeTimeout: 30 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			socket, serverConn, clientConn := realSessionSocketPair(t)
			t.Cleanup(func() { _ = socket.Close() })
			t.Cleanup(func() { _ = serverConn.Close() })
			t.Cleanup(func() { _ = clientConn.Close() })
			if err := serverConn.SetWriteBuffer(1024); err != nil {
				t.Fatalf("set server write buffer: %v", err)
			}
			writeRawHello(t, clientConn, 1)
			if err := serverConn.SetWriteDeadline(time.Now().Add(tt.handshakeTimeout)); err != nil {
				t.Fatalf("set saturation deadline: %v", err)
			}
			for {
				if _, err := serverConn.Write(make([]byte, ports.MaxFrameBytes)); err != nil {
					break
				}
			}

			server := &ProtocolServer{
				handshakeTime: tt.handshakeTimeout,
				active:        &activeProtocolClient{generation: 1, conn: clientConn},
			}
			released := make(chan struct{})
			result := make(chan error, 1)
			go func() {
				result <- server.handleConnection(context.Background(), serverConn, func() { close(released) })
			}()

			select {
			case <-released:
			case <-time.After(3 * tt.handshakeTimeout):
				t.Fatal("Busy handshake did not release its admission slot")
			}
			select {
			case err := <-result:
				if err == nil {
					t.Fatal("blocked Busy write unexpectedly succeeded")
				}
				var timeout net.Error
				if !errors.As(err, &timeout) || !timeout.Timeout() {
					t.Fatalf("blocked Busy write error = %v, want deadline timeout", err)
				}
			case <-time.After(3 * tt.handshakeTimeout):
				t.Fatal("blocked Busy write remained stuck past handshake deadline")
			}
		})
	}
}

func TestProtocolServerBoundsIdleHandshakes(t *testing.T) {
	tests := []struct {
		name             string
		handshakeTimeout time.Duration
	}{
		{name: "caps pending peers and expires every admitted idle handshake", handshakeTimeout: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtimeDir := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
			service := portsmocks.NewMockSessionService(t)
			server, err := NewProtocolServer(service, quietProtocolClock(t), WithProtocolHandshakeTimeout(tt.handshakeTimeout))
			if err != nil {
				t.Fatalf("NewProtocolServer() error = %v", err)
			}
			t.Cleanup(func() { _ = server.Close() })
			serveCtx, cancelServe := context.WithCancel(context.Background())
			defer cancelServe()
			serveErr := make(chan error, 1)
			go func() { serveErr <- server.Serve(serveCtx) }()

			idle := make([]*net.UnixConn, 0, ports.MaxPendingHandshakes)
			for range ports.MaxPendingHandshakes {
				conn := dialRawProtocol(t, runtimeDir)
				idle = append(idle, conn)
				t.Cleanup(func() { _ = conn.Close() })
			}
			waitForProtocolConnectionCount(t, server, ports.MaxPendingHandshakes, tt.handshakeTimeout)

			extra := dialRawProtocol(t, runtimeDir)
			defer func() { _ = extra.Close() }()
			if err := extra.SetReadDeadline(time.Now().Add(tt.handshakeTimeout / 2)); err != nil {
				t.Fatal(err)
			}
			if _, err := extra.Read(make([]byte, 1)); err == nil {
				t.Fatal("peer above handshake admission limit remained open")
			} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				t.Fatalf("peer above handshake admission limit was not rejected promptly: %v", err)
			}

			for index, conn := range idle {
				if err := conn.SetReadDeadline(time.Now().Add(2 * tt.handshakeTimeout)); err != nil {
					t.Fatal(err)
				}
				if _, err := conn.Read(make([]byte, 1)); err == nil {
					t.Fatalf("idle handshake %d remained open", index)
				} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
					t.Fatalf("idle handshake %d did not expire: %v", index, err)
				}
			}
			waitForProtocolConnectionCount(t, server, 0, tt.handshakeTimeout)

			cancelServe()
			if err := server.Stop(context.Background()); err != nil {
				t.Fatalf("Stop() error = %v", err)
			}
			select {
			case err := <-serveErr:
				if err != nil {
					t.Fatalf("Serve() error = %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Serve did not stop")
			}
		})
	}
}

func TestProtocolServerHeartbeatUsesTimeoutAndResetsOnActivity(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, *ProtocolServer, chan struct{})
	}{
		{
			name: "fifteen second timeout closes inactive client",
			run: func(t *testing.T, server *ProtocolServer, _ chan struct{}) {
				if code := ports.RuntimeCodeOf(server.watchHeartbeat(context.Background(), nil)); code != ports.ProtocolViolation {
					t.Fatalf("watchHeartbeat() code = %v, want %v", code, ports.ProtocolViolation)
				}
			},
		},
		{
			name: "activity replaces timeout timer",
			run: func(t *testing.T, server *ProtocolServer, activity chan struct{}) {
				activity <- struct{}{}
				if code := ports.RuntimeCodeOf(server.watchHeartbeat(context.Background(), activity)); code != ports.ProtocolViolation {
					t.Fatalf("watchHeartbeat() code = %v, want %v", code, ports.ProtocolViolation)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first := portsmocks.NewMockTimer(t)
			firstTick := make(chan time.Time, 1)
			if tt.name == "fifteen second timeout closes inactive client" {
				firstTick <- time.Now()
			}
			first.EXPECT().C().Return((<-chan time.Time)(firstTick)).Once()
			first.EXPECT().Stop().Return(true).Once()
			clock := portsmocks.NewMockClock(t)
			clock.EXPECT().NewTimer(ports.HeartbeatTimeout).Return(first).Once()
			if tt.name == "activity replaces timeout timer" {
				second := portsmocks.NewMockTimer(t)
				secondTick := make(chan time.Time, 1)
				secondTick <- time.Now()
				second.EXPECT().C().Return((<-chan time.Time)(secondTick)).Once()
				second.EXPECT().Stop().Return(true).Once()
				clock.EXPECT().NewTimer(ports.HeartbeatTimeout).Return(second).Once()
			}
			activity := make(chan struct{}, 1)
			tt.run(t, &ProtocolServer{clock: clock}, activity)
		})
	}
}

func TestProtocolServerEnforcesRequestCapabilities(t *testing.T) {
	tests := []struct {
		name       string
		capability sessionproto.Capability
		envelope   *sessionproto.ClientEnvelope
		expectCall func(*portsmocks.MockSessionService, ports.PersistedState)
	}{
		{
			name: "apply command requires session commands", capability: sessionproto.Capability_SESSION_COMMANDS,
			envelope: &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_ApplyCommand{ApplyCommand: &sessionproto.ApplyCommand{Command: &sessionproto.ApplyCommand_CreateMonitor{CreateMonitor: &sessionproto.CreateMonitor{}}}}},
			expectCall: func(service *portsmocks.MockSessionService, state ports.PersistedState) {
				service.EXPECT().Apply(mock.Anything, mock.Anything).Return(state, nil).Once()
			},
		},
		{
			name: "write pty requires pty io", capability: sessionproto.Capability_PTY_IO,
			envelope: &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_WritePty{WritePty: &sessionproto.WritePTY{PtyId: 1, Data: []byte("x")}}},
			expectCall: func(service *portsmocks.MockSessionService, _ ports.PersistedState) {
				service.EXPECT().WritePTY(mock.Anything, domain.ObjectID(1), []byte("x")).Return(nil).Once()
			},
		},
		{
			name: "resize pty requires pty io", capability: sessionproto.Capability_PTY_IO,
			envelope: &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_ResizePty{ResizePty: &sessionproto.ResizePTY{PtyId: 1, Rows: 24, Cols: 80}}},
			expectCall: func(service *portsmocks.MockSessionService, _ ports.PersistedState) {
				service.EXPECT().ResizePTY(mock.Anything, domain.ObjectID(1), ports.PTYSize{Rows: 24, Cols: 80}).Return(nil).Once()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := emptyProtocolState(t, 1)
			for _, negotiated := range []bool{false, true} {
				caseName := "without capability"
				var capabilities []sessionproto.Capability
				if negotiated {
					caseName = "with capability"
					capabilities = []sessionproto.Capability{tt.capability}
				}
				t.Run(caseName, func(t *testing.T) {
					service := portsmocks.NewMockSessionService(t)
					if negotiated {
						tt.expectCall(service, state)
					}
					server := &ProtocolServer{service: service}
					response, _, fatal := server.dispatchRequest(context.Background(), tt.envelope, capabilities)
					if gotAccepted := fatal == nil; gotAccepted != negotiated {
						t.Fatalf("accepted = %v, want %v (response=%#v fatal=%v)", gotAccepted, negotiated, response, fatal)
					}
					if negotiated && response == nil {
						t.Fatal("accepted request returned no correlated response")
					}
				})
			}
		})
	}
}

func TestProtocolServerWritesNegotiatedRuntimeErrorsOnly(t *testing.T) {
	tests := []struct {
		name         string
		capabilities []sessionproto.Capability
		wantError    bool
	}{
		{name: "omits error without runtime errors"},
		{name: "writes error with runtime errors", capabilities: []sessionproto.Capability{sessionproto.Capability_RUNTIME_ERRORS}, wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var wire bytes.Buffer
			if err := writeNegotiatedRequestError(&wire, 7, ports.PTYUnavailable, tt.capabilities); err != nil {
				t.Fatalf("writeNegotiatedRequestError() error = %v", err)
			}
			if !tt.wantError {
				if wire.Len() != 0 {
					t.Fatalf("unnegotiated error wrote %d bytes", wire.Len())
				}
				return
			}
			envelope := &sessionproto.ServerEnvelope{}
			if err := sessionproto.NewReader(&wire).Read(envelope); err != nil {
				t.Fatalf("read error envelope: %v", err)
			}
			if envelope.ResponseTo != 7 || envelope.GetError() == nil {
				t.Fatalf("error envelope = %#v", envelope)
			}
		})
	}
}

func TestProtocolServerRejectsUnnegotiatedResponseClasses(t *testing.T) {
	tests := []struct {
		name              string
		capabilities      []sessionproto.Capability
		requestCapability sessionproto.Capability
		response          *sessionproto.ServerEnvelope
		wantError         bool
	}{
		{name: "session result requires session commands", requestCapability: sessionproto.Capability_SESSION_COMMANDS, response: commandSuccess(), wantError: true},
		{name: "session result accepts session commands", capabilities: []sessionproto.Capability{sessionproto.Capability_SESSION_COMMANDS}, requestCapability: sessionproto.Capability_SESSION_COMMANDS, response: commandSuccess()},
		{name: "pty result requires pty io", requestCapability: sessionproto.Capability_PTY_IO, response: commandSuccess(), wantError: true},
		{name: "pty result accepts pty io", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, requestCapability: sessionproto.Capability_PTY_IO, response: commandSuccess()},
		{name: "runtime error requires runtime errors", requestCapability: sessionproto.Capability_PTY_IO, response: requestError(ports.PTYUnavailable), wantError: true},
		{name: "runtime error accepts runtime errors", capabilities: []sessionproto.Capability{sessionproto.Capability_RUNTIME_ERRORS}, requestCapability: sessionproto.Capability_PTY_IO, response: requestError(ports.PTYUnavailable)},
		{name: "pong remains core", response: &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_Pong{Pong: &sessionproto.Pong{Nonce: []byte("x")}}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateResponseCapability(tt.response, tt.capabilities, tt.requestCapability)
			if got := err != nil; got != tt.wantError {
				t.Fatalf("validateResponseCapability() error = %v, wantError %v", err, tt.wantError)
			}
		})
	}
}

func TestProtocolServerDisconnectsOverflowingClientAndKeepsServing(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{
			name: "live overflow releases baseline and preserves listener",
			run: func(t *testing.T) {
				runtimeDir := newTmpfsRuntime(t)
				t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
				state := emptyProtocolState(t, 3)

				replays := make([]ports.PTYReplay, 0, 5)
				for ptyID := domain.ObjectID(1); ptyID <= 5; ptyID++ {
					chunks := make([]ports.ReplayChunk, 0, ports.MaxReplayPTYBytes/ports.MaxPTYChunkBytes)
					for offset := 0; offset < ports.MaxReplayPTYBytes; offset += ports.MaxPTYChunkBytes {
						chunks = append(chunks, ports.ReplayChunk{Offset: uint64(offset), Data: make([]byte, ports.MaxPTYChunkBytes)})
					}
					replays = append(replays, ports.PTYReplay{PTYID: ptyID, NextOffset: ports.MaxReplayPTYBytes, Chunks: chunks})
				}
				firstBaseline := portsmocks.NewMockPTYBaseline(t)
				firstBaseline.EXPECT().Statuses().Return(nil).Once()
				firstBaseline.EXPECT().Replays().Return(replays).Once()
				released := make(chan struct{})
				firstBaseline.EXPECT().Release().Run(func() { close(released) }).Once()
				firstEvents := make(chan ports.SessionEvent, ports.MaxClientMessages+1)
				for sequence := uint64(1); sequence <= ports.MaxClientMessages+1; sequence++ {
					firstEvents <- ports.SessionEvent{Sequence: sequence, Kind: ports.SessionEventRuntimeReady, Runtime: ports.RuntimeReady}
				}
				firstSubscription := portsmocks.NewMockSessionSubscription(t)
				firstSubscription.EXPECT().State().Return(state).Once()
				firstSubscription.EXPECT().PTYs().Return(firstBaseline).Once()
				firstSubscription.EXPECT().Barrier().Return(uint64(0)).Once()
				firstSubscription.EXPECT().Events().Return((<-chan ports.SessionEvent)(firstEvents)).Once()
				firstSubscription.EXPECT().Close().Return(nil).Once()

				secondBaseline := portsmocks.NewMockPTYBaseline(t)
				secondBaseline.EXPECT().Statuses().Return(nil).Once()
				secondBaseline.EXPECT().Replays().Return(nil).Once()
				secondBaseline.EXPECT().Release().Once()
				secondEvents := make(chan ports.SessionEvent)
				secondSubscription := portsmocks.NewMockSessionSubscription(t)
				secondSubscription.EXPECT().State().Return(state).Once()
				secondSubscription.EXPECT().PTYs().Return(secondBaseline).Once()
				secondSubscription.EXPECT().Barrier().Return(uint64(9)).Once()
				secondSubscription.EXPECT().Events().Return((<-chan ports.SessionEvent)(secondEvents)).Once()
				secondSubscription.EXPECT().Close().Return(nil).Once()

				service := portsmocks.NewMockSessionService(t)
				service.EXPECT().Subscribe(mock.Anything).Return(firstSubscription, nil).Once()
				service.EXPECT().Subscribe(mock.Anything).Return(secondSubscription, nil).Once()
				server, err := NewProtocolServer(service, quietProtocolClock(t))
				if err != nil {
					t.Fatalf("NewProtocolServer() error = %v", err)
				}
				t.Cleanup(func() { _ = server.Close() })
				serveCtx, cancelServe := context.WithCancel(context.Background())
				defer cancelServe()
				serveErr := make(chan error, 1)
				go func() { serveErr <- server.Serve(serveCtx) }()

				slow := dialRawProtocol(t, runtimeDir)
				writeRawHello(t, slow, 1)
				select {
				case <-released:
				case <-time.After(2 * time.Second):
					_ = slow.Close()
					t.Fatal("overflow did not release pinned baseline")
				}
				_ = slow.Close()

				next, reader, welcome := dialUntilProtocolWelcome(t, runtimeDir)
				defer func() { _ = next.Close() }()
				if welcome.GetWelcome() == nil {
					t.Fatalf("reconnect response = %#v", welcome)
				}
				readUntilSyncComplete(t, reader, 9)

				cancelServe()
				if err := server.Stop(context.Background()); err != nil {
					t.Fatalf("Stop() error = %v", err)
				}
				select {
				case <-serveErr:
				case <-time.After(2 * time.Second):
					t.Fatal("Serve did not stop after overflow recovery")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func waitForProtocolConnectionCount(t *testing.T, server *ProtocolServer, wanted int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		server.mu.Lock()
		count := len(server.connections)
		server.mu.Unlock()
		if count == wanted {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("protocol connection count = %d, want %d", count, wanted)
		}
		time.Sleep(time.Millisecond)
	}
}

func emptyProtocolState(t *testing.T, revision uint64) ports.PersistedState {
	t.Helper()
	snapshot, err := domain.NewSnapshot(revision, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: 1}
}

func quietProtocolClock(t *testing.T) *portsmocks.MockClock {
	t.Helper()
	timer := portsmocks.NewMockTimer(t)
	never := make(chan time.Time)
	timer.EXPECT().C().Return((<-chan time.Time)(never)).Maybe()
	timer.EXPECT().Stop().Return(true).Maybe()
	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().NewTimer(ports.HeartbeatTimeout).Return(timer).Maybe()
	return clock
}

func quietClientClock(t *testing.T) *portsmocks.MockClock {
	t.Helper()
	timer := portsmocks.NewMockTimer(t)
	never := make(chan time.Time)
	timer.EXPECT().C().Return((<-chan time.Time)(never)).Maybe()
	timer.EXPECT().Stop().Return(true).Maybe()
	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().NewTimer(ports.HeartbeatInterval).Return(timer).Maybe()
	return clock
}

func triggeredClientHeartbeatClock(t *testing.T) *portsmocks.MockClock {
	t.Helper()
	first := portsmocks.NewMockTimer(t)
	tick := make(chan time.Time, 1)
	tick <- time.Now()
	first.EXPECT().C().Return((<-chan time.Time)(tick)).Once()
	first.EXPECT().Stop().Return(true).Once()
	second := portsmocks.NewMockTimer(t)
	never := make(chan time.Time)
	second.EXPECT().C().Return((<-chan time.Time)(never)).Once()
	second.EXPECT().Stop().Return(true).Once()
	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().NewTimer(ports.HeartbeatInterval).Return(first).Once()
	clock.EXPECT().NewTimer(ports.HeartbeatInterval).Return(second).Once()
	return clock
}

func dialRawProtocol(t *testing.T, runtimeDir string) *net.UnixConn {
	t.Helper()
	path := filepath.Join(runtimeDir, "nefertty", sessionSocketFilename)
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
		if err == nil {
			if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			return conn
		}
		if time.Now().After(deadline) {
			t.Fatalf("dial protocol socket: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func dialUntilProtocolWelcome(t *testing.T, runtimeDir string) (*net.UnixConn, *sessionproto.Reader, *sessionproto.ServerEnvelope) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn := dialRawProtocol(t, runtimeDir)
		writeRawHello(t, conn, 1)
		reader := sessionproto.NewReader(conn)
		envelope := &sessionproto.ServerEnvelope{}
		if err := reader.Read(envelope); err != nil {
			_ = conn.Close()
			t.Fatalf("read reconnect handshake: %v", err)
		}
		if envelope.GetWelcome() != nil {
			return conn, reader, envelope
		}
		_ = conn.Close()
		if envelope.GetBusy() == nil || time.Now().After(deadline) {
			t.Fatalf("reconnect response = %#v", envelope)
		}
	}
}

func writeRawHello(t *testing.T, conn *net.UnixConn, requestID uint64) {
	t.Helper()
	err := sessionproto.Write(conn, &sessionproto.ClientEnvelope{RequestId: requestID, Body: &sessionproto.ClientEnvelope_Hello{Hello: &sessionproto.Hello{
		ProtocolMajor: protocolMajor,
		ProtocolMinor: protocolMinor,
		ClientNonce:   []byte("test-client"),
		Capabilities:  serverCapabilities(),
	}}})
	if err != nil {
		t.Fatalf("write Hello: %v", err)
	}
}

func readUntilWelcome(t *testing.T, reader *sessionproto.Reader) *sessionproto.ServerEnvelope {
	t.Helper()
	envelope := &sessionproto.ServerEnvelope{}
	if err := reader.Read(envelope); err != nil {
		t.Fatalf("read Welcome: %v", err)
	}
	if envelope.GetWelcome() == nil {
		t.Fatalf("first server envelope = %#v, want Welcome", envelope)
	}
	return envelope
}

func readUntilSyncComplete(t *testing.T, reader *sessionproto.Reader, barrier uint64) {
	t.Helper()
	for {
		envelope := &sessionproto.ServerEnvelope{}
		if err := reader.Read(envelope); err != nil {
			t.Fatalf("read baseline: %v", err)
		}
		if complete := envelope.GetSyncComplete(); complete != nil {
			if complete.EventSequence != barrier {
				t.Fatalf("barrier = %d, want %d", complete.EventSequence, barrier)
			}
			return
		}
	}
}
