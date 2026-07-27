//go:build linux

package adapters

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
	"github.com/stretchr/testify/mock"
)

func TestProtocolClientDeadlineResetErrorsAreJoined(t *testing.T) {
	tests := []struct {
		name    string
		primary error
	}{
		{name: "returns reset failure"},
		{name: "preserves primary failure", primary: errUnexpectedResponse},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			socket, server, client := realSessionSocketPair(t)
			t.Cleanup(func() { _ = socket.Close() })
			t.Cleanup(func() { _ = client.Close() })
			if err := server.Close(); err != nil {
				t.Fatalf("close server connection: %v", err)
			}
			result := tt.primary
			joinDeadlineResetError(server, &result)
			if !errors.Is(result, net.ErrClosed) {
				t.Fatalf("joined error = %v, want deadline reset failure", result)
			}
			if tt.primary != nil && !errors.Is(result, tt.primary) {
				t.Fatalf("joined error = %v, want primary %v", result, tt.primary)
			}
		})
	}
}

func TestProtocolClientExplicitRequestsAndProjection(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{
			name: "all p02 commands and pty io use correlated typed requests",
			run: func(t *testing.T) {
				runtimeDir := newTmpfsRuntime(t)
				t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
				state := emptyProtocolState(t, 8)
				events := make(chan ports.SessionEvent)
				baseline := portsmocks.NewMockPTYBaseline(t)
				baseline.EXPECT().Statuses().Return([]ports.PTYStatus{{LeafID: 1, PTYID: 2, PID: 3, PGID: 3, Size: ports.PTYSize{Rows: 24, Cols: 80}}}).Once()
				baseline.EXPECT().Replays().Return([]ports.PTYReplay{{PTYID: 2, NextOffset: 3, Chunks: []ports.ReplayChunk{{Offset: 0, Data: []byte("abc")}}}}).Once()
				baseline.EXPECT().Release().Once()
				subscription := portsmocks.NewMockSessionSubscription(t)
				subscription.EXPECT().State().Return(state).Once()
				subscription.EXPECT().PTYs().Return(baseline).Once()
				subscription.EXPECT().Barrier().Return(uint64(5)).Once()
				subscription.EXPECT().Events().Return((<-chan ports.SessionEvent)(events)).Once()
				subscription.EXPECT().Close().Return(nil).Once()
				reconnectedState := emptyProtocolState(t, 9)
				reconnectedBaseline := portsmocks.NewMockPTYBaseline(t)
				reconnectedBaseline.EXPECT().Statuses().Return([]ports.PTYStatus{{LeafID: 1, PTYID: 2, PID: 3, PGID: 3, Size: ports.PTYSize{Rows: 24, Cols: 80}}}).Once()
				reconnectedBaseline.EXPECT().Replays().Return([]ports.PTYReplay{{PTYID: 2, NextOffset: 4, Chunks: []ports.ReplayChunk{{Offset: 0, Data: []byte("abcd")}}}}).Once()
				reconnectedBaseline.EXPECT().Release().Once()
				reconnectedEvents := make(chan ports.SessionEvent)
				reconnectedSubscription := portsmocks.NewMockSessionSubscription(t)
				reconnectedSubscription.EXPECT().State().Return(reconnectedState).Once()
				reconnectedSubscription.EXPECT().PTYs().Return(reconnectedBaseline).Once()
				reconnectedSubscription.EXPECT().Barrier().Return(uint64(6)).Once()
				reconnectedSubscription.EXPECT().Events().Return((<-chan ports.SessionEvent)(reconnectedEvents)).Once()
				reconnectedSubscription.EXPECT().Close().Return(nil).Once()

				service := portsmocks.NewMockSessionService(t)
				service.EXPECT().Subscribe(mock.Anything).Return(subscription, nil).Once()
				service.EXPECT().Subscribe(mock.Anything).Return(reconnectedSubscription, nil).Once()
				service.EXPECT().Apply(mock.Anything, mock.Anything).Return(state, nil).Times(13)
				service.EXPECT().WritePTY(mock.Anything, domain.ObjectID(2), []byte("input")).Return(nil).Once()
				service.EXPECT().WritePTY(mock.Anything, domain.ObjectID(2), []byte("missing")).Return(ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once()
				service.EXPECT().ResizePTY(mock.Anything, domain.ObjectID(2), ports.PTYSize{Rows: 40, Cols: 120}).Return(nil).Once()
				server, err := NewProtocolServer(service, quietProtocolClock(t))
				if err != nil {
					t.Fatalf("NewProtocolServer() error = %v", err)
				}
				t.Cleanup(func() { _ = server.Close() })
				serveCtx, cancelServe := context.WithCancel(context.Background())
				defer cancelServe()
				serveErr := make(chan error, 1)
				go func() { serveErr <- server.Serve(serveCtx) }()

				client, err := DialProtocolClient(context.Background(), triggeredClientHeartbeatClock(t))
				if err != nil {
					t.Fatalf("DialProtocolClient() error = %v", err)
				}
				t.Cleanup(func() { _ = client.Close() })
				clientCtx, cancelClient := context.WithCancel(context.Background())
				defer cancelClient()
				clientErr := make(chan error, 1)
				go func() { clientErr <- client.Serve(clientCtx) }()
				select {
				case <-client.SyncComplete():
				case <-time.After(2 * time.Second):
					t.Fatal("client did not complete baseline")
				}
				if snapshot := client.Snapshot(); snapshot == nil || snapshot.Revision() != 8 {
					t.Fatalf("snapshot = %#v, want revision 8", snapshot)
				}
				statuses := client.PTYStatuses()
				if len(statuses) != 1 || statuses[0].PTYID != 2 || statuses[0].PID != 3 {
					t.Fatalf("statuses = %#v", statuses)
				}
				replays := client.PTYReplays()
				if len(replays) != 1 || string(replays[0].Chunks[0].Data) != "abc" || replays[0].NextOffset != 3 {
					t.Fatalf("replays = %#v", replays)
				}

				ratio, err := domain.NewSplitRatio(5000)
				if err != nil {
					t.Fatal(err)
				}
				commands := []struct {
					name   string
					invoke func(context.Context) (uint64, error)
				}{
					{name: "create monitor", invoke: func(ctx context.Context) (uint64, error) { return client.CreateMonitor(ctx, 8) }},
					{name: "create screen", invoke: func(ctx context.Context) (uint64, error) { return client.CreateScreen(ctx, 8, 1) }},
					{name: "activate screen", invoke: func(ctx context.Context) (uint64, error) { return client.ActivateScreen(ctx, 8, 1, 2) }},
					{name: "remove screen", invoke: func(ctx context.Context) (uint64, error) { return client.RemoveScreen(ctx, 8, 2) }},
					{name: "remove monitor", invoke: func(ctx context.Context) (uint64, error) { return client.RemoveMonitor(ctx, 8, 1) }},
					{name: "set output hint", invoke: func(ctx context.Context) (uint64, error) {
						return client.SetOutputBindingHint(ctx, 8, 1, domain.NewOutputBindingHint(domain.NewOutputFingerprint("make", "model", "serial"), "connector"))
					}},
					{name: "create leaf", invoke: func(ctx context.Context) (uint64, error) { return client.CreateLeaf(ctx, 8, 2) }},
					{name: "split leaf", invoke: func(ctx context.Context) (uint64, error) { return client.SplitLeaf(ctx, 8, 3, domain.PlacementRight) }},
					{name: "resize split", invoke: func(ctx context.Context) (uint64, error) { return client.ResizeSplit(ctx, 8, 3, ratio) }},
					{name: "set focused leaf", invoke: func(ctx context.Context) (uint64, error) { return client.SetFocusedLeaf(ctx, 8, 2, 3) }},
					{name: "close leaf", invoke: func(ctx context.Context) (uint64, error) { return client.CloseLeaf(ctx, 8, 3) }},
					{name: "move relative", invoke: func(ctx context.Context) (uint64, error) {
						return client.MoveSubtreeRelative(ctx, 8, 3, 4, domain.PlacementLeft)
					}},
					{name: "move to empty screen", invoke: func(ctx context.Context) (uint64, error) { return client.MoveSubtreeToEmptyScreen(ctx, 8, 3, 2) }},
				}
				for _, command := range commands {
					t.Run(command.name, func(t *testing.T) {
						ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						defer cancel()
						revision, err := command.invoke(ctx)
						if err != nil {
							t.Fatalf("request error = %v", err)
						}
						if revision != 8 {
							t.Fatalf("revision = %d, want 8", revision)
						}
					})
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if err := client.WritePTY(ctx, 2, []byte("input")); err != nil {
					t.Fatalf("WritePTY() error = %v", err)
				}
				if err := client.WritePTY(ctx, 2, []byte("missing")); ports.RuntimeCodeOf(err) != ports.PTYUnavailable {
					t.Fatalf("WritePTY() error code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), ports.PTYUnavailable, err)
				}
				if err := client.ResizePTY(ctx, 2, ports.PTYSize{Rows: 40, Cols: 120}); err != nil {
					t.Fatalf("ResizePTY() error = %v", err)
				}

				if err := client.Close(); err != nil {
					t.Fatalf("client Close() error = %v", err)
				}
				select {
				case err := <-clientErr:
					if err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, context.Canceled) {
						t.Fatalf("client Serve() error = %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("client Serve did not stop")
				}

				reconnected, err := dialProtocolClientUntilAdmitted(t, quietClientClock(t))
				if err != nil {
					t.Fatalf("reconnect DialProtocolClient() error = %v", err)
				}
				reconnectedCtx, cancelReconnected := context.WithCancel(context.Background())
				defer cancelReconnected()
				reconnectedErr := make(chan error, 1)
				go func() { reconnectedErr <- reconnected.Serve(reconnectedCtx) }()
				select {
				case <-reconnected.SyncComplete():
				case <-time.After(2 * time.Second):
					t.Fatal("reconnected client did not complete baseline")
				}
				if snapshot := reconnected.Snapshot(); snapshot == nil || snapshot.Revision() != 9 {
					t.Fatalf("reconnected snapshot = %#v, want revision 9", snapshot)
				}
				reconnectedStatuses := reconnected.PTYStatuses()
				reconnectedReplays := reconnected.PTYReplays()
				if len(reconnectedStatuses) != 1 || reconnectedStatuses[0].PID != 3 || len(reconnectedReplays) != 1 || string(reconnectedReplays[0].Chunks[0].Data) != "abcd" {
					t.Fatalf("reconnected projection statuses=%#v replays=%#v", reconnectedStatuses, reconnectedReplays)
				}
				if err := reconnected.Close(); err != nil {
					t.Fatalf("reconnected Close() error = %v", err)
				}
				select {
				case <-reconnectedErr:
				case <-time.After(2 * time.Second):
					t.Fatal("reconnected Serve did not stop")
				}

				cancelServe()
				if err := server.Stop(context.Background()); err != nil {
					t.Fatalf("server Stop() error = %v", err)
				}
				select {
				case <-serveErr:
				case <-time.After(2 * time.Second):
					t.Fatal("server Serve did not stop")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func TestProtocolClientEnforcesCanonicalBaselineTranscript(t *testing.T) {
	tests := []struct {
		name      string
		frames    func(*testing.T) []*sessionproto.ServerEnvelope
		wantError bool
	}{
		{
			name: "accepts snapshot statuses and replays in canonical order",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				frames := baselineSnapshotFrames(t)
				frames = append(frames,
					statusEnvelope(1), statusEnvelope(2),
					replayBeginEnvelope(1, 0, 0), replayEndEnvelope(1),
					replayBeginEnvelope(2, 0, 0), replayEndEnvelope(2),
					syncCompleteEnvelope(9),
				)
				return frames
			},
		},
		{
			name: "rejects skipped snapshot phase",
			frames: func(*testing.T) []*sessionproto.ServerEnvelope {
				return []*sessionproto.ServerEnvelope{statusEnvelope(1)}
			},
			wantError: true,
		},
		{
			name: "rejects duplicate snapshot begin",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				frames := baselineSnapshotFrames(t)
				return []*sessionproto.ServerEnvelope{frames[0], frames[0]}
			},
			wantError: true,
		},
		{
			name: "rejects snapshot phase regression",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				frames := baselineSnapshotFrames(t)
				return append(frames, frames[1])
			},
			wantError: true,
		},
		{
			name: "rejects out of order status ids",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				return append(baselineSnapshotFrames(t), statusEnvelope(2), statusEnvelope(1))
			},
			wantError: true,
		},
		{
			name: "rejects status phase regression after replay",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				return append(baselineSnapshotFrames(t), replayBeginEnvelope(1, 0, 0), replayEndEnvelope(1), statusEnvelope(2))
			},
			wantError: true,
		},
		{
			name: "rejects out of order replay ids",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				return append(baselineSnapshotFrames(t),
					replayBeginEnvelope(2, 0, 0), replayEndEnvelope(2),
					replayBeginEnvelope(1, 0, 0),
				)
			},
			wantError: true,
		},
		{
			name: "rejects sync before replay end",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				return append(baselineSnapshotFrames(t), replayBeginEnvelope(1, 0, 0), syncCompleteEnvelope(9))
			},
			wantError: true,
		},
		{
			name: "rejects live-only message during baseline",
			frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
				return append(baselineSnapshotFrames(t), &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_RuntimeState{RuntimeState: &sessionproto.RuntimeState{State: sessionproto.RuntimeStateValue_RUNTIME_READY}}})
			},
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newProjectionProtocolClient()
			var gotErr error
			for _, frame := range tt.frames(t) {
				if gotErr = client.consumeProjectionEnvelope(frame); gotErr != nil {
					break
				}
			}
			if (gotErr != nil) != tt.wantError {
				t.Fatalf("consumeProjectionEnvelope() error = %v, wantError %v", gotErr, tt.wantError)
			}
			if gotErr != nil && ports.RuntimeCodeOf(gotErr) != ports.ProtocolViolation {
				t.Fatalf("consumeProjectionEnvelope() code = %v, want %v", ports.RuntimeCodeOf(gotErr), ports.ProtocolViolation)
			}
		})
	}
}

func TestProtocolClientReleasesAbandonedSnapshotBaselines(t *testing.T) {
	tests := []struct {
		name        string
		repetitions int
		chunkBytes  int
	}{
		{name: "repeated malformed baselines retain no snapshot payload", repetitions: 64, chunkBytes: 64 << 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			abandoned := make([]*ProtocolClient, 0, tt.repetitions)
			retainedCapacity := 0
			for index := range tt.repetitions {
				client := newProjectionProtocolClient()
				begin := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_SnapshotBegin{SnapshotBegin: &sessionproto.SnapshotBegin{
					Revision:   uint64(index + 1),
					TotalBytes: ports.MaxSnapshotWireBytes,
					Sha256:     make([]byte, 32),
				}}}
				if err := client.consumeProjectionEnvelope(begin); err != nil {
					t.Fatalf("consume SnapshotBegin %d: %v", index, err)
				}
				if err := client.consumeProjectionEnvelope(&sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_SnapshotChunk{SnapshotChunk: &sessionproto.SnapshotChunk{
					Data: make([]byte, tt.chunkBytes),
				}}}); err != nil {
					t.Fatalf("consume SnapshotChunk %d: %v", index, err)
				}
				assembler := client.assembler
				err := client.consumeProjectionEnvelope(&sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_RuntimeState{RuntimeState: &sessionproto.RuntimeState{
					State: sessionproto.RuntimeStateValue_RUNTIME_READY,
				}}})
				if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
					t.Fatalf("malformed baseline %d code = %v, want %v (err=%v)", index, ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
				}
				retainedCapacity += cap(assembler.data)
				if client.assembler != nil {
					t.Fatalf("malformed baseline %d retained active assembler", index)
				}
				abandoned = append(abandoned, client)
			}
			if retainedCapacity != 0 {
				t.Fatalf("%d abandoned baselines retained %d bytes of snapshot capacity", len(abandoned), retainedCapacity)
			}
		})
	}
}

func TestProtocolClientRejectsUnnegotiatedResponseClasses(t *testing.T) {
	tests := []struct {
		name              string
		capabilities      []sessionproto.Capability
		requestCapability sessionproto.Capability
		envelope          *sessionproto.ServerEnvelope
		wantError         bool
	}{
		{name: "session command result requires session commands", requestCapability: sessionproto.Capability_SESSION_COMMANDS, envelope: &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{}}}, wantError: true},
		{name: "session command result accepts session commands", capabilities: []sessionproto.Capability{sessionproto.Capability_SESSION_COMMANDS}, requestCapability: sessionproto.Capability_SESSION_COMMANDS, envelope: &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{}}}},
		{name: "pty result requires pty io", requestCapability: sessionproto.Capability_PTY_IO, envelope: &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{}}}, wantError: true},
		{name: "pty result accepts pty io", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, requestCapability: sessionproto.Capability_PTY_IO, envelope: &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{}}}},
		{name: "error requires runtime errors", requestCapability: sessionproto.Capability_SESSION_COMMANDS, envelope: requestError(ports.PTYUnavailable), wantError: true},
		{name: "error accepts runtime errors", capabilities: []sessionproto.Capability{sessionproto.Capability_RUNTIME_ERRORS}, requestCapability: sessionproto.Capability_SESSION_COMMANDS, envelope: requestError(ports.PTYUnavailable)},
		{name: "pong remains core", envelope: &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_Pong{Pong: &sessionproto.Pong{Nonce: []byte("x")}}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			responses := make(chan protocolResponse, 1)
			client := &ProtocolClient{
				capabilities: tt.capabilities,
				pending: map[uint64]pendingProtocolResponse{
					7: {responses: responses, capability: tt.requestCapability},
				},
			}
			tt.envelope.ResponseTo = 7
			err := client.deliverResponse(tt.envelope)
			if got := err != nil; got != tt.wantError {
				t.Fatalf("deliverResponse() error = %v, wantError %v", err, tt.wantError)
			}
			if err != nil && ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("error code = %v, want %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation)
			}
			if !tt.wantError {
				select {
				case response := <-responses:
					if response.envelope != tt.envelope {
						t.Fatalf("delivered envelope = %#v, want %#v", response.envelope, tt.envelope)
					}
				default:
					t.Fatal("accepted response was not delivered")
				}
			}
		})
	}
}

func TestProtocolClientRejectsUnnegotiatedProjectionClasses(t *testing.T) {
	tests := []struct {
		name         string
		capabilities []sessionproto.Capability
		prepare      func(*testing.T, *ProtocolClient)
		envelope     func(*testing.T) *sessionproto.ServerEnvelope
		wantError    bool
	}{
		{
			name:    "snapshot remains a core class",
			prepare: func(_ *testing.T, client *ProtocolClient) { client.synced = true; client.lastSequence = 1 },
			envelope: func(t *testing.T) *sessionproto.ServerEnvelope {
				frames := baselineSnapshotFrames(t)
				frames[0].EventSequence = 2
				return frames[0]
			},
		},
		{name: "pty status requires pty io", prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope {
			frame := statusEnvelope(1)
			frame.EventSequence = 2
			return frame
		}, wantError: true},
		{name: "pty status accepts pty io", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope {
			frame := statusEnvelope(1)
			frame.EventSequence = 2
			return frame
		}},
		{name: "live pty output requires pty io", prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return outputEnvelope(1, 0, []byte("x"), 2) }, wantError: true},
		{name: "live pty output accepts pty io", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return outputEnvelope(1, 0, []byte("x"), 2) }},
		{name: "pty exit requires pty io", prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return exitedEnvelope(2) }, wantError: true},
		{name: "pty exit accepts pty io", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return exitedEnvelope(2) }},
		{name: "runtime state requires runtime errors", prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return runtimeEnvelope(2) }, wantError: true},
		{name: "runtime state accepts runtime errors", capabilities: []sessionproto.Capability{sessionproto.Capability_RUNTIME_ERRORS}, prepare: prepareSyncedProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return runtimeEnvelope(2) }},
		{name: "replay begin requires raw replay", prepare: prepareReplayProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return replayBeginEnvelope(1, 0, 1) }, wantError: true},
		{name: "replay begin accepts raw replay", capabilities: []sessionproto.Capability{sessionproto.Capability_RAW_REPLAY}, prepare: prepareReplayProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return replayBeginEnvelope(1, 0, 1) }},
		{name: "replay output requires raw replay", prepare: prepareActiveReplayProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return outputEnvelope(1, 0, []byte("x"), 0) }, wantError: true},
		{name: "replay output accepts raw replay", capabilities: []sessionproto.Capability{sessionproto.Capability_RAW_REPLAY}, prepare: prepareActiveReplayProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return outputEnvelope(1, 0, []byte("x"), 0) }},
		{name: "replay end requires raw replay", prepare: prepareEmptyActiveReplayProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return replayEndEnvelope(1) }, wantError: true},
		{name: "replay end accepts raw replay", capabilities: []sessionproto.Capability{sessionproto.Capability_RAW_REPLAY}, prepare: prepareEmptyActiveReplayProjection, envelope: func(*testing.T) *sessionproto.ServerEnvelope { return replayEndEnvelope(1) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newProjectionProtocolClientWithCapabilities(tt.capabilities)
			tt.prepare(t, client)
			err := client.consumeProjectionEnvelope(tt.envelope(t))
			if got := err != nil; got != tt.wantError {
				t.Fatalf("consumeProjectionEnvelope() error = %v, wantError %v", err, tt.wantError)
			}
			if err != nil && ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("error code = %v, want %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation)
			}
		})
	}
}

func TestProtocolClientScopesRepeatedLiveSequenceToSnapshotFrames(t *testing.T) {
	tests := []struct {
		name      string
		frames    func(*testing.T) []*sessionproto.ServerEnvelope
		wantError bool
	}{
		{name: "distinct output events advance", frames: func(*testing.T) []*sessionproto.ServerEnvelope {
			return []*sessionproto.ServerEnvelope{outputEnvelope(1, 0, []byte("a"), 2), outputEnvelope(1, 1, []byte("b"), 3)}
		}},
		{name: "repeated output event sequence is rejected", frames: func(*testing.T) []*sessionproto.ServerEnvelope {
			return []*sessionproto.ServerEnvelope{outputEnvelope(1, 0, []byte("a"), 2), outputEnvelope(1, 1, []byte("b"), 2)}
		}, wantError: true},
		{name: "repeated status event sequence is rejected", frames: func(*testing.T) []*sessionproto.ServerEnvelope {
			first, second := statusEnvelope(1), statusEnvelope(1)
			first.EventSequence, second.EventSequence = 2, 2
			return []*sessionproto.ServerEnvelope{first, second}
		}, wantError: true},
		{name: "repeated runtime event sequence is rejected", frames: func(*testing.T) []*sessionproto.ServerEnvelope {
			return []*sessionproto.ServerEnvelope{runtimeEnvelope(2), runtimeEnvelope(2)}
		}, wantError: true},
		{name: "snapshot frame group shares one sequence", frames: liveSnapshotFrames},
		{name: "distinct output cannot reuse completed snapshot sequence", frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
			frames := liveSnapshotFrames(t)
			return append(frames, outputEnvelope(1, 0, []byte("x"), 2))
		}, wantError: true},
		{name: "output cannot interleave snapshot frame group", frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
			frames := liveSnapshotFrames(t)
			return []*sessionproto.ServerEnvelope{frames[0], outputEnvelope(1, 0, []byte("x"), 3)}
		}, wantError: true},
		{name: "snapshot chunk cannot advance within frame group", frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
			frames := liveSnapshotFrames(t)
			frames[1].EventSequence = 3
			return frames[:2]
		}, wantError: true},
		{name: "next snapshot must advance after completed group", frames: func(t *testing.T) []*sessionproto.ServerEnvelope {
			first, second := liveSnapshotFrames(t), liveSnapshotFrames(t)
			return append(first, second[0])
		}, wantError: true},
		{name: "sequence regression is rejected", frames: func(*testing.T) []*sessionproto.ServerEnvelope {
			return []*sessionproto.ServerEnvelope{outputEnvelope(1, 0, []byte("a"), 3), outputEnvelope(1, 1, []byte("b"), 2)}
		}, wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newProjectionProtocolClientWithCapabilities([]sessionproto.Capability{sessionproto.Capability_PTY_IO, sessionproto.Capability_RUNTIME_ERRORS})
			prepareSyncedProjection(t, client)
			var gotErr error
			for _, frame := range tt.frames(t) {
				if gotErr = client.consumeProjectionEnvelope(frame); gotErr != nil {
					break
				}
			}
			if got := gotErr != nil; got != tt.wantError {
				t.Fatalf("consumeProjectionEnvelope() error = %v, wantError %v", gotErr, tt.wantError)
			}
		})
	}
}

func TestProtocolClientBoundsReplayProjection(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{
			name: "rejects baseline aggregate before appending overflowing replay",
			run: func(t *testing.T) {
				client := newProjectionProtocolClientWithLimits(clientReplayLimits{ptyBytes: 4, globalBytes: 6, maxPTYs: 2, maxChunks: 4})
				frames := append(baselineSnapshotFrames(t),
					replayBeginEnvelope(1, 0, 4), outputEnvelope(1, 0, []byte("abcd"), 0), replayEndEnvelope(1),
					replayBeginEnvelope(2, 0, 3),
				)
				var err error
				for _, frame := range frames {
					if err = client.consumeProjectionEnvelope(frame); err != nil {
						break
					}
				}
				if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
					t.Fatalf("baseline aggregate error code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
				}
			},
		},
		{
			name: "rejects baseline replay count before allocating another projection",
			run: func(t *testing.T) {
				client := newProjectionProtocolClientWithLimits(clientReplayLimits{ptyBytes: 4, globalBytes: 6, maxPTYs: 1, maxChunks: 4})
				frames := append(baselineSnapshotFrames(t),
					replayBeginEnvelope(1, 0, 0), replayEndEnvelope(1),
					replayBeginEnvelope(2, 0, 0),
				)
				var err error
				for _, frame := range frames {
					if err = client.consumeProjectionEnvelope(frame); err != nil {
						break
					}
				}
				if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
					t.Fatalf("baseline count error code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
				}
			},
		},
		{
			name: "evicts oldest immutable live chunks per pty and globally",
			run: func(t *testing.T) {
				client := newProjectionProtocolClientWithLimits(clientReplayLimits{ptyBytes: 5, globalBytes: 6, maxPTYs: 2, maxChunks: 4})
				frames := append(baselineSnapshotFrames(t),
					replayBeginEnvelope(1, 0, 3), outputEnvelope(1, 0, []byte("abc"), 0), replayEndEnvelope(1),
					replayBeginEnvelope(2, 0, 2), outputEnvelope(2, 0, []byte("de"), 0), replayEndEnvelope(2),
					syncCompleteEnvelope(9),
				)
				for _, frame := range frames {
					if err := client.consumeProjectionEnvelope(frame); err != nil {
						t.Fatalf("consume baseline: %v", err)
					}
				}

				firstLive := []byte("fg")
				if err := client.consumeProjectionEnvelope(outputEnvelope(2, 2, firstLive, 10)); err != nil {
					t.Fatalf("consume first live output: %v", err)
				}
				firstLive[0] = 'X'
				replays := client.PTYReplays()
				if len(replays) != 2 || !replays[0].Truncated || replays[0].FirstOffset != 3 || replays[0].NextOffset != 3 || len(replays[0].Chunks) != 0 {
					t.Fatalf("globally evicted replay = %#v", replays)
				}
				if got := replayProjectionData(replays[1]); got != "defg" {
					t.Fatalf("immutable replay data = %q, want %q", got, "defg")
				}

				if err := client.consumeProjectionEnvelope(outputEnvelope(2, 4, []byte("hi"), 11)); err != nil {
					t.Fatalf("consume second live output: %v", err)
				}
				replays = client.PTYReplays()
				if !replays[1].Truncated || replays[1].FirstOffset != 2 || replays[1].NextOffset != 6 || replayProjectionData(replays[1]) != "fghi" {
					t.Fatalf("per-pty evicted replay = %#v", replays[1])
				}
			},
		},
		{
			name: "rejects overflowing live offset",
			run: func(t *testing.T) {
				client := newProjectionProtocolClientWithLimits(defaultClientReplayLimits())
				for _, frame := range append(baselineSnapshotFrames(t), syncCompleteEnvelope(9)) {
					if err := client.consumeProjectionEnvelope(frame); err != nil {
						t.Fatalf("consume baseline: %v", err)
					}
				}
				err := client.consumeProjectionEnvelope(outputEnvelope(3, ^uint64(0), []byte("xy"), 10))
				if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
					t.Fatalf("overflowing offset code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

func newProjectionProtocolClient() *ProtocolClient {
	return newProjectionProtocolClientWithLimits(defaultClientReplayLimits())
}

func newProjectionProtocolClientWithCapabilities(capabilities []sessionproto.Capability) *ProtocolClient {
	client := newProjectionProtocolClientWithLimits(defaultClientReplayLimits())
	client.capabilities = append([]sessionproto.Capability(nil), capabilities...)
	return client
}

func newProjectionProtocolClientWithLimits(limits clientReplayLimits) *ProtocolClient {
	return &ProtocolClient{
		capabilities:   serverCapabilities(),
		statuses:       make(map[domain.ObjectID]ports.PTYStatus),
		replays:        newClientReplayProjection(limits),
		stagedStatuses: make(map[domain.ObjectID]ports.PTYStatus),
		stagedReplays:  make(map[domain.ObjectID]ports.PTYReplay),
		replayLimits:   limits,
		syncComplete:   make(chan struct{}),
	}
}

func prepareSyncedProjection(_ *testing.T, client *ProtocolClient) {
	client.synced = true
	client.lastSequence = 1
	client.snapshot = emptySnapshotForProjection()
}

func prepareReplayProjection(_ *testing.T, client *ProtocolClient) {
	client.baselinePhase = baselineStatuses
	client.stagedSnapshot = emptySnapshotForProjection()
}

func prepareActiveReplayProjection(_ *testing.T, client *ProtocolClient) {
	client.baselinePhase = baselineReplays
	client.stagedSnapshot = emptySnapshotForProjection()
	client.currentReplay = &ports.PTYReplay{PTYID: 1, FirstOffset: 0, NextOffset: 1}
}

func prepareEmptyActiveReplayProjection(_ *testing.T, client *ProtocolClient) {
	client.baselinePhase = baselineReplays
	client.stagedSnapshot = emptySnapshotForProjection()
	client.currentReplay = &ports.PTYReplay{PTYID: 1}
}

func emptySnapshotForProjection() *domain.Snapshot {
	snapshot, err := domain.NewSnapshot(1, nil)
	if err != nil {
		panic(err)
	}
	return snapshot
}

func liveSnapshotFrames(t *testing.T) []*sessionproto.ServerEnvelope {
	frames := baselineSnapshotFrames(t)
	for _, frame := range frames {
		frame.EventSequence = 2
	}
	return frames
}

func exitedEnvelope(sequence uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{EventSequence: sequence, Body: &sessionproto.ServerEnvelope_PtyExited{PtyExited: &sessionproto.PTYExited{LeafId: 1, PtyId: 1}}}
}

func runtimeEnvelope(sequence uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{EventSequence: sequence, Body: &sessionproto.ServerEnvelope_RuntimeState{RuntimeState: &sessionproto.RuntimeState{State: sessionproto.RuntimeStateValue_RUNTIME_READY}}}
}

func baselineSnapshotFrames(t *testing.T) []*sessionproto.ServerEnvelope {
	t.Helper()
	frames, err := snapshotFrames(emptyProtocolState(t, 1).Snapshot)
	if err != nil {
		t.Fatalf("snapshotFrames() error = %v", err)
	}
	return frames
}

func statusEnvelope(ptyID uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_PtyStatus{PtyStatus: &sessionproto.PTYStatus{
		LeafId: ptyID, PtyId: ptyID, Pid: int64(ptyID), Pgid: int64(ptyID), Rows: 24, Cols: 80,
	}}}
}

func replayBeginEnvelope(ptyID, firstOffset, nextOffset uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_ReplayBegin{ReplayBegin: &sessionproto.ReplayBegin{
		PtyId: ptyID, FirstOffset: firstOffset, NextOffset: nextOffset,
	}}}
}

func replayEndEnvelope(ptyID uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_ReplayEnd{ReplayEnd: &sessionproto.ReplayEnd{PtyId: ptyID}}}
}

func outputEnvelope(ptyID, offset uint64, data []byte, sequence uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{
		EventSequence: sequence,
		Body: &sessionproto.ServerEnvelope_PtyOutput{PtyOutput: &sessionproto.PTYOutput{
			PtyId: ptyID, Offset: offset, Data: data,
		}},
	}
}

func syncCompleteEnvelope(sequence uint64) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_SyncComplete{SyncComplete: &sessionproto.SyncComplete{EventSequence: sequence}}}
}

func replayProjectionData(replay ports.PTYReplay) string {
	var data []byte
	for _, chunk := range replay.Chunks {
		data = append(data, chunk.Data...)
	}
	return string(data)
}

func dialProtocolClientUntilAdmitted(t *testing.T, clock ports.Clock) (*ProtocolClient, error) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		client, err := DialProtocolClient(context.Background(), clock)
		if ports.RuntimeCodeOf(err) != ports.ClientBusy {
			return client, err
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(5 * time.Millisecond)
	}
}
