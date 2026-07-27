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
				case <-time.After(10 * time.Second):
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
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
				case <-time.After(5 * time.Second):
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
				case <-time.After(10 * time.Second):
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
				case <-time.After(5 * time.Second):
					t.Fatal("reconnected Serve did not stop")
				}

				cancelServe()
				if err := server.Stop(context.Background()); err != nil {
					t.Fatalf("server Stop() error = %v", err)
				}
				select {
				case <-serveErr:
				case <-time.After(5 * time.Second):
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
	deadline := time.Now().Add(5 * time.Second)
	for {
		client, err := DialProtocolClient(context.Background(), clock)
		if ports.RuntimeCodeOf(err) != ports.ClientBusy {
			return client, err
		}
		if time.Now().After(deadline) {
			return nil, err
		}
	}
}
