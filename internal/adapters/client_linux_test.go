//go:build linux

package adapters

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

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
