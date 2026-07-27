package usecase

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestSessionRuntimeIO(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "write owns the caller buffer before admission", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			invoked := make(chan struct{})
			proceed := make(chan struct{})
			pty.EXPECT().Write(mock.Anything, domain.ObjectID(20), mock.Anything).
				RunAndReturn(func(_ context.Context, _ domain.ObjectID, data []byte) error {
					close(invoked)
					if err := waitForSignal(proceed); err != nil {
						return err
					}
					if string(data) != "hello" {
						t.Errorf("runtime retained caller bytes: %q", data)
					}
					return nil
				}).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			input := []byte("hello")
			result := make(chan error, 1)
			ctx := runtimeTestContext(t)
			go func() { result <- runtime.WritePTY(ctx, 20, input) }()
			waitForTestSignal(t, invoked, "PTY write invocation")
			input[0] = 'X'
			close(proceed)
			if err := receiveTestResult(t, result, "PTY write result"); err != nil {
				t.Fatal(err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "resize of canonical pending pty is remembered for retry", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			initialEnsure := pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once()
			wantSize := ports.PTYSize{Rows: 40, Cols: 120}
			retried := make(chan struct{})
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), wantSize).
				Run(func(context.Context, domain.ObjectID, domain.ObjectID, ports.PTYSize) { close(retried) }).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20, Size: wantSize}, nil).Once().NotBefore(initialEnsure)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			ticks := make(chan time.Time, 1)
			timer := portsmocks.NewMockTimer(t)
			timer.EXPECT().C().Return(ticks).Maybe()
			clock := portsmocks.NewMockClock(t)
			clock.EXPECT().NewTimer(ports.RetryInitial).Return(timer).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			if err := runtime.ResizePTY(runtimeTestContext(t), 20, wantSize); err != nil {
				t.Fatal(err)
			}
			ticks <- time.Time{}
			waitForTestSignal(t, retried, "PTY resize retry")
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "live resize failure is returned", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20}, nil).Once()
			resizeErr := ports.NewRuntimeError(ports.PTYUnavailable, nil)
			pty.EXPECT().Resize(mock.Anything, domain.ObjectID(20), ports.PTYSize{Rows: 40, Cols: 120}).Return(resizeErr).Once()
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			err = runtime.ResizePTY(runtimeTestContext(t), 20, ports.PTYSize{Rows: 40, Cols: 120})
			if err != resizeErr {
				t.Fatalf("ResizePTY err=%v want=%v", err, resizeErr)
			}
		}},
		{name: "resize rejects a pty outside the canonical snapshot", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			err = runtime.ResizePTY(runtimeTestContext(t), 20, ports.PTYSize{Rows: 24, Cols: 80})
			if ports.RuntimeCodeOf(err) != ports.PTYNotFound {
				t.Fatalf("ResizePTY err=%v", err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t) })
	}
}
