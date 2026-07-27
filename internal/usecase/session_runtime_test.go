package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestSessionRuntimeLifecycle(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "current is serialized and close is idempotent", check: func(t *testing.T) {
			initial := emptyPersistedState(t)
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(initial, nil).Once()
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}

			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
				if err := waitForSignal(ctx.Done()); err != nil {
					return ports.PTYEvent{}, err
				}
				return ports.PTYEvent{}, ctx.Err()
			}).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			clock := portsmocks.NewMockClock(t)

			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			got, err := runtime.Current(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			requirePersistedStateEqual(t, got, initial)
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-runtime.Done():
			default:
				t.Fatal("Done remained open after Close")
			}
			if runtime.Err() != nil {
				t.Fatalf("Err=%v, want nil", runtime.Err())
			}
		}},
		{name: "fatal overflow preserves primary through cleanup failures", check: func(t *testing.T) {
			initial := emptyPersistedState(t)
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(initial, nil).Once()
			startupHead := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(startupHead) }).Return(nil, false, nil).Once()
			storeCloseErr := errors.New("store close")
			store.EXPECT().Close().Return(storeCloseErr).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			pty := portsmocks.NewMockPTYRuntime(t)
			primary := ports.NewRuntimeError(ports.RuntimeOverflow, errors.New("overflow"))
			pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(context.Context) (ports.PTYEvent, error) {
				if err := waitForSignal(startupHead); err != nil {
					return ports.PTYEvent{}, err
				}
				return ports.PTYEvent{}, primary
			}).Once()
			ptyCloseErr := errors.New("pty close")
			pty.EXPECT().Close(mock.Anything).Return(ptyCloseErr).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			select {
			case <-runtime.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("runtime did not terminate on overflow")
			}
			if runtime.Err() != primary || runtime.Err() != runtime.Err() {
				t.Fatalf("Err is not stable primary: %v", runtime.Err())
			}
			closeErr := runtime.Close(runtimeTestContext(t))
			if ports.RuntimeCodeOf(closeErr) != ports.RuntimeOverflow || !errors.Is(closeErr, ptyCloseErr) || !errors.Is(closeErr, storeCloseErr) {
				t.Fatalf("Close error did not compose primary and cleanup: %v", closeErr)
			}
			if _, err := runtime.Current(runtimeTestContext(t)); ports.RuntimeCodeOf(err) != ports.RuntimeOverflow {
				t.Fatalf("Current err=%v", err)
			}
		}},
		{name: "caller cancellation bounds waiting but not owned cleanup", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			startupComplete := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			closeStarted := make(chan struct{})
			releaseClose := make(chan struct{})
			pty.EXPECT().Close(mock.MatchedBy(func(ctx context.Context) bool { return ctx.Done() == nil })).
				RunAndReturn(func(context.Context) error {
					close(closeStarted)
					return waitForSignal(releaseClose)
				}).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForRuntimeStartup(t, runtime, startupComplete)
			ctx, cancel := context.WithCancel(runtimeTestContext(t))
			result := make(chan error, 1)
			go func() { result <- runtime.Close(ctx) }()
			waitForTestSignal(t, closeStarted, "PTY close start")
			cancel()
			if err := receiveTestResult(t, result, "canceled runtime close"); !errors.Is(err, context.Canceled) {
				t.Fatalf("Close err=%v", err)
			}
			select {
			case <-runtime.Done():
				t.Fatal("Done closed before owned cleanup completed")
			default:
			}
			close(releaseClose)
			select {
			case <-runtime.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("owned cleanup did not complete")
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.check(t)
		})
	}
}
