package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/ports"
)

func cleanupSessionRuntime(t *testing.T, runtime *SessionRuntime) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
		defer cancel()
		if err := runtime.Close(ctx); errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("runtime cleanup: %v", err)
		}
	})
}

func cleanupSessionSubscription(t *testing.T, subscription ports.SessionSubscription) {
	t.Helper()
	t.Cleanup(func() {
		result := make(chan error, 1)
		go func() { result <- subscription.Close() }()
		if err := receiveTestResult(t, result, "subscription cleanup"); err != nil {
			t.Errorf("subscription cleanup: %v", err)
		}
	})
}

func waitForTestSignal(t *testing.T, signal <-chan struct{}, operation string) {
	t.Helper()
	receiveTestResult(t, signal, operation)
}

func waitForRuntimeStartup(t *testing.T, runtime *SessionRuntime, signal <-chan struct{}) {
	t.Helper()
	waitForTestSignal(t, signal, "startup outbox check")
	ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
	defer cancel()
	if _, err := runtime.State(ctx); err != nil {
		t.Fatalf("startup coordinator barrier: %v", err)
	}
}

func waitForSignal(signal <-chan struct{}) error {
	timer := time.NewTimer(concurrencyTestTimeout)
	defer timer.Stop()
	select {
	case <-signal:
		return nil
	case <-timer.C:
		return errors.New("timed out waiting for signal")
	}
}

func receiveTestValue[T any](t *testing.T, values <-chan T, operation string) (T, bool) {
	t.Helper()
	timer := time.NewTimer(concurrencyTestTimeout)
	defer timer.Stop()
	select {
	case value, open := <-values:
		return value, open
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", operation)
		var zero T
		return zero, false
	}
}

func waitForClosedSessionEvents(t *testing.T, events <-chan ports.SessionEvent) {
	t.Helper()
	if event, open := receiveTestValue(t, events, "session event channel close"); open {
		t.Fatalf("unexpected event before close: %+v", event)
	}
}
