package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/ports"
)

func runtimeTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
	t.Cleanup(cancel)
	return ctx
}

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
		err := closeSessionSubscription(t, subscription)
		if err != nil && ports.CodeOf(err) != ports.Closed && ports.RuntimeCodeOf(err) == 0 {
			t.Errorf("subscription cleanup: %v", err)
		}
	})
}

func closeSessionSubscription(t *testing.T, subscription ports.SessionSubscription) error {
	t.Helper()
	result := make(chan error, 1)
	go func() { result <- subscription.Close() }()
	return receiveTestResult(t, result, "subscription close")
}

func waitForTestSignal(t *testing.T, signal <-chan struct{}, operation string) {
	t.Helper()
	receiveTestResult(t, signal, operation)
}

func waitForRuntimeStartup(t *testing.T, runtime *SessionRuntime, signal <-chan struct{}) {
	t.Helper()
	waitForTestSignal(t, signal, "startup outbox check")
	if _, err := runtime.State(runtimeTestContext(t)); err != nil {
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
