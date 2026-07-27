package usecase

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestOutboxWorkerFairness(t *testing.T) {
	tests := []struct {
		name    string
		backlog int
	}{
		{name: "close is serviced between fifo heads", backlog: 256},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			var mu sync.Mutex
			acknowledged := 0
			effects := 0
			store.EXPECT().Head().RunAndReturn(func() (domain.PTYIntent, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				if acknowledged == tt.backlog {
					return nil, false, nil
				}
				index := acknowledged + 1
				return domain.TerminatePTY{
					ID: domain.IntentID{Revision: uint64(index)}, LeafID: domain.ObjectID(1000 + index), PTYID: domain.ObjectID(2000 + index),
				}, true, nil
			}).Maybe()
			store.EXPECT().AckHead(mock.Anything).RunAndReturn(func(id domain.IntentID) error {
				mu.Lock()
				defer mu.Unlock()
				want := uint64(acknowledged + 1)
				if id.Revision != want || effects != acknowledged+1 {
					return fmt.Errorf("ack=%d want=%d effects=%d", id.Revision, want, effects)
				}
				acknowledged++
				return nil
			}).Maybe()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			firstEffect := make(chan struct{})
			releaseFirstEffect := make(chan struct{})
			var first sync.Once
			pty.EXPECT().Terminate(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, _ domain.ObjectID) error {
				blocked := false
				first.Do(func() {
					blocked = true
					close(firstEffect)
				})
				if blocked {
					select {
					case <-releaseFirstEffect:
					case <-time.After(concurrencyTestTimeout):
						return errors.New("timed out waiting for first outbox effect release")
					}
				}
				mu.Lock()
				effects++
				mu.Unlock()
				return nil
			}).Maybe()
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, firstEffect, "first outbox effect")
			closeResult := make(chan error, 1)
			ctx := runtimeTestContext(t)
			go func() { closeResult <- runtime.Close(ctx) }()
			close(releaseFirstEffect)
			if err := receiveTestResult(t, closeResult, "runtime close during outbox backlog"); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if acknowledged == 0 || acknowledged >= tt.backlog {
				t.Fatalf("acknowledged=%d backlog=%d; close was not serviced between heads", acknowledged, tt.backlog)
			}
		})
	}
}

func TestOutboxWorker(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "superseded spawn is acknowledged without effect", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			intent := domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 10, PTYID: 20}
			firstHead := store.EXPECT().Head().Return(intent, true, nil).Once()
			ack := store.EXPECT().AckHead(intent.ID).Return(nil).Once().NotBefore(firstHead)
			drained := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(drained) }).Return(nil, false, nil).Once().NotBefore(ack)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			if _, err := runtime.Current(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			waitForTestSignal(t, drained, "outbox drain completion")
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "canonical spawn is ensured before acknowledgment", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			intent := domain.SpawnPTY{ID: domain.IntentID{Revision: 4}, LeafID: 10, PTYID: 20}
			firstHead := store.EXPECT().Head().Return(intent, true, nil).Once()
			ack := store.EXPECT().AckHead(intent.ID).Return(nil).Once().NotBefore(firstHead)
			drained := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(drained) }).Return(nil, false, nil).Once().NotBefore(ack)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20}, nil).Once()
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			if _, err := runtime.Current(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			waitForTestSignal(t, drained, "outbox drain completion")
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "stale spawn then terminate drains fifo without obsolete spawn", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			spawn := domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 10, PTYID: 20}
			terminate := domain.TerminatePTY{ID: domain.IntentID{Revision: 2}, LeafID: 10, PTYID: 20}
			spawnHead := store.EXPECT().Head().Return(spawn, true, nil).Once()
			spawnAck := store.EXPECT().AckHead(spawn.ID).Return(nil).Once().NotBefore(spawnHead)
			terminateHead := store.EXPECT().Head().Return(terminate, true, nil).Once().NotBefore(spawnAck)
			terminateAck := store.EXPECT().AckHead(terminate.ID).Return(nil).Once().NotBefore(terminateHead)
			drained := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(drained) }).Return(nil, false, nil).Once().NotBefore(terminateAck)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			effect := pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(nil).Once()
			terminateAck.NotBefore(effect)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			if _, err := runtime.Current(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			waitForTestSignal(t, drained, "outbox drain completion")
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "effect success and ack failure redelivers same head", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			intent := domain.TerminatePTY{ID: domain.IntentID{Revision: 2}, LeafID: 10, PTYID: 20}
			firstHead := store.EXPECT().Head().Return(intent, true, nil).Once()
			firstFailure := make(chan struct{})
			firstAck := store.EXPECT().AckHead(intent.ID).Run(func(domain.IntentID) { close(firstFailure) }).
				Return(ports.NewError(ports.StorageIO, nil)).Once().NotBefore(firstHead)
			secondHead := store.EXPECT().Head().Return(intent, true, nil).Once().NotBefore(firstAck)
			secondAck := store.EXPECT().AckHead(intent.ID).Return(nil).Once().NotBefore(secondHead)
			finalHeadEntered := make(chan struct{})
			releaseFinalHead := make(chan struct{})
			store.EXPECT().Head().RunAndReturn(func() (domain.PTYIntent, bool, error) {
				close(finalHeadEntered)
				return nil, false, waitForSignal(releaseFinalHead)
			}).Once().NotBefore(secondAck)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			firstEffect := pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(nil).Once()
			secondEffect := pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(nil).Once().NotBefore(firstEffect)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once().NotBefore(secondEffect)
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
			waitForTestSignal(t, firstFailure, "first outbox acknowledgment failure")
			state, err := runtime.State(runtimeTestContext(t))
			if err != nil || state != ports.RuntimeDegraded {
				t.Fatalf("state=%v err=%v", state, err)
			}
			ticks <- time.Time{}
			waitForTestSignal(t, finalHeadEntered, "final outbox head")
			type stateResult struct {
				state ports.RuntimeState
				err   error
			}
			stateResultChannel := make(chan stateResult, 1)
			ctx := runtimeTestContext(t)
			go func() {
				got, stateErr := runtime.State(ctx)
				stateResultChannel <- stateResult{state: got, err: stateErr}
			}()
			close(releaseFinalHead)
			result := receiveTestResult(t, stateResultChannel, "ready state result")
			state, err = result.state, result.err
			if err != nil || state != ports.RuntimeReady {
				t.Fatalf("state=%v err=%v", state, err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "reconcile spawn then ack redelivery reuses the live effect", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			spawn := domain.SpawnPTY{ID: domain.IntentID{Revision: 4}, LeafID: 10, PTYID: 20}
			firstHead := store.EXPECT().Head().Return(spawn, true, nil).Once()
			firstAck := store.EXPECT().AckHead(spawn.ID).Return(ports.NewError(ports.StorageIO, nil)).Once().NotBefore(firstHead)
			secondHead := store.EXPECT().Head().Return(spawn, true, nil).Once().NotBefore(firstAck)
			secondAck := store.EXPECT().AckHead(spawn.ID).Return(nil).Once().NotBefore(secondHead)
			finalHeadEntered := make(chan struct{})
			releaseFinalHead := make(chan struct{})
			store.EXPECT().Head().RunAndReturn(func() (domain.PTYIntent, bool, error) {
				close(finalHeadEntered)
				return nil, false, waitForSignal(releaseFinalHead)
			}).Once().NotBefore(secondAck)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			reconcileEnsure := pty.EXPECT().Ensure(mock.Anything, spawn.LeafID, spawn.PTYID, defaultPTYSize()).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once()
			effectEnsure := pty.EXPECT().Ensure(mock.Anything, spawn.LeafID, spawn.PTYID, defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: spawn.LeafID, PTYID: spawn.PTYID, Size: defaultPTYSize()}, nil).Once().NotBefore(reconcileEnsure)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once().NotBefore(effectEnsure)
			reconcileTimer := portsmocks.NewMockTimer(t)
			reconcileTimer.EXPECT().C().Return(make(chan time.Time)).Maybe()
			reconcileTimer.EXPECT().Stop().Return(true).Once()
			outboxTick := make(chan time.Time, 1)
			outboxTimer := portsmocks.NewMockTimer(t)
			outboxTimer.EXPECT().C().Return(outboxTick).Maybe()
			clock := portsmocks.NewMockClock(t)
			firstTimer := clock.EXPECT().NewTimer(ports.RetryInitial).Return(reconcileTimer).Once()
			clock.EXPECT().NewTimer(ports.RetryInitial).Return(outboxTimer).Once().NotBefore(firstTimer)
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			state, err := runtime.State(runtimeTestContext(t))
			if err != nil || state != ports.RuntimeDegraded {
				t.Fatalf("state=%v err=%v", state, err)
			}
			outboxTick <- time.Time{}
			waitForTestSignal(t, finalHeadEntered, "final outbox head")
			type stateResponse struct {
				state ports.RuntimeState
				err   error
			}
			stateResult := make(chan stateResponse, 1)
			ctx := runtimeTestContext(t)
			go func() {
				state, stateErr := runtime.State(ctx)
				stateResult <- stateResponse{state: state, err: stateErr}
			}()
			close(releaseFinalHead)
			result := receiveTestResult(t, stateResult, "ready state result")
			if result.err != nil || result.state != ports.RuntimeReady {
				t.Fatalf("state=%v err=%v", result.state, result.err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "canonical terminate is fatal and never acknowledged", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			intent := domain.TerminatePTY{ID: domain.IntentID{Revision: 4}, LeafID: 10, PTYID: 20}
			store.EXPECT().Head().Return(intent, true, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20}, nil).Once()
			pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
				if err := waitForSignal(ctx.Done()); err != nil {
					return ports.PTYEvent{}, err
				}
				return ports.PTYEvent{}, ctx.Err()
			}).Maybe()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, runtime.Done(), "fatal outbox runtime")
			if got := ports.RuntimeCodeOf(runtime.Err()); got != ports.RuntimeInvariant {
				t.Fatalf("fatal code=%v err=%v", got, runtime.Err())
			}
			if err := runtime.Close(runtimeTestContext(t)); ports.RuntimeCodeOf(err) != ports.RuntimeInvariant {
				t.Fatalf("Close err=%v", err)
			}
		}},
		{name: "internal protocol failure is fatal instead of retried", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			intent := domain.TerminatePTY{ID: domain.IntentID{Revision: 1}, LeafID: 10, PTYID: 20}
			store.EXPECT().Head().Return(intent, true, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(ports.NewRuntimeError(ports.ProtocolViolation, nil)).Once()
			pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
				if err := waitForSignal(ctx.Done()); err != nil {
					return ports.PTYEvent{}, err
				}
				return ports.PTYEvent{}, ctx.Err()
			}).Maybe()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, runtime.Done(), "fatal protocol runtime")
			if ports.RuntimeCodeOf(runtime.Err()) != ports.RuntimeInvariant {
				t.Fatalf("Err=%v", runtime.Err())
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t) })
	}
}

func TestClassifyIntent(t *testing.T) {
	canonical := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}}).Snapshot
	tests := []struct {
		name      string
		intent    domain.PTYIntent
		want      intentAction
		wantFatal bool
	}{
		{name: "canonical spawn", intent: domain.SpawnPTY{LeafID: 10, PTYID: 20}, want: actionEnsure},
		{name: "superseded spawn", intent: domain.SpawnPTY{LeafID: 10, PTYID: 30}, want: actionSkipSuperseded},
		{name: "conflicting spawn", intent: domain.SpawnPTY{LeafID: 11, PTYID: 20}, want: actionInvariantFailure, wantFatal: true},
		{name: "stale terminate", intent: domain.TerminatePTY{LeafID: 10, PTYID: 30}, want: actionTerminate},
		{name: "canonical terminate", intent: domain.TerminatePTY{LeafID: 10, PTYID: 20}, want: actionInvariantFailure, wantFatal: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := classifyIntent(canonical, tt.intent)
			if got != tt.want {
				t.Fatalf("action=%v want=%v", got, tt.want)
			}
			if tt.wantFatal != (ports.RuntimeCodeOf(err) == ports.RuntimeInvariant) {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestOutboxRecoveryErrorStopsAdmissions(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "commit uncertain", err: ports.NewError(ports.StorageCommitUncertain, errors.New("uncertain"))},
		{name: "corrupt", err: ports.NewError(ports.CorruptStore, errors.New("corrupt"))},
		{name: "recovery required", err: ports.NewError(ports.RecoveryRequired, errors.New("recovery"))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, tt.err).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
				if err := waitForSignal(ctx.Done()); err != nil {
					return ports.PTYEvent{}, err
				}
				return ports.PTYEvent{}, ctx.Err()
			}).Maybe()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, runtime.Done(), "recovery-required runtime")
			if runtime.Err() == nil || ports.RuntimeCodeOf(runtime.Err()) != ports.RuntimeRecoveryRequired {
				t.Fatalf("Err=%v", runtime.Err())
			}
			_, applyErr := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{Command: domain.NewCreateMonitor()})
			if applyErr == nil {
				t.Fatal("Apply succeeded after recovery-required")
			}
		})
	}
}

func TestOutboxBackoff(t *testing.T) {
	tests := []struct {
		name      string
		durations []time.Duration
		check     func(*testing.T)
	}{
		{name: "doubles from 100ms and caps at 30s", durations: []time.Duration{
			100 * time.Millisecond,
			200 * time.Millisecond,
			400 * time.Millisecond,
			800 * time.Millisecond,
			1600 * time.Millisecond,
			3200 * time.Millisecond,
			6400 * time.Millisecond,
			12800 * time.Millisecond,
			25600 * time.Millisecond,
			30 * time.Second,
			30 * time.Second,
		}, check: func(t *testing.T) {}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.check(t)
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			attempted := make(chan struct{}, len(tt.durations))
			store.EXPECT().Head().RunAndReturn(func() (domain.PTYIntent, bool, error) {
				attempted <- struct{}{}
				return nil, false, ports.NewError(ports.StorageIO, nil)
			}).Times(len(tt.durations))
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			clock := portsmocks.NewMockClock(t)
			ticks := make([]chan time.Time, len(tt.durations))
			timers := make([]*portsmocks.MockTimer, len(tt.durations))
			var previous *mock.Call
			for index, duration := range tt.durations {
				ticks[index] = make(chan time.Time, 1)
				timers[index] = portsmocks.NewMockTimer(t)
				timers[index].EXPECT().C().Return(ticks[index]).Maybe()
				call := clock.EXPECT().NewTimer(duration).Return(timers[index]).Once()
				if previous != nil {
					call.NotBefore(previous)
				}
				previous = call
			}
			timers[len(timers)-1].EXPECT().Stop().Return(true).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, attempted, "initial outbox attempt")
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeDegraded || event.PersistenceErrCode != ports.StorageIO || event.RetryAfter != tt.durations[0] {
				t.Fatalf("initial retry event=%+v", event)
			}
			for index := 0; index < len(ticks)-1; index++ {
				ticks[index] <- time.Time{}
				waitForTestSignal(t, attempted, "outbox retry attempt")
				if tt.durations[index] == tt.durations[index+1] {
					assertNoSessionEvent(t, subscription.Events(), "unchanged capped retry health was republished")
					continue
				}
				if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeDegraded || event.PersistenceErrCode != ports.StorageIO || event.RetryAfter != tt.durations[index+1] {
					t.Fatalf("retry %d event=%+v", index+1, event)
				}
			}
			state, err := runtime.State(runtimeTestContext(t))
			if err != nil || state != ports.RuntimeDegraded {
				t.Fatalf("state=%v err=%v", state, err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOutboxBackoffReset(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "new head restarts at initial delay", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			first := domain.TerminatePTY{ID: domain.IntentID{Revision: 1}, LeafID: 10, PTYID: 20}
			second := domain.TerminatePTY{ID: domain.IntentID{Revision: 2}, LeafID: 11, PTYID: 21}
			firstHead := store.EXPECT().Head().Return(first, true, nil).Once()
			firstFailure := make(chan struct{})
			firstAck := store.EXPECT().AckHead(first.ID).Run(func(domain.IntentID) { close(firstFailure) }).
				Return(ports.NewError(ports.StorageIO, nil)).Once().NotBefore(firstHead)
			retryHead := store.EXPECT().Head().Return(first, true, nil).Once().NotBefore(firstAck)
			ack := store.EXPECT().AckHead(first.ID).Return(nil).Once().NotBefore(retryHead)
			store.EXPECT().Head().Return(second, true, nil).Once().NotBefore(ack)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			firstEffect := pty.EXPECT().Terminate(mock.Anything, first.PTYID).Return(nil).Once()
			secondEffect := pty.EXPECT().Terminate(mock.Anything, first.PTYID).Return(nil).Once().NotBefore(firstEffect)
			pty.EXPECT().Terminate(mock.Anything, second.PTYID).Return(ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once().NotBefore(secondEffect)
			blockPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			firstTick := make(chan time.Time, 1)
			firstTimer := portsmocks.NewMockTimer(t)
			firstTimer.EXPECT().C().Return(firstTick).Maybe()
			secondTimer := portsmocks.NewMockTimer(t)
			secondTimer.EXPECT().C().Return(make(chan time.Time)).Maybe()
			secondTimer.EXPECT().Stop().Return(true).Once()
			clock := portsmocks.NewMockClock(t)
			initialTimer := clock.EXPECT().NewTimer(ports.RetryInitial).Return(firstTimer).Once()
			clock.EXPECT().NewTimer(ports.RetryInitial).Return(secondTimer).Once().NotBefore(initialTimer)
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, firstFailure, "initial outbox failure")
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.ErrCode != 0 || event.PersistenceErrCode != ports.StorageIO || event.RetryAfter != ports.RetryInitial {
				t.Fatalf("initial event=%+v", event)
			}
			firstTick <- time.Time{}
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady || event.ErrCode != 0 || event.PersistenceErrCode != "" || event.RetryAfter != 0 {
				t.Fatalf("successful head event=%+v", event)
			}
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeDegraded || event.ErrCode != ports.PTYUnavailable || event.PersistenceErrCode != "" || event.RetryAfter != ports.RetryInitial {
				t.Fatalf("new head event=%+v", event)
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

func TestDualRetryHealthSelection(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "outbox health masks reconcile retry until persistence clears", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			outboxAttempt := make(chan struct{})
			firstHead := store.EXPECT().Head().RunAndReturn(func() (domain.PTYIntent, bool, error) {
				close(outboxAttempt)
				return nil, false, ports.NewError(ports.StorageIO, nil)
			}).Once()
			store.EXPECT().Head().Return(nil, false, nil).Once().NotBefore(firstHead)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			firstEnsure := pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once()
			reconcileAttempt := make(chan struct{})
			secondEnsure := pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Run(func(context.Context, domain.ObjectID, domain.ObjectID, ports.PTYSize) { close(reconcileAttempt) }).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once().NotBefore(firstEnsure)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20, Size: defaultPTYSize()}, nil).Once().NotBefore(secondEnsure)
			blockPTYEvents(pty)
			firstBaseline := replayBaseline(t, 20, 0, nil)
			secondBaseline := replayBaseline(t, 20, 0, nil)
			firstBaselineCall := pty.EXPECT().Baseline(mock.Anything).Return(firstBaseline, nil).Once()
			pty.EXPECT().Baseline(mock.Anything).Return(secondBaseline, nil).Once().NotBefore(firstBaselineCall)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()

			firstReconcileTick := make(chan time.Time, 1)
			firstReconcileTimer := portsmocks.NewMockTimer(t)
			firstReconcileTimer.EXPECT().C().Return(firstReconcileTick).Maybe()
			outboxTick := make(chan time.Time, 1)
			outboxTimer := portsmocks.NewMockTimer(t)
			outboxTimer.EXPECT().C().Return(outboxTick).Maybe()
			secondReconcileTick := make(chan time.Time, 1)
			secondReconcileTimer := portsmocks.NewMockTimer(t)
			secondReconcileTimer.EXPECT().C().Return(secondReconcileTick).Maybe()
			clock := portsmocks.NewMockClock(t)
			firstTimerCall := clock.EXPECT().NewTimer(ports.RetryInitial).Return(firstReconcileTimer).Once()
			outboxTimerCall := clock.EXPECT().NewTimer(ports.RetryInitial).Return(outboxTimer).Once().NotBefore(firstTimerCall)
			clock.EXPECT().NewTimer(2 * ports.RetryInitial).Return(secondReconcileTimer).Once().NotBefore(outboxTimerCall)

			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForTestSignal(t, outboxAttempt, "initial outbox failure")
			first, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, first)
			assertRetryHealthEvent(t, receiveSessionEvent(t, first.Events()), ports.StorageIO, 0, ports.RetryInitial)

			firstReconcileTick <- time.Time{}
			waitForTestSignal(t, reconcileAttempt, "reconcile retry")
			second, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, second)
			assertRetryHealthEvent(t, receiveSessionEvent(t, second.Events()), ports.StorageIO, 0, ports.RetryInitial)
			assertNoSessionEvent(t, first.Events(), "reconcile timer overwrote active outbox health")

			outboxTick <- time.Time{}
			assertRetryHealthEvent(t, receiveSessionEvent(t, first.Events()), "", ports.PTYUnavailable, 2*ports.RetryInitial)
			secondReconcileTick <- time.Time{}
			ready := receiveSessionEvent(t, first.Events())
			if ready.Kind != ports.SessionEventRuntimeReady || ready.ErrCode != 0 || ready.PersistenceErrCode != "" || ready.RetryAfter != 0 {
				t.Fatalf("ready event=%+v", ready)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t) })
	}
}

func assertRetryHealthEvent(t *testing.T, event ports.SessionEvent, persistence ports.ErrorCode, runtime ports.RuntimeErrorCode, delay time.Duration) {
	t.Helper()
	if event.Kind != ports.SessionEventRuntimeDegraded || event.PersistenceErrCode != persistence || event.ErrCode != runtime || event.RetryAfter != delay {
		t.Fatalf("retry health event=%+v", event)
	}
}

func assertNoSessionEvent(t *testing.T, events <-chan ports.SessionEvent, message string) {
	t.Helper()
	select {
	case event := <-events:
		t.Fatalf("%s: %+v", message, event)
	default:
	}
}
