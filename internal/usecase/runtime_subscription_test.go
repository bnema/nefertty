package usecase

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestSessionSubscription(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "baseline barrier suppresses covered output and copies live bytes", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			events := streamPTYEvents(pty)
			firstBaseline := replayBaseline(t, 20, 5, nil)
			secondBaseline := replayBaseline(t, 20, 5, nil)
			firstCall := pty.EXPECT().Baseline(mock.Anything).Return(firstBaseline, nil).Once()
			pty.EXPECT().Baseline(mock.Anything).Return(secondBaseline, nil).Once().NotBefore(firstCall)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			first, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, first)
			firstReady := receiveSessionEvent(t, first.Events())
			second, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, second)
			secondReady := receiveSessionEvent(t, second.Events())
			if firstReady.Kind != ports.SessionEventRuntimeReady || secondReady.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("runtime events=%+v %+v", firstReady, secondReady)
			}
			if first.Barrier() != 0 || second.Barrier() != 1 {
				t.Fatalf("barriers=%d,%d", first.Barrier(), second.Barrier())
			}
			firstState := first.State()
			secondState := first.State()
			if firstState.Snapshot == secondState.Snapshot {
				t.Fatal("State returned a shared snapshot")
			}
			events <- ports.PTYEvent{Kind: ports.PTYEventOutput, Output: ports.PTYOutput{PTYID: 20, Offset: 0, Data: []byte("hello")}}
			events <- ports.PTYEvent{Kind: ports.PTYEventOutput, Output: ports.PTYOutput{PTYID: 20, Offset: 5, Data: []byte("world")}}
			firstEvent := receiveSessionEvent(t, first.Events())
			secondEvent := receiveSessionEvent(t, second.Events())
			if firstEvent.Sequence != 4 || secondEvent.Sequence != 4 || firstEvent.Output.Offset != 5 || string(firstEvent.Output.Data) != "world" {
				t.Fatalf("first=%+v second=%+v", firstEvent, secondEvent)
			}
			firstEvent.Output.Data[0] = 'X'
			if string(secondEvent.Output.Data) != "world" {
				t.Fatalf("subscriber output shared: %q", secondEvent.Output.Data)
			}
			if err := closeSessionSubscription(t, first); err != nil {
				t.Fatal(err)
			}
			if err := closeSessionSubscription(t, first); err != nil {
				t.Fatal(err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "close reports coordinator closure once after releasing its baseline", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			startupComplete := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			released := make(chan struct{})
			baseline := replayBaseline(t, 20, 0, released)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForRuntimeStartup(t, runtime, startupComplete)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			waitForTestSignal(t, released, "subscription baseline release")
			waitForClosedSessionEvents(t, subscription.Events())
			first := closeSessionSubscription(t, subscription)
			if ports.CodeOf(first) != ports.Closed {
				t.Fatalf("first Close err=%v, want closed", first)
			}
			if second := closeSessionSubscription(t, subscription); second != first {
				t.Fatalf("second Close err=%v, want stable %v", second, first)
			}
		}},
		{name: "baseline pin overflow rejects only the new subscription", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			events := streamPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			firstBaseline := pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Baseline(mock.Anything).Return(nil, ports.NewRuntimeError(ports.RuntimeOverflow, nil)).Once().NotBefore(firstBaseline)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			first, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, first)
			if event := receiveSessionEvent(t, first.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			second, err := runtime.Subscribe(runtimeTestContext(t))
			if second != nil || ports.RuntimeCodeOf(err) != ports.ClientBusy {
				t.Fatalf("second=%v err=%v", second, err)
			}
			events <- ports.PTYEvent{Kind: ports.PTYEventOutput, Output: ports.PTYOutput{PTYID: 20, Data: []byte("x")}}
			if event := receiveSessionEvent(t, first.Events()); event.Kind != ports.SessionEventPTYOutput || string(event.Output.Data) != "x" {
				t.Fatalf("existing subscriber event=%+v", event)
			}
			if _, err := runtime.Current(runtimeTestContext(t)); err != nil {
				t.Fatalf("runtime stopped after pin overflow: %v", err)
			}
		}},
		{name: "canceled accepted subscribe releases an eventual baseline pin", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			baselineCaptured := make(chan struct{})
			releaseBaseline := make(chan struct{})
			released := make(chan struct{})
			baseline := portsmocks.NewMockPTYBaseline(t)
			baseline.EXPECT().Replays().RunAndReturn(func() []ports.PTYReplay {
				close(baselineCaptured)
				if waitForSignal(releaseBaseline) != nil {
					return nil
				}
				return []ports.PTYReplay{{PTYID: 20}}
			}).Once()
			baseline.EXPECT().Release().Run(func() { close(released) }).Return().Once()
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			ctx, cancel := context.WithCancel(runtimeTestContext(t))
			result := make(chan error, 1)
			go func() {
				subscription, subscribeErr := runtime.Subscribe(ctx)
				if subscription != nil {
					subscribeErr = errors.New("Subscribe returned a subscription after cancellation")
				}
				result <- subscribeErr
			}()
			waitForTestSignal(t, baselineCaptured, "baseline capture")
			cancel()
			if err := receiveTestResult(t, result, "canceled subscribe result"); !errors.Is(err, context.Canceled) {
				t.Fatalf("Subscribe err=%v", err)
			}
			close(releaseBaseline)
			if _, err := runtime.Current(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-released:
			case <-time.After(time.Second):
				t.Fatal("canceled Subscribe retained its baseline pin")
			}
			if len(runtime.subscriptions) != 0 {
				t.Fatalf("subscriptions retained = %d, want 0", len(runtime.subscriptions))
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "subscriber overflow releases only that baseline", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			events := streamPTYEvents(pty)
			released := make(chan struct{})
			baseline := replayBaseline(t, 20, 0, released)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			for index := 0; index <= maxSubscriberEvents; index++ {
				events <- ports.PTYEvent{Kind: ports.PTYEventOutput, Output: ports.PTYOutput{
					PTYID: 20, Offset: uint64(index), Data: []byte{'x'},
				}}
			}
			select {
			case <-released:
			case <-time.After(5 * time.Second):
				t.Fatal("baseline was not released on overflow")
			}
			if _, err := runtime.Current(runtimeTestContext(t)); err != nil {
				t.Fatalf("runtime stopped after subscriber overflow: %v", err)
			}
			if err := closeSessionSubscription(t, subscription); err != nil {
				t.Fatal(err)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "snapshot event is atomic after the captured barrier", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			startupComplete := make(chan struct{})
			startupHead := store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			commit := store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 0 && request.CandidateState.Snapshot.Revision() == 1 && len(request.Intents) == 0
			})).Return(nil).Once().NotBefore(startupHead)
			store.EXPECT().Head().Return(nil, false, nil).Once().NotBefore(commit)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			waitForRuntimeStartup(t, runtime, startupComplete)
			if subscription.State().Snapshot.Revision() != 0 || subscription.Barrier() != 0 {
				t.Fatalf("baseline revision=%d barrier=%d", subscription.State().Snapshot.Revision(), subscription.Barrier())
			}
			applied, err := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 0, Command: domain.NewCreateMonitor()})
			if err != nil {
				t.Fatal(err)
			}
			event := receiveSessionEvent(t, subscription.Events())
			if event.Kind != ports.SessionEventSnapshotChanged || event.Sequence != 2 || event.State.Snapshot.Revision() != 1 {
				t.Fatalf("event=%+v", event)
			}
			current, err := runtime.Current(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if applied.Snapshot != event.State.Snapshot || current.Snapshot == event.State.Snapshot || current.Snapshot == applied.Snapshot {
				t.Fatal("snapshot event did not share the immutable response snapshot or shared authority storage")
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "stale apply returns conflict without publication or effects", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial event=%+v", event)
			}
			state, err := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 1, Command: domain.NewCreateMonitor()})
			var reduceErr *domain.ReduceError
			if !errors.As(err, &reduceErr) || reduceErr.Code != domain.ReduceStaleRevision {
				t.Fatalf("Apply err=%v", err)
			}
			if state.Snapshot != nil || state.AllocatorNext != 0 {
				t.Fatalf("Apply state=%+v, want zero", state)
			}
			select {
			case event := <-subscription.Events():
				t.Fatalf("stale Apply published event=%+v", event)
			default:
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "subscription observes current degraded state after its barrier", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			startupComplete := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once()
			blockPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			timer := portsmocks.NewMockTimer(t)
			timer.EXPECT().C().Return(make(chan time.Time)).Maybe()
			timer.EXPECT().Stop().Return(true).Once()
			clock := portsmocks.NewMockClock(t)
			clock.EXPECT().NewTimer(ports.RetryInitial).Return(timer).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			event := receiveSessionEvent(t, subscription.Events())
			if event.Sequence == 0 || event.Kind != ports.SessionEventRuntimeDegraded || event.Runtime != ports.RuntimeDegraded ||
				event.ErrCode != ports.PTYUnavailable || event.PersistenceErrCode != "" || event.RetryAfter != ports.RetryInitial || subscription.Barrier() != 1 {
				t.Fatalf("event=%+v barrier=%d", event, subscription.Barrier())
			}
			waitForRuntimeStartup(t, runtime, startupComplete)
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "large snapshot event shares immutable state across subscribers", check: func(t *testing.T) {
			shells := make([]desiredPTY, 256)
			for index := range shells {
				shells[index] = desiredPTY{LeafID: domain.ObjectID(1000 + index), PTYID: domain.ObjectID(2000 + index)}
			}
			initial := persistedStateWithDeepShells(t, shells)
			store, authority := runtimeAuthority(t, initial)
			store.EXPECT().Head().Return(nil, false, nil).Maybe()
			store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 4 && request.CandidateState.Snapshot.Revision() == 5
			})).Return(nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			for _, shell := range shells {
				pty.EXPECT().Ensure(mock.Anything, shell.LeafID, shell.PTYID, defaultPTYSize()).
					Return(ports.PTYStatus{LeafID: shell.LeafID, PTYID: shell.PTYID}, nil).Once()
			}
			blockPTYEvents(pty)
			firstBaseline := replayBaseline(t, 20, 0, nil)
			secondBaseline := replayBaseline(t, 20, 0, nil)
			firstCall := pty.EXPECT().Baseline(mock.Anything).Return(firstBaseline, nil).Once()
			pty.EXPECT().Baseline(mock.Anything).Return(secondBaseline, nil).Once().NotBefore(firstCall)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			first, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, first)
			second, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, second)
			receiveSessionEvent(t, first.Events())
			receiveSessionEvent(t, second.Events())
			command, err := domain.NewSetOutputBindingHint(4000, domain.NewOutputBindingHint(nil, "DP-1"))
			if err != nil {
				t.Fatal(err)
			}
			applied, err := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 4, Command: command})
			if err != nil {
				t.Fatal(err)
			}
			firstEvent := receiveSessionEvent(t, first.Events())
			secondEvent := receiveSessionEvent(t, second.Events())
			if firstEvent.State.Snapshot != applied.Snapshot || secondEvent.State.Snapshot != applied.Snapshot {
				t.Fatal("immutable snapshot was cloned instead of shared across subscribers")
			}
		}},
		{name: "queued snapshots remain ordered below capacity and retain baseline", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Maybe()
			firstCommit := store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 0 && request.CandidateState.Snapshot.Revision() == 1
			})).Return(nil).Once()
			store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 1 && request.CandidateState.Snapshot.Revision() == 2
			})).Return(nil).Once().NotBefore(firstCommit)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			released := make(chan struct{})
			baseline := replayBaseline(t, 20, 0, released)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			receiveSessionEvent(t, subscription.Events())
			if _, err := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 0, Command: domain.NewCreateMonitor()}); err != nil {
				t.Fatal(err)
			}
			if _, err := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 1, Command: domain.NewCreateMonitor()}); err != nil {
				t.Fatal(err)
			}
			first := receiveSessionEvent(t, subscription.Events())
			second := receiveSessionEvent(t, subscription.Events())
			if first.Kind != ports.SessionEventSnapshotChanged || first.State.Snapshot.Revision() != 1 ||
				second.Kind != ports.SessionEventSnapshotChanged || second.State.Snapshot.Revision() != 2 ||
				second.Sequence != first.Sequence+1 {
				t.Fatalf("queued events=%+v %+v", first, second)
			}
			select {
			case <-released:
				t.Fatal("below-capacity snapshots released the baseline")
			default:
			}
			if err := closeSessionSubscription(t, subscription); err != nil {
				t.Fatal(err)
			}
			waitForClosedSessionEvents(t, subscription.Events())
			waitForTestSignal(t, released, "subscription baseline release")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t) })
	}
}

func TestAcceptedSubscribeCancellationReclaimsCoordinatorOwnedBaseline(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "unreceived response leaves cleanup with coordinator", check: func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			blockPTYEvents(pty)
			replaysComplete := make(chan struct{})
			released := make(chan struct{})
			baseline := portsmocks.NewMockPTYBaseline(t)
			baseline.EXPECT().Replays().RunAndReturn(func() []ports.PTYReplay {
				close(replaysComplete)
				return []ports.PTYReplay{{PTYID: 20}}
			}).Once()
			baseline.EXPECT().Release().Run(func() { close(released) }).Return().Once()
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}

			ctx := newObservedCancelContext()
			response := make(chan runtimeResponse)
			accepted := make(chan struct{})
			go func() {
				runtime.requests <- runtimeRequest{kind: runtimeSubscribe, ctx: ctx, response: response}
				close(accepted)
			}()
			select {
			case <-accepted:
			case <-time.After(time.Second):
				t.Fatal("coordinator did not accept subscribe request")
			}
			select {
			case <-replaysComplete:
			case <-time.After(time.Second):
				t.Fatal("subscribe baseline replays did not complete")
			}
			select {
			case <-ctx.afterBaselineChecks:
			case <-time.After(time.Second):
				t.Fatal("subscribe did not complete baseline cancellation checks")
			}
			ctx.cancel()
			select {
			case <-released:
			case <-time.After(time.Second):
				t.Fatal("canceled accepted subscribe retained its baseline pin")
			}

			responsiveCtx, cancelResponsive := context.WithTimeout(runtimeTestContext(t), time.Second)
			defer cancelResponsive()
			if _, err := runtime.Current(responsiveCtx); err != nil {
				t.Fatalf("coordinator remained blocked after subscribe cancellation: %v", err)
			}
			cleanupSessionRuntime(t, runtime)
			if len(runtime.subscriptions) != 0 {
				t.Fatalf("subscriptions retained = %d, want 0", len(runtime.subscriptions))
			}
			if runtime.sequence != 1 {
				t.Fatalf("event sequence = %d, want registered subscription event", runtime.sequence)
			}
			select {
			case abandoned := <-response:
				t.Fatalf("canceled subscribe transferred response=%+v", abandoned)
			default:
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

func TestPTYExitHandling(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "exit is published before canonical close snapshot and stale terminate ack", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			startupComplete := make(chan struct{})
			startupHead := store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			terminate := domain.TerminatePTY{ID: domain.IntentID{Revision: 5}, LeafID: 10, PTYID: 20}
			commit := store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 4 && request.CandidateState.Snapshot.Revision() == 5 &&
					len(request.Intents) == 1 && request.Intents[0] == terminate
			})).Return(nil).Once().NotBefore(startupHead)
			head := store.EXPECT().Head().Return(terminate, true, nil).Once().NotBefore(commit)
			ack := store.EXPECT().AckHead(terminate.ID).Return(nil).Once().NotBefore(head)
			drained := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(drained) }).Return(nil, false, nil).Once().NotBefore(ack)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20}, nil).Once()
			events := streamPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			waitForRuntimeStartup(t, runtime, startupComplete)
			exit := ports.PTYExit{LeafID: 10, PTYID: 20, ExitCode: 7}
			events <- ports.PTYEvent{Kind: ports.PTYEventExit, Exit: exit}
			first := receiveSessionEvent(t, subscription.Events())
			second := receiveSessionEvent(t, subscription.Events())
			if first.Kind != ports.SessionEventPTYExited || first.Exit != exit || second.Kind != ports.SessionEventSnapshotChanged || second.State.Snapshot.Revision() != 5 || first.Sequence >= second.Sequence {
				t.Fatalf("events out of order: first=%+v second=%+v", first, second)
			}
			waitForTestSignal(t, drained, "exit outbox drain completion")
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "exit persistence failure requires recovery without alternate snapshot", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			startupComplete := make(chan struct{})
			startupHead := store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			store.EXPECT().Commit(mock.Anything).Return(ports.NewError(ports.StorageIO, nil)).Once().NotBefore(startupHead)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20}, nil).Once()
			events := streamPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			waitForRuntimeStartup(t, runtime, startupComplete)
			events <- ports.PTYEvent{Kind: ports.PTYEventExit, Exit: ports.PTYExit{LeafID: 10, PTYID: 20}}
			first := receiveSessionEvent(t, subscription.Events())
			if first.Kind != ports.SessionEventPTYExited {
				t.Fatalf("first event=%+v", first)
			}
			select {
			case <-runtime.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("runtime did not enter recovery")
			}
			if ports.RuntimeCodeOf(runtime.Err()) != ports.RuntimeRecoveryRequired {
				t.Fatalf("Err=%v", runtime.Err())
			}
			select {
			case second, open := <-subscription.Events():
				if open && second.Kind == ports.SessionEventSnapshotChanged {
					t.Fatalf("fabricated snapshot=%+v", second)
				}
			default:
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.check(t)
		})
	}
}

func TestFatalRuntimeHealthEvents(t *testing.T) {
	tests := []struct {
		name        string
		runtimeErr  error
		persistErr  error
		wantState   ports.RuntimeState
		wantErrCode ports.RuntimeErrorCode
		wantPersist ports.ErrorCode
	}{
		{name: "overflow remains degraded", runtimeErr: ports.NewRuntimeError(ports.RuntimeOverflow, nil), wantState: ports.RuntimeDegraded, wantErrCode: ports.RuntimeOverflow},
		{name: "invariant remains degraded", runtimeErr: ports.NewRuntimeError(ports.RuntimeInvariant, nil), wantState: ports.RuntimeDegraded, wantErrCode: ports.RuntimeInvariant},
		{name: "protocol violation remains degraded", runtimeErr: ports.NewRuntimeError(ports.ProtocolViolation, nil), wantState: ports.RuntimeDegraded, wantErrCode: ports.ProtocolViolation},
		{name: "runtime recovery requires recovery", runtimeErr: ports.NewRuntimeError(ports.RuntimeRecoveryRequired, nil), wantState: ports.RuntimeStateRecoveryRequired, wantErrCode: ports.RuntimeRecoveryRequired},
		{name: "uncertain persistence requires recovery", persistErr: ports.NewError(ports.StorageCommitUncertain, nil), wantState: ports.RuntimeStateRecoveryRequired, wantErrCode: ports.RuntimeRecoveryRequired, wantPersist: ports.StorageCommitUncertain},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, authority := runtimeAuthority(t, emptyPersistedState(t))
			startupComplete := make(chan struct{})
			startupHead := store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			if tt.persistErr != nil {
				store.EXPECT().Commit(mock.Anything).Return(tt.persistErr).Once().NotBefore(startupHead)
			}
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			fatal := make(chan struct{})
			if tt.runtimeErr != nil {
				pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
					select {
					case <-fatal:
						return ports.PTYEvent{}, tt.runtimeErr
					case <-ctx.Done():
						return ports.PTYEvent{}, ctx.Err()
					}
				}).Once()
			} else {
				blockPTYEvents(pty)
			}
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial event=%+v", event)
			}
			waitForRuntimeStartup(t, runtime, startupComplete)
			if tt.runtimeErr != nil {
				close(fatal)
			} else {
				_, err = runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 0, Command: domain.NewCreateMonitor()})
				if !errors.Is(err, tt.persistErr) {
					t.Fatalf("Apply err=%v", err)
				}
			}
			event := receiveSessionEvent(t, subscription.Events())
			if event.Kind != ports.SessionEventRuntimeDegraded || event.Runtime != tt.wantState || event.ErrCode != tt.wantErrCode || event.PersistenceErrCode != tt.wantPersist || event.RetryAfter != 0 {
				t.Fatalf("fatal event=%+v", event)
			}
			select {
			case <-runtime.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("runtime did not terminate")
			}
		})
	}
}

func TestSessionRuntimeConcurrentCommandAndExit(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "command commit and queued exit are delivered in order below capacity", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			startupComplete := make(chan struct{})
			startupHead := store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			commitEntered := make(chan struct{})
			releaseCommit := make(chan struct{})
			commandCommit := store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 4 && request.CandidateState.Snapshot.Revision() == 5 && len(request.Intents) == 0
			})).Run(func(ports.CommitRequest) {
				close(commitEntered)
				_ = waitForSignal(releaseCommit)
			}).Return(nil).Once().NotBefore(startupHead)
			terminate := domain.TerminatePTY{ID: domain.IntentID{Revision: 6}, LeafID: 10, PTYID: 20}
			var exitCommitted atomic.Bool
			store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 5 && request.CandidateState.Snapshot.Revision() == 6 &&
					len(request.Intents) == 1 && request.Intents[0] == terminate
			})).Run(func(ports.CommitRequest) { exitCommitted.Store(true) }).Return(nil).Once().NotBefore(commandCommit)
			var acknowledged atomic.Bool
			drained := make(chan struct{})
			var drainedOnce sync.Once
			store.EXPECT().Head().RunAndReturn(func() (domain.PTYIntent, bool, error) {
				if !exitCommitted.Load() {
					return nil, false, nil
				}
				if !acknowledged.Load() {
					return terminate, true, nil
				}
				drainedOnce.Do(func() { close(drained) })
				return nil, false, nil
			}).Maybe()
			ack := store.EXPECT().AckHead(terminate.ID).Run(func(domain.IntentID) { acknowledged.Store(true) }).Return(nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20}, nil).Once()
			events := streamPTYEvents(pty)
			baseline := replayBaseline(t, 20, 0, nil)
			pty.EXPECT().Baseline(mock.Anything).Return(baseline, nil).Once()
			effect := pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(nil).Once()
			ack.NotBefore(effect)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeReady {
				t.Fatalf("initial runtime event=%+v", event)
			}
			waitForRuntimeStartup(t, runtime, startupComplete)
			command, err := domain.NewSetOutputBindingHint(200, domain.NewOutputBindingHint(nil, "DP-1"))
			if err != nil {
				t.Fatal(err)
			}
			applyResult := make(chan error, 1)
			ctx := runtimeTestContext(t)
			go func() {
				_, applyErr := runtime.Apply(ctx, domain.VersionedCommand{ExpectedRevision: 4, Command: command})
				applyResult <- applyErr
			}()
			waitForTestSignal(t, commitEntered, "command commit entry")
			events <- ports.PTYEvent{Kind: ports.PTYEventExit, Exit: ports.PTYExit{LeafID: 10, PTYID: 20}}
			close(releaseCommit)
			if err := receiveTestResult(t, applyResult, "command apply result"); err != nil {
				t.Fatal(err)
			}
			waitForTestSignal(t, drained, "exit outbox drain completion")
			first := receiveSessionEvent(t, subscription.Events())
			second := receiveSessionEvent(t, subscription.Events())
			third := receiveSessionEvent(t, subscription.Events())
			if first.Kind != ports.SessionEventSnapshotChanged || first.State.Snapshot.Revision() != 5 ||
				second.Kind != ports.SessionEventPTYExited || second.Sequence != first.Sequence+1 ||
				third.Kind != ports.SessionEventSnapshotChanged || third.State.Snapshot.Revision() != 6 || third.Sequence != second.Sequence+1 {
				t.Fatalf("events=%+v %+v %+v", first, second, third)
			}
			current, err := runtime.Current(runtimeTestContext(t))
			if err != nil || current.Snapshot.Revision() != 6 {
				t.Fatalf("current revision=%d err=%v", current.Snapshot.Revision(), err)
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

func streamPTYEvents(pty *portsmocks.MockPTYRuntime) chan ports.PTYEvent {
	events := make(chan ports.PTYEvent)
	pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
		select {
		case event := <-events:
			return event, nil
		case <-ctx.Done():
			return ports.PTYEvent{}, ctx.Err()
		}
	}).Maybe()
	return events
}

func persistedStateWithDeepShells(t *testing.T, shells []desiredPTY) ports.PersistedState {
	t.Helper()
	ratio, err := domain.NewSplitRatio(5000)
	if err != nil {
		t.Fatal(err)
	}
	root := domain.NewShellNode(shells[0].LeafID, shells[0].PTYID)
	for index := 1; index < len(shells); index++ {
		root = domain.NewSplitNode(domain.ObjectID(3000+index), domain.AxisHorizontal, ratio, root,
			domain.NewShellNode(shells[index].LeafID, shells[index].PTYID))
	}
	snapshot, err := domain.NewSnapshot(4, []domain.Monitor{
		domain.NewMonitor(4000, []domain.Screen{domain.NewScreen(4001, root, shells[0].LeafID)}, 4001, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: 5000}
}

func replayBaseline(t *testing.T, ptyID domain.ObjectID, next uint64, released chan struct{}) *portsmocks.MockPTYBaseline {
	t.Helper()
	baseline := portsmocks.NewMockPTYBaseline(t)
	baseline.EXPECT().Replays().Return([]ports.PTYReplay{{PTYID: ptyID, NextOffset: next}}).Once()
	release := baseline.EXPECT().Release()
	if released != nil {
		release.Run(func() { close(released) })
	}
	release.Return().Once()
	return baseline
}

func receiveSessionEvent(t *testing.T, events <-chan ports.SessionEvent) ports.SessionEvent {
	t.Helper()
	select {
	case event, open := <-events:
		if !open {
			t.Fatal("event channel closed")
		}
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for session event")
		return ports.SessionEvent{}
	}
}

type observedCancelContext struct {
	context.Context
	done                chan struct{}
	afterBaselineChecks chan struct{}
	canceled            atomic.Bool
	errChecks           atomic.Uint32
	cancelOnce          sync.Once
	checksOnce          sync.Once
}

func newObservedCancelContext() *observedCancelContext {
	return &observedCancelContext{
		Context:             context.Background(),
		done:                make(chan struct{}),
		afterBaselineChecks: make(chan struct{}),
	}
}

func (c *observedCancelContext) Done() <-chan struct{} { return c.done }

func (c *observedCancelContext) Err() error {
	canceled := c.canceled.Load()
	if c.errChecks.Add(1) == 2 {
		c.checksOnce.Do(func() { close(c.afterBaselineChecks) })
	}
	if canceled {
		return context.Canceled
	}
	return nil
}

func (c *observedCancelContext) cancel() {
	c.canceled.Store(true)
	c.cancelOnce.Do(func() { close(c.done) })
}
