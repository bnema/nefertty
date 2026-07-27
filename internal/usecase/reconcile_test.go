package usecase

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestReconcilePTYs(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "ensures shell leaves by pty id at 80 by 24", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 90}, {LeafID: 20, PTYID: 30}})
			store, authority := runtimeAuthority(t, initial)
			startupComplete := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(startupComplete) }).Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			var mu sync.Mutex
			var order []domain.ObjectID
			first := pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(20), domain.ObjectID(30), defaultPTYSize()).
				Run(func(context.Context, domain.ObjectID, domain.ObjectID, ports.PTYSize) {
					mu.Lock()
					order = append(order, 30)
					mu.Unlock()
				}).Return(ports.PTYStatus{LeafID: 20, PTYID: 30, Size: defaultPTYSize()}, nil).Once()
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(90), defaultPTYSize()).
				Run(func(context.Context, domain.ObjectID, domain.ObjectID, ports.PTYSize) {
					mu.Lock()
					order = append(order, 90)
					mu.Unlock()
				}).Return(ports.PTYStatus{LeafID: 10, PTYID: 90, Size: defaultPTYSize()}, nil).Once().NotBefore(first)
			blockPTYEvents(pty)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			waitForRuntimeStartup(t, runtime, startupComplete)
			mu.Lock()
			got := append([]domain.ObjectID(nil), order...)
			mu.Unlock()
			if len(got) != 2 || got[0] != 30 || got[1] != 90 {
				t.Fatalf("ensure order=%v", got)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "spawn failure publishes current retry and resets after success", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			store.EXPECT().Head().Return(nil, false, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			first := pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once()
			secondAttempt := make(chan struct{})
			second := pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Run(func(context.Context, domain.ObjectID, domain.ObjectID, ports.PTYSize) { close(secondAttempt) }).
				Return(ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, nil)).Once().NotBefore(first)
			thirdAttempt := make(chan struct{})
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Run(func(context.Context, domain.ObjectID, domain.ObjectID, ports.PTYSize) { close(thirdAttempt) }).
				Return(ports.PTYStatus{LeafID: 10, PTYID: 20, Size: defaultPTYSize()}, nil).Once().NotBefore(second)
			blockPTYEvents(pty)
			firstBaseline := replayBaseline(t, 20, 0, nil)
			secondBaseline := replayBaseline(t, 20, 0, nil)
			baselineCall := pty.EXPECT().Baseline(mock.Anything).Return(firstBaseline, nil).Once()
			pty.EXPECT().Baseline(mock.Anything).Return(secondBaseline, nil).Once().NotBefore(baselineCall)
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			firstTick := make(chan time.Time, 1)
			firstTimer := portsmocks.NewMockTimer(t)
			firstTimer.EXPECT().C().Return(firstTick).Maybe()
			secondTick := make(chan time.Time, 1)
			secondTimer := portsmocks.NewMockTimer(t)
			secondTimer.EXPECT().C().Return(secondTick).Maybe()
			clock := portsmocks.NewMockClock(t)
			initialTimer := clock.EXPECT().NewTimer(ports.RetryInitial).Return(firstTimer).Once()
			clock.EXPECT().NewTimer(2 * ports.RetryInitial).Return(secondTimer).Once().NotBefore(initialTimer)
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, clock)
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionRuntime(t, runtime)
			firstSubscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, firstSubscription)
			initialEvent := receiveSessionEvent(t, firstSubscription.Events())
			if initialEvent.ErrCode != ports.PTYUnavailable || initialEvent.RetryAfter != ports.RetryInitial {
				t.Fatalf("initial event=%+v", initialEvent)
			}
			firstTick <- time.Time{}
			waitForTestSignal(t, secondAttempt, "second reconcile attempt")
			retryEvent := receiveSessionEvent(t, firstSubscription.Events())
			if retryEvent.Kind != ports.SessionEventRuntimeDegraded || retryEvent.ErrCode != ports.PTYUnavailable || retryEvent.RetryAfter != 2*ports.RetryInitial {
				t.Fatalf("retry event=%+v", retryEvent)
			}
			secondSubscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, secondSubscription)
			currentEvent := receiveSessionEvent(t, secondSubscription.Events())
			if currentEvent.Kind != ports.SessionEventRuntimeDegraded || currentEvent.ErrCode != ports.PTYUnavailable || currentEvent.RetryAfter != 2*ports.RetryInitial {
				t.Fatalf("current event=%+v", currentEvent)
			}
			secondTick <- time.Time{}
			waitForTestSignal(t, thirdAttempt, "third reconcile attempt")
			readyEvent := receiveSessionEvent(t, firstSubscription.Events())
			if readyEvent.Kind != ports.SessionEventRuntimeReady || readyEvent.ErrCode != 0 || readyEvent.RetryAfter != 0 {
				t.Fatalf("ready event=%+v", readyEvent)
			}
			if err := runtime.Close(runtimeTestContext(t)); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "ensure identity mismatch is fatal during construction", check: func(t *testing.T) {
			initial := persistedStateWithShells(t, []desiredPTY{{LeafID: 10, PTYID: 20}})
			store, authority := runtimeAuthority(t, initial)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{LeafID: 11, PTYID: 20}, nil).Once()
			pty.EXPECT().Close(mock.Anything).Return(nil).Once()
			runtime, err := NewSessionRuntime(runtimeTestContext(t), authority, pty, portsmocks.NewMockClock(t))
			if runtime != nil || ports.RuntimeCodeOf(err) != ports.RuntimeInvariant {
				t.Fatalf("runtime=%v err=%v code=%v", runtime, err, ports.RuntimeCodeOf(err))
			}
		}},
		{name: "degraded command prunes obsolete reconciliation without resurrection", check: func(t *testing.T) {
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
			store.EXPECT().Head().Return(nil, false, nil).Once().NotBefore(ack)
			store.EXPECT().Close().Return(nil).Once()
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().Ensure(mock.Anything, domain.ObjectID(10), domain.ObjectID(20), defaultPTYSize()).
				Return(ports.PTYStatus{}, errors.New("spawn failed")).Once()
			pty.EXPECT().Terminate(mock.Anything, domain.ObjectID(20)).Return(nil).Once()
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
			waitForRuntimeStartup(t, runtime, startupComplete)
			subscription, err := runtime.Subscribe(runtimeTestContext(t))
			if err != nil {
				t.Fatal(err)
			}
			cleanupSessionSubscription(t, subscription)
			if event := receiveSessionEvent(t, subscription.Events()); event.Kind != ports.SessionEventRuntimeDegraded {
				t.Fatalf("initial event=%+v", event)
			}
			command, err := domain.NewCloseLeaf(10)
			if err != nil {
				t.Fatal(err)
			}
			state, err := runtime.Apply(runtimeTestContext(t), domain.VersionedCommand{ExpectedRevision: 4, Command: command})
			if err != nil || state.Snapshot.Revision() != 5 || len(state.Snapshot.LeavesDepthFirst()) != 0 {
				t.Fatalf("state=%+v err=%v", state, err)
			}
			snapshotEvent := receiveSessionEvent(t, subscription.Events())
			readyEvent := receiveSessionEvent(t, subscription.Events())
			if snapshotEvent.Kind != ports.SessionEventSnapshotChanged || snapshotEvent.State.Snapshot.Revision() != 5 ||
				readyEvent.Kind != ports.SessionEventRuntimeReady || snapshotEvent.Sequence >= readyEvent.Sequence {
				t.Fatalf("events=%+v %+v", snapshotEvent, readyEvent)
			}
			health, err := runtime.State(runtimeTestContext(t))
			if err != nil || health != ports.RuntimeReady {
				t.Fatalf("health=%v err=%v", health, err)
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

func persistedStateWithShells(t *testing.T, shells []desiredPTY) ports.PersistedState {
	t.Helper()
	if len(shells) == 0 {
		return emptyPersistedState(t)
	}
	ratio, err := domain.NewSplitRatio(5000)
	if err != nil {
		t.Fatal(err)
	}
	root := domain.NewShellNode(shells[0].LeafID, shells[0].PTYID)
	for index := 1; index < len(shells); index++ {
		root = domain.NewSplitNode(domain.ObjectID(100+index), domain.AxisHorizontal, ratio, root,
			domain.NewShellNode(shells[index].LeafID, shells[index].PTYID))
	}
	snapshot, err := domain.NewSnapshot(4, []domain.Monitor{
		domain.NewMonitor(200, []domain.Screen{domain.NewScreen(201, root, shells[0].LeafID)}, 201, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: 300}
}

func runtimeAuthority(t *testing.T, initial ports.PersistedState) (*portsmocks.MockSessionStore, *SessionAuthority) {
	t.Helper()
	store := portsmocks.NewMockSessionStore(t)
	store.EXPECT().Load().Return(initial, nil).Once()
	authority, err := NewSessionAuthority(store)
	if err != nil {
		t.Fatal(err)
	}
	return store, authority
}

func blockPTYEvents(pty *portsmocks.MockPTYRuntime) {
	pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(ctx context.Context) (ports.PTYEvent, error) {
		if err := waitForSignal(ctx.Done()); err != nil {
			return ports.PTYEvent{}, err
		}
		return ports.PTYEvent{}, ctx.Err()
	}).Once()
}
