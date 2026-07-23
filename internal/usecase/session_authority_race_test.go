package usecase

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestSessionAuthorityConcurrent(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "operations are totally ordered without intermediate state", run: func(t *testing.T) {
			initial := emptyPersistedState(t)
			intent := domain.SpawnPTY{ID: domain.IntentID{Revision: 1}, LeafID: 1, PTYID: 2}
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(initial, nil).Once()

			commitEntered, releaseCommit := make(chan struct{}), make(chan struct{})
			store.EXPECT().Commit(mock.Anything).Run(func(ports.CommitRequest) {
				close(commitEntered)
				receiveTestResult(t, releaseCommit, "release commit")
			}).Return(nil).Once()

			headEntered, releaseHead := make(chan struct{}), make(chan struct{})
			store.EXPECT().Head().Run(func() {
				close(headEntered)
				receiveTestResult(t, releaseHead, "release head")
			}).Return(intent, true, nil).Once()

			ackEntered, releaseAck := make(chan struct{}), make(chan struct{})
			store.EXPECT().AckHead(intent.ID).Run(func(domain.IntentID) {
				close(ackEntered)
				receiveTestResult(t, releaseAck, "release acknowledgement")
			}).Return(nil).Once()
			store.EXPECT().Close().Return(nil).Once()

			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}

			applyDone := make(chan error, 1)
			go func() {
				_, applyErr := authority.Apply(domain.VersionedCommand{ExpectedRevision: 0, Command: domain.NewCreateMonitor()})
				applyDone <- applyErr
			}()
			receiveTestResult(t, commitEntered, "commit entry")
			type currentResult struct {
				state ports.PersistedState
				err   error
			}
			currentDone := make(chan currentResult, 1)
			go func() {
				state, currentErr := authority.Current()
				currentDone <- currentResult{state: state, err: currentErr}
			}()
			assertStillBlocked(t, currentDone)
			close(releaseCommit)
			if err := receiveTestResult(t, applyDone, "apply completion"); err != nil {
				t.Fatal(err)
			}
			current := receiveTestResult(t, currentDone, "current completion")
			if current.err != nil {
				t.Fatalf("current: %v", current.err)
			}
			if current.state.Snapshot.Revision() != 1 {
				t.Fatalf("current revision=%d", current.state.Snapshot.Revision())
			}

			headDone := make(chan error, 1)
			go func() {
				_, _, headErr := authority.Head()
				headDone <- headErr
			}()
			receiveTestResult(t, headEntered, "head entry")
			ackDone := make(chan error, 1)
			go func() { ackDone <- authority.AckHead(intent.ID) }()
			assertStillBlocked(t, ackDone)
			close(releaseHead)
			if err := receiveTestResult(t, headDone, "head completion"); err != nil {
				t.Fatal(err)
			}
			receiveTestResult(t, ackEntered, "acknowledgement entry")

			closeDone := make(chan error, 1)
			go func() { closeDone <- authority.Close() }()
			assertStillBlocked(t, closeDone)
			close(releaseAck)
			if err := receiveTestResult(t, ackDone, "acknowledgement completion"); err != nil {
				t.Fatal(err)
			}
			if err := receiveTestResult(t, closeDone, "close completion"); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

const concurrencyTestTimeout = 5 * time.Second

func receiveTestResult[T any](t *testing.T, result <-chan T, operation string) T {
	t.Helper()
	timer := time.NewTimer(concurrencyTestTimeout)
	defer timer.Stop()
	select {
	case value := <-result:
		return value
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", operation)
		var zero T
		return zero
	}
}

func assertStillBlocked[T any](t *testing.T, result <-chan T) {
	t.Helper()
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-result:
		t.Fatal("operation crossed authority ordering barrier")
	case <-timer.C:
	}
}
