package usecase

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestNewSessionAuthorityPreservesCleanupFailures(t *testing.T) {
	loadCause := errors.New("load cause")
	loadErr := ports.NewError(ports.StorageIO, loadCause)
	closeErr := errors.New("close cause")
	tests := []struct {
		name        string
		loaded      ports.PersistedState
		loadErr     error
		wantCode    ports.ErrorCode
		wantPrimary error
	}{
		{
			name:        "load failure preserves primary and cleanup",
			loadErr:     loadErr,
			wantCode:    ports.StorageIO,
			wantPrimary: loadErr,
		},
		{
			name:     "invalid loaded state preserves corruption and cleanup",
			loaded:   ports.PersistedState{AllocatorNext: 1},
			wantCode: ports.CorruptStore,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(tt.loaded, tt.loadErr).Once()
			store.EXPECT().Close().Return(closeErr).Once()

			authority, err := NewSessionAuthority(store)
			if authority != nil {
				t.Fatalf("authority=%v", authority)
			}
			if got := ports.CodeOf(err); got != tt.wantCode {
				t.Fatalf("code=%q want=%q err=%v", got, tt.wantCode, err)
			}
			if got, want := err.Error(), string(tt.wantCode); got != want {
				t.Fatalf("error=%q want=%q", got, want)
			}
			if !errors.Is(err, closeErr) {
				t.Fatalf("cleanup error is not inspectable: %v", err)
			}
			if tt.wantPrimary != nil && !errors.Is(err, tt.wantPrimary) {
				t.Fatalf("primary error is not inspectable: %v", err)
			}
			if tt.loadErr != nil && !errors.Is(err, loadCause) {
				t.Fatalf("primary cause is not inspectable: %v", err)
			}
			var persistenceErr *ports.PersistenceError
			if !errors.As(err, &persistenceErr) || persistenceErr.Code != tt.wantCode {
				t.Fatalf("persistence error=%v want code=%q", persistenceErr, tt.wantCode)
			}
		})
	}
}

func TestNewSessionAuthority(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "load failure closes owned store", check: func(t *testing.T) {
			store := portsmocks.NewMockSessionStore(t)
			loadErr := ports.NewError(ports.StorageIO, nil)
			store.EXPECT().Load().Return(ports.PersistedState{}, loadErr).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if authority != nil || !errors.Is(err, loadErr) {
				t.Fatalf("authority=%v err=%v", authority, err)
			}
		}},
		{name: "invalid loaded state closes owned store", check: func(t *testing.T) {
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(ports.PersistedState{AllocatorNext: 1}, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if authority != nil {
				t.Fatalf("authority=%v", authority)
			}
			requirePersistenceCode(t, err, ports.CorruptStore)
		}},
		{name: "load is deeply owned and current returns independent copies", check: func(t *testing.T) {
			loaded := treePersistedState(t, 2)
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(loaded, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			first, err := authority.Current()
			if err != nil {
				t.Fatal(err)
			}
			second, err := authority.Current()
			if err != nil {
				t.Fatal(err)
			}
			requirePersistedStateEqual(t, first, loaded)
			requirePersistedStateEqual(t, second, loaded)
			if first.Snapshot == loaded.Snapshot || second.Snapshot == first.Snapshot || first.Snapshot.Monitors()[0].Screens()[0].Root() == loaded.Snapshot.Monitors()[0].Screens()[0].Root() {
				t.Fatal("snapshot copy shares authoritative memory")
			}
			if err := authority.Close(); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "current copies a depth ten thousand tree", check: func(t *testing.T) {
			loaded := treePersistedState(t, 10_000)
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(loaded, nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			current, err := authority.Current()
			if err != nil {
				t.Fatal(err)
			}
			requirePersistedStateEqual(t, current, loaded)
			if current.Snapshot.Monitors()[0].Screens()[0].Root() == loaded.Snapshot.Monitors()[0].Screens()[0].Root() {
				t.Fatal("deep root was shared")
			}
			if err := authority.Close(); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t) })
	}
}

func TestSessionAuthorityApply(t *testing.T) {
	tests := []struct {
		name     string
		storeErr error
		poison   bool
	}{
		{name: "success publishes only after exact commit"},
		{name: "precommit limit remains active", storeErr: ports.NewError(ports.LimitExceeded, nil)},
		{name: "persisted conflict remains active", storeErr: ports.NewError(ports.PersistedConflict, nil)},
		{name: "ambiguous commit requires recovery", storeErr: ports.NewError(ports.StorageCommitUncertain, nil), poison: true},
		{name: "runtime corruption requires recovery", storeErr: ports.NewError(ports.CorruptStore, nil), poison: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initial := emptyPersistedState(t)
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(initial, nil).Once()
			var authority *SessionAuthority
			var committed *domain.Snapshot
			store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				committed = request.CandidateState.Snapshot
				return request.BaseRevision == 0 && request.BaseAllocatorNext == 1 &&
					request.CandidateState.Snapshot.Revision() == 1 && request.CandidateState.AllocatorNext == 3 &&
					len(request.Intents) == 0
			})).Run(func(ports.CommitRequest) {
				if authority.persisted.Snapshot.Revision() != 0 || authority.persisted.AllocatorNext != 1 {
					t.Fatal("candidate published before commit returned")
				}
			}).Return(tt.storeErr).Once()
			store.EXPECT().Close().Return(nil).Once()
			var err error
			authority, err = NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			result, applyErr := authority.Apply(domain.VersionedCommand{ExpectedRevision: 0, Command: domain.NewCreateMonitor()})
			if tt.storeErr == nil {
				if applyErr != nil {
					t.Fatal(applyErr)
				}
				if result.Snapshot.Revision() != 1 || result.AllocatorNext != 3 {
					t.Fatalf("result=%+v", result)
				}
				current, currentErr := authority.Current()
				if currentErr != nil {
					t.Fatal(currentErr)
				}
				if result.Snapshot == committed || current.Snapshot == committed || current.Snapshot == result.Snapshot {
					t.Fatal("commit, authority, and result snapshots are not independent")
				}
			} else if ports.CodeOf(applyErr) != ports.CodeOf(tt.storeErr) {
				t.Fatalf("apply error=%v, want=%v", applyErr, tt.storeErr)
			}
			if tt.poison {
				assertRecoveryOperations(t, authority)
			} else if tt.storeErr != nil {
				current, currentErr := authority.Current()
				if currentErr != nil {
					t.Fatal(currentErr)
				}
				requirePersistedStateEqual(t, current, initial)
			}
			if err := authority.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSessionAuthorityApplyIntents(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "reduce intents are committed in order", check: func(t *testing.T) {
			snapshot, err := domain.NewSnapshot(4, []domain.Monitor{
				domain.NewMonitor(1, []domain.Screen{domain.NewScreen(2, nil, 0)}, 2, nil),
			})
			if err != nil {
				t.Fatal(err)
			}
			initial := ports.PersistedState{Snapshot: snapshot, AllocatorNext: 3}
			command, err := domain.NewCreateLeaf(2)
			if err != nil {
				t.Fatal(err)
			}
			wantIntent := domain.SpawnPTY{
				ID: domain.IntentID{Revision: 5}, LeafID: 3, PTYID: 4,
			}
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(initial, nil).Once()
			store.EXPECT().Commit(mock.MatchedBy(func(request ports.CommitRequest) bool {
				return request.BaseRevision == 4 && request.BaseAllocatorNext == 3 &&
					request.CandidateState.Snapshot.Revision() == 5 && request.CandidateState.AllocatorNext == 5 &&
					len(request.Intents) == 1 && request.Intents[0] == wantIntent
			})).Return(nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			result, err := authority.Apply(domain.VersionedCommand{ExpectedRevision: 4, Command: command})
			if err != nil {
				t.Fatal(err)
			}
			if result.Snapshot.Revision() != 5 || result.AllocatorNext != 5 {
				t.Fatalf("result=%+v", result)
			}
			if err := authority.Close(); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestSessionAuthorityReducePrecedence(t *testing.T) {
	tests := []struct {
		name    string
		request domain.VersionedCommand
		code    domain.ReduceErrorCode
	}{
		{name: "stale revision precedes store", request: domain.VersionedCommand{ExpectedRevision: 9}, code: domain.ReduceStaleRevision},
		{name: "invalid command precedes store", request: domain.VersionedCommand{}, code: domain.ReduceInvalidCommand},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(emptyPersistedState(t), nil).Once()
			store.EXPECT().Close().Return(nil).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			_, err = authority.Apply(tt.request)
			requireReduceCode(t, err, tt.code)
			if err := authority.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSessionAuthorityOutboxAndLifecycle(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T, *portsmocks.MockSessionStore, *SessionAuthority)
	}{
		{name: "head delegates empty result", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			store.EXPECT().Head().Return(nil, false, nil).Once()
			intent, present, err := authority.Head()
			if err != nil || present || intent != nil {
				t.Fatalf("head=%#v present=%v err=%v", intent, present, err)
			}
		}},
		{name: "head returns concrete intent copy", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			want := domain.SpawnPTY{ID: domain.IntentID{Revision: 2, Ordinal: 3}, LeafID: 4, PTYID: 5}
			store.EXPECT().Head().Return(want, true, nil).Once()
			got, present, err := authority.Head()
			if err != nil || !present || got != want {
				t.Fatalf("head=%#v present=%v err=%v", got, present, err)
			}
		}},
		{name: "ack delegates exact id", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			id := domain.IntentID{Revision: 2, Ordinal: 3}
			store.EXPECT().AckHead(id).Return(nil).Once()
			if err := authority.AckHead(id); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "head corruption poisons", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			store.EXPECT().Head().Return(nil, false, ports.NewError(ports.CorruptStore, nil)).Once()
			_, _, err := authority.Head()
			requirePersistenceCode(t, err, ports.CorruptStore)
			assertRecoveryOperations(t, authority)
		}},
		{name: "ack uncertainty poisons", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			id := domain.IntentID{Revision: 1}
			store.EXPECT().AckHead(id).Return(ports.NewError(ports.StorageCommitUncertain, nil)).Once()
			requirePersistenceCode(t, authority.AckHead(id), ports.StorageCommitUncertain)
			assertRecoveryOperations(t, authority)
		}},
		{name: "ack precommit error remains active", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			id := domain.IntentID{}
			store.EXPECT().AckHead(id).Return(ports.NewError(ports.InvalidIntentID, nil)).Once()
			requirePersistenceCode(t, authority.AckHead(id), ports.InvalidIntentID)
			if _, err := authority.Current(); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "close is idempotent and closed has precedence", check: func(t *testing.T, store *portsmocks.MockSessionStore, authority *SessionAuthority) {
			closeErr := ports.NewError(ports.StorageIO, nil)
			store.EXPECT().Close().Run(func() {
				if authority.state != authorityClosed {
					t.Fatal("authority was not marked closed before store close")
				}
			}).Return(closeErr).Once()
			if err := authority.Close(); !errors.Is(err, closeErr) {
				t.Fatalf("close error=%v", err)
			}
			if err := authority.Close(); err != nil {
				t.Fatalf("second close=%v", err)
			}
			assertClosedOperations(t, authority)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(emptyPersistedState(t), nil).Once()
			authority, err := NewSessionAuthority(store)
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, store, authority)
			if tt.name != "close is idempotent and closed has precedence" {
				store.EXPECT().Close().Return(nil).Once()
				if err := authority.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func assertRecoveryOperations(t *testing.T, authority *SessionAuthority) {
	t.Helper()
	_, err := authority.Current()
	requirePersistenceCode(t, err, ports.RecoveryRequired)
	_, err = authority.Apply(domain.VersionedCommand{})
	requirePersistenceCode(t, err, ports.RecoveryRequired)
	_, _, err = authority.Head()
	requirePersistenceCode(t, err, ports.RecoveryRequired)
	err = authority.AckHead(domain.IntentID{})
	requirePersistenceCode(t, err, ports.RecoveryRequired)
}

func assertClosedOperations(t *testing.T, authority *SessionAuthority) {
	t.Helper()
	_, err := authority.Current()
	requirePersistenceCode(t, err, ports.Closed)
	_, err = authority.Apply(domain.VersionedCommand{})
	requirePersistenceCode(t, err, ports.Closed)
	_, _, err = authority.Head()
	requirePersistenceCode(t, err, ports.Closed)
	err = authority.AckHead(domain.IntentID{})
	requirePersistenceCode(t, err, ports.Closed)
}
