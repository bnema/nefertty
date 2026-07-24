package usecase

import (
	"errors"
	"reflect"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func emptyPersistedState(t *testing.T) ports.PersistedState {
	t.Helper()
	snapshot, err := domain.NewSnapshot(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: 1}
}

func treePersistedState(t *testing.T, depth int) ports.PersistedState {
	t.Helper()
	var next domain.ObjectID = 1
	leafID := next
	next++
	root := domain.NewShellNode(leafID, next)
	next++
	ratio, err := domain.NewSplitRatio(5000)
	if err != nil {
		t.Fatal(err)
	}
	for level := 1; level < depth; level++ {
		second := domain.NewShellNode(next, next+1)
		next += 2
		root = domain.NewSplitNode(next, domain.AxisHorizontal, ratio, root, second)
		next++
	}
	screenID := next
	next++
	monitorID := next
	next++
	snapshot, err := domain.NewSnapshot(7, []domain.Monitor{
		domain.NewMonitor(monitorID, []domain.Screen{domain.NewScreen(screenID, root, leafID)}, screenID, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: uint64(next)}
}

func requirePersistenceCode(t *testing.T, err error, want ports.ErrorCode) {
	t.Helper()
	if got := ports.CodeOf(err); got != want {
		t.Fatalf("error code = %q, want %q (err=%v)", got, want, err)
	}
}

func requirePersistedStateEqual(t *testing.T, got, want ports.PersistedState) {
	t.Helper()
	if got.AllocatorNext != want.AllocatorNext || !reflect.DeepEqual(got.Snapshot, want.Snapshot) {
		t.Fatalf("state = %#v, want %#v", got, want)
	}
}

func requireReduceCode(t *testing.T, err error, want domain.ReduceErrorCode) {
	t.Helper()
	var reduceErr *domain.ReduceError
	if !errors.As(err, &reduceErr) || reduceErr.Code != want {
		t.Fatalf("reduce error = %v, want %q", err, want)
	}
}
