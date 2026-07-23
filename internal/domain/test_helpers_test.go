package domain

import (
	"errors"
	"reflect"
	"testing"
)

func mustSnapshot(t *testing.T, revision uint64, monitors []Monitor) *Snapshot {
	t.Helper()
	snapshot, err := NewSnapshot(revision, monitors)
	if err != nil {
		t.Fatalf("NewSnapshot(): %v", err)
	}
	return snapshot
}

func snapshotDigest(snapshot *Snapshot) *Snapshot {
	if snapshot == nil {
		return nil
	}
	return cloneSnapshot(snapshot)
}

func requireReduceCode(t *testing.T, err error, code ReduceErrorCode) {
	t.Helper()
	var reduceErr *ReduceError
	if !errors.As(err, &reduceErr) || reduceErr.Code != code {
		t.Fatalf("error = %#v, want ReduceError code %q", err, code)
	}
}

func requireCanonicalReduction(t *testing.T, reduction Reduction) {
	t.Helper()
	if reduction.Snapshot == nil || len(Validate(reduction.Snapshot)) != 0 {
		t.Fatalf("reduction is not canonical: %#v", Validate(reduction.Snapshot))
	}
}

func requireInputsUnchanged(t *testing.T, snapshot *Snapshot, before *Snapshot, allocator IDAllocator, next uint64) {
	t.Helper()
	if !reflect.DeepEqual(snapshot, before) {
		t.Fatalf("snapshot input changed")
	}
	if allocator.Next() != next {
		t.Fatalf("allocator next = %d, want %d", allocator.Next(), next)
	}
}

type deepReducerIDs struct {
	deepLeaf, deepSibling, deepSplit, emptyScreen ObjectID
}

func deepReducerSnapshot(t *testing.T, depth int) (*Snapshot, deepReducerIDs, IDAllocator) {
	t.Helper()
	next := ObjectID(1)
	allocate := func() ObjectID {
		id := next
		next++
		return id
	}
	monitorID, sourceScreen := allocate(), allocate()
	ids := deepReducerIDs{deepLeaf: allocate()}
	root := NewShellNode(ids.deepLeaf, allocate())
	for level := 0; level < depth; level++ {
		sibling := NewShellNode(allocate(), allocate())
		splitID := allocate()
		if level == 0 {
			ids.deepSibling = sibling.id
			ids.deepSplit = splitID
		}
		root = NewSplitNode(splitID, AxisHorizontal, 5000, root, sibling)
	}
	ids.emptyScreen = allocate()
	monitors := []Monitor{NewMonitor(monitorID, []Screen{
		NewScreen(sourceScreen, root, ids.deepLeaf),
		NewScreen(ids.emptyScreen, nil, 0),
	}, sourceScreen, nil)}
	snapshot := mustSnapshot(t, 0, monitors)
	if got, ok := nodeDepth(snapshot.monitors[0].screens[0].root, ids.deepLeaf); !ok || got != depth {
		t.Fatalf("deep leaf depth = %d/%v, want %d/true", got, ok, depth)
	}
	return snapshot, ids, NewIDAllocator(uint64(next))
}

func nodeDepth(root *LayoutNode, target ObjectID) (int, bool) {
	type entry struct {
		node  *LayoutNode
		depth int
	}
	stack := []entry{{node: root}}
	for len(stack) > 0 {
		last := len(stack) - 1
		current := stack[last]
		stack = stack[:last]
		if current.node.id == target {
			return current.depth, true
		}
		if current.node.split != nil {
			stack = append(stack,
				entry{node: current.node.split.second, depth: current.depth + 1},
				entry{node: current.node.split.first, depth: current.depth + 1},
			)
		}
	}
	return 0, false
}

func requireUniqueCanonicalIDs(t *testing.T, snapshot *Snapshot) {
	t.Helper()
	seen := make(map[ObjectID]struct{})
	observe := func(id ObjectID) {
		if !id.Valid() {
			t.Fatalf("zero canonical ID")
		}
		if _, exists := seen[id]; exists {
			t.Fatalf("duplicate canonical ID %d", id)
		}
		seen[id] = struct{}{}
	}
	for monitorIndex := range snapshot.monitors {
		monitor := &snapshot.monitors[monitorIndex]
		observe(monitor.id)
		for screenIndex := range monitor.screens {
			screen := &monitor.screens[screenIndex]
			observe(screen.id)
			stack := []*LayoutNode{screen.root}
			for len(stack) > 0 {
				last := len(stack) - 1
				node := stack[last]
				stack = stack[:last]
				if node == nil {
					continue
				}
				observe(node.id)
				if node.shell != nil {
					observe(node.shell.pty)
				} else {
					stack = append(stack, node.split.second, node.split.first)
				}
			}
		}
	}
}
