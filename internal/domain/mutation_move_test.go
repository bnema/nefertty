package domain

import (
	"reflect"
	"testing"
)

func TestReduceCloseLeafMatrix(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "non-focused close preserves focus and terminates captured PTY", check: func(t *testing.T) {
			snapshot := horizontalTripleSnapshot(t, 4, 3)
			command, err := NewCloseLeaf(6)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Reduce(snapshot, NewIDAllocator(11), VersionedCommand{ExpectedRevision: 4, Command: command})
			if err != nil {
				t.Fatal(err)
			}
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.focus != 3 || !reflect.DeepEqual(leafOrder(screen.root), []ObjectID{3, 9}) {
				t.Fatalf("focus/order = %d/%v", screen.focus, leafOrder(screen.root))
			}
			if screen.root.id != 5 || screen.root.split.second.id != 9 || got.Allocator.Next() != 11 {
				t.Fatalf("surviving IDs or allocator changed")
			}
			want := []PTYIntent{TerminatePTY{ID: IntentID{Revision: 5, Ordinal: 0}, LeafID: 6, PTYID: 7}}
			if !reflect.DeepEqual(got.Intents, want) {
				t.Fatalf("intents = %#v, want %#v", got.Intents, want)
			}
		}},
		{name: "focused middle prefers previous segment", check: func(t *testing.T) {
			got := reduceClose(t, horizontalTripleSnapshot(t, 0, 6), 6, 11)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.focus != 3 || screen.root.Ratio() != 5000 {
				t.Fatalf("focus/ratio = %d/%d", screen.focus, screen.root.Ratio())
			}
		}},
		{name: "mixed axis uses previous within maximal vertical component", check: func(t *testing.T) {
			root := mixedFourLeafRoot()
			root.split.ratio = 4200
			root.split.second.split.ratio = 6100
			snapshot := oneScreenSnapshot(t, root, 6)
			got := reduceClose(t, snapshot, 6, 14)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.focus != 9 || !reflect.DeepEqual(leafOrder(screen.root), []ObjectID{3, 9, 12}) {
				t.Fatalf("focus/order = %d/%v", screen.focus, leafOrder(screen.root))
			}
			if screen.root.Ratio() != 4200 || screen.root.split.second.Ratio() != 6100 {
				t.Fatalf("unaffected horizontal ratios = %d/%d", screen.root.Ratio(), screen.root.split.second.Ratio())
			}
		}},
		{name: "first chooses next and last chooses previous", check: func(t *testing.T) {
			cases := []struct {
				name        string
				leaf, focus ObjectID
			}{
				{name: "first", leaf: 3, focus: 6},
				{name: "last", leaf: 9, focus: 6},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					got := reduceClose(t, horizontalTripleSnapshot(t, 0, item.leaf), item.leaf, 11)
					if focus := got.Snapshot.monitors[0].screens[0].focus; focus != item.focus {
						t.Fatalf("focus = %d, want %d", focus, item.focus)
					}
				})
			}
		}},
		{name: "last leaf empties screen", check: func(t *testing.T) {
			got := reduceClose(t, oneLeafSnapshot(t, 0), 3, 5)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.root != nil || screen.focus.Valid() {
				t.Fatalf("screen = %#v, want empty", screen)
			}
		}},
		{name: "promoted different-axis component preserves manual ratio", check: func(t *testing.T) {
			promoted := NewSplitNode(8, AxisVertical, 3700, NewShellNode(6, 7), NewShellNode(9, 10))
			root := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), promoted)
			got := reduceClose(t, oneScreenSnapshot(t, root, 3), 3, 11)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.root.id != 8 || screen.root.Ratio() != 3700 {
				t.Fatalf("promoted root id/ratio = %d/%d, want 8/3700", screen.root.id, screen.root.Ratio())
			}
			if screen.focus != 6 || !reflect.DeepEqual(leafOrder(screen.root), []ObjectID{6, 9}) {
				t.Fatalf("focus/order = %d/%v", screen.focus, leafOrder(screen.root))
			}
		}},
		{name: "promoted same-axis component below different-axis grandparent is normalized", check: func(t *testing.T) {
			promoted := NewSplitNode(8, AxisHorizontal, 3700, NewShellNode(6, 7), NewShellNode(9, 10))
			dissolved := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), promoted)
			root := NewSplitNode(14, AxisVertical, 4100, NewShellNode(12, 13), dissolved)
			got := reduceClose(t, oneScreenSnapshot(t, root, 3), 3, 15)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.root.Ratio() != 4100 || screen.root.split.second.id != 8 || screen.root.split.second.Ratio() != 5000 {
				t.Fatalf("grandparent/promoted id/ratio = %d/%d/%d, want 4100/8/5000", screen.root.Ratio(), screen.root.split.second.id, screen.root.split.second.Ratio())
			}
		}},
		{name: "same-axis ancestor outside different-axis boundary preserves manual ratio", check: func(t *testing.T) {
			root := boundedDetachRoot()
			got := reduceClose(t, oneScreenSnapshot(t, root, 3), 3, 21)
			screen := got.Snapshot.monitors[0].screens[0]
			boundary := screen.root.split.second
			promoted := boundary.split.second
			if screen.root.Ratio() != 4300 || boundary.Ratio() != 4100 || promoted.Ratio() != 5000 {
				t.Fatalf("outer/boundary/promoted ratios = %d/%d/%d, want 4300/4100/5000", screen.root.Ratio(), boundary.Ratio(), promoted.Ratio())
			}
		}},
		{name: "promoted component merged with same-axis ancestor is normalized", check: func(t *testing.T) {
			promoted := NewSplitNode(8, AxisVertical, 3700, NewShellNode(6, 7), NewShellNode(9, 10))
			dissolved := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), promoted)
			root := NewSplitNode(14, AxisVertical, 4100, NewShellNode(12, 13), dissolved)
			got := reduceClose(t, oneScreenSnapshot(t, root, 3), 3, 15)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.root.Ratio() != 3333 || screen.root.split.second.Ratio() != 5000 {
				t.Fatalf("merged ratios = %d/%d, want 3333/5000", screen.root.Ratio(), screen.root.split.second.Ratio())
			}
			if screen.root.split.second.id != 8 || !reflect.DeepEqual(leafOrder(screen.root), []ObjectID{12, 6, 9}) {
				t.Fatalf("surviving promoted ID/order = %d/%v", screen.root.split.second.id, leafOrder(screen.root))
			}
		}},
		{name: "absent and split targets reject without mutation", check: func(t *testing.T) {
			cases := []struct {
				name string
				id   ObjectID
				code ReduceErrorCode
			}{
				{name: "absent", id: 99, code: ReduceNotFound},
				{name: "split", id: 5, code: ReduceNotLeaf},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					snapshot := horizontalPairSnapshot(t, 0, 5000)
					before := snapshotDigest(snapshot)
					command, err := NewCloseLeaf(item.id)
					if err != nil {
						t.Fatal(err)
					}
					_, err = Reduce(snapshot, NewIDAllocator(8), VersionedCommand{Command: command})
					requireReduceCode(t, err, item.code)
					requireInputsUnchanged(t, snapshot, before, NewIDAllocator(8), 8)
				})
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestReduceMoveSubtreeMatrix(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "relative leaf move allocates one split and preserves payload", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 6, 21, PlacementLeft, 23)
			source, destination := got.Snapshot.monitors[0].screens[0], got.Snapshot.monitors[0].screens[1]
			if got.Allocator.Next() != 24 || !reflect.DeepEqual(leafOrder(source.root), []ObjectID{3, 9}) || !reflect.DeepEqual(leafOrder(destination.root), []ObjectID{6, 21}) {
				t.Fatalf("allocator/orders = %d/%v/%v", got.Allocator.Next(), leafOrder(source.root), leafOrder(destination.root))
			}
			moved, ok := got.Snapshot.FindNode(6)
			if !ok || moved.PTY() != 7 || len(got.Intents) != 0 || source.focus != 3 || destination.focus != 6 {
				t.Fatalf("payload/intents/focus not preserved")
			}
		}},
		{name: "whole split moves relatively with stable subtree IDs", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 8, 21, PlacementRight, 23)
			source, target := got.Snapshot.monitors[0].screens[0], got.Snapshot.monitors[0].screens[1]
			if source.root.id != 3 || source.focus != 3 || target.root.id != 23 || target.root.split.second.id != 8 || target.focus != 6 {
				t.Fatalf("split subtree identity or focus changed")
			}
			if target.root.split.second.split.first.id != 6 || target.root.split.second.split.second.id != 9 || got.Allocator.Next() != 24 {
				t.Fatalf("split descendants or allocation changed")
			}
		}},
		{name: "whole split moves to empty screen without allocation", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, nil, 0)
			destination, err := NewEmptyScreenDestination(20)
			if err != nil {
				t.Fatal(err)
			}
			command, err := NewMoveSubtree(8, destination)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Reduce(snapshot, NewIDAllocator(23), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			source, target := got.Snapshot.monitors[0].screens[0], got.Snapshot.monitors[0].screens[1]
			if got.Allocator.Next() != 23 || source.root.id != 3 || source.focus != 3 || target.root.id != 8 || target.focus != 6 || len(got.Intents) != 0 {
				t.Fatalf("unexpected split empty-screen move")
			}
		}},
		{name: "intra-screen focus outside stays unchanged", check: func(t *testing.T) {
			got := reduceMoveRelative(t, oneScreenSnapshot(t, horizontalTripleRoot(), 3), 9, 3, PlacementLeft, 11)
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.focus != 3 || !reflect.DeepEqual(leafOrder(screen.root), []ObjectID{9, 3, 6}) {
				t.Fatalf("focus/order = %d/%v", screen.focus, leafOrder(screen.root))
			}
		}},
		{name: "intra-screen focus in moved source travels", check: func(t *testing.T) {
			got := reduceMoveRelative(t, oneScreenSnapshot(t, horizontalTripleRoot(), 9), 9, 3, PlacementLeft, 11)
			if focus := got.Snapshot.monitors[0].screens[0].focus; focus != 9 {
				t.Fatalf("focus = %d", focus)
			}
		}},
		{name: "inter-screen source focus uses previous for leaf and range", check: func(t *testing.T) {
			cases := []struct {
				name   string
				source ObjectID
			}{
				{name: "leaf", source: 6},
				{name: "split range", source: 8},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, NewShellNode(21, 22), 21)
					got := reduceMoveRelative(t, snapshot, item.source, 21, PlacementRight, 23)
					if focus := got.Snapshot.monitors[0].screens[0].focus; focus != 3 {
						t.Fatalf("source focus = %d, want 3", focus)
					}
				})
			}
		}},
		{name: "inter-screen focus outside source stays and destination chooses first moved leaf", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 9, 21, PlacementRight, 23)
			source, target := got.Snapshot.monitors[0].screens[0], got.Snapshot.monitors[0].screens[1]
			if source.focus != 6 || target.focus != 9 {
				t.Fatalf("source/destination focus = %d/%d", source.focus, target.focus)
			}
		}},
		{name: "mixed-axis source focus falls forward within component", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, mixedFourLeafRoot(), 6, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 6, 21, PlacementRight, 23)
			if focus := got.Snapshot.monitors[0].screens[0].focus; focus != 9 {
				t.Fatalf("source focus = %d, want 9", focus)
			}
		}},
		{name: "promoted different-axis source component preserves manual ratio", check: func(t *testing.T) {
			promoted := NewSplitNode(8, AxisVertical, 3700, NewShellNode(6, 7), NewShellNode(9, 10))
			root := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), promoted)
			snapshot := twoScreenSnapshot(t, root, 6, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 3, 21, PlacementRight, 23)
			source := got.Snapshot.monitors[0].screens[0]
			if source.root.id != 8 || source.root.Ratio() != 3700 {
				t.Fatalf("promoted source root id/ratio = %d/%d, want 8/3700", source.root.id, source.root.Ratio())
			}
			if source.focus != 6 || !reflect.DeepEqual(leafOrder(source.root), []ObjectID{6, 9}) {
				t.Fatalf("source focus/order = %d/%v", source.focus, leafOrder(source.root))
			}
		}},
		{name: "promoted same-axis source component below different-axis grandparent is normalized", check: func(t *testing.T) {
			promoted := NewSplitNode(8, AxisHorizontal, 3700, NewShellNode(6, 7), NewShellNode(9, 10))
			dissolved := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), promoted)
			root := NewSplitNode(14, AxisVertical, 4100, NewShellNode(12, 13), dissolved)
			snapshot := twoScreenSnapshot(t, root, 3, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 3, 21, PlacementRight, 23)
			source := got.Snapshot.monitors[0].screens[0]
			if source.root.Ratio() != 4100 || source.root.split.second.id != 8 || source.root.split.second.Ratio() != 5000 {
				t.Fatalf("source grandparent/promoted id/ratio = %d/%d/%d, want 4100/8/5000", source.root.Ratio(), source.root.split.second.id, source.root.split.second.Ratio())
			}
		}},
		{name: "same-axis source ancestor outside different-axis boundary preserves manual ratio", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, boundedDetachRoot(), 3, NewShellNode(21, 22), 21)
			got := reduceMoveRelative(t, snapshot, 3, 21, PlacementRight, 23)
			source := got.Snapshot.monitors[0].screens[0]
			boundary := source.root.split.second
			promoted := boundary.split.second
			if source.root.Ratio() != 4300 || boundary.Ratio() != 4100 || promoted.Ratio() != 5000 {
				t.Fatalf("source outer/boundary/promoted ratios = %d/%d/%d, want 4300/4100/5000", source.root.Ratio(), boundary.Ratio(), promoted.Ratio())
			}
		}},
		{name: "entire root leaves source empty and carries old focus", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 9, nil, 0)
			destination := mustEmptyScreenDestination(t, 20)
			command := mustMoveSubtree(t, 5, destination)
			got, err := Reduce(snapshot, NewIDAllocator(23), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			source, target := got.Snapshot.monitors[0].screens[0], got.Snapshot.monitors[0].screens[1]
			if source.root != nil || source.focus.Valid() || target.focus != 9 || target.root.id != 5 {
				t.Fatalf("root move focus/root incorrect")
			}
		}},
		{name: "invalid destinations precede allocation and preserve inputs", check: func(t *testing.T) {
			cases := []struct {
				name        string
				source      ObjectID
				destination func(*testing.T) MoveDestination
				code        ReduceErrorCode
			}{
				{name: "same target", source: 6, destination: func(t *testing.T) MoveDestination {
					return mustRelativeDestination(t, 6, PlacementRight)
				}, code: ReduceInvalidMove},
				{name: "descendant target", source: 8, destination: func(t *testing.T) MoveDestination {
					return mustRelativeDestination(t, 9, PlacementRight)
				}, code: ReduceInvalidMove},
				{name: "relative split target", source: 3, destination: func(t *testing.T) MoveDestination {
					return mustRelativeDestination(t, 8, PlacementRight)
				}, code: ReduceNotLeaf},
				{name: "nonempty empty-screen target", source: 3, destination: func(t *testing.T) MoveDestination {
					return mustEmptyScreenDestination(t, 20)
				}, code: ReduceScreenNotEmpty},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, NewShellNode(21, 22), 21)
					before := snapshotDigest(snapshot)
					command, err := NewMoveSubtree(item.source, item.destination(t))
					if err != nil {
						t.Fatal(err)
					}
					_, err = Reduce(snapshot, NewIDAllocator(0), VersionedCommand{Command: command})
					requireReduceCode(t, err, item.code)
					if !reflect.DeepEqual(snapshot, before) {
						t.Fatal("snapshot input changed")
					}
				})
			}
		}},
		{name: "relative allocation exhaustion is atomic", check: func(t *testing.T) {
			snapshot := twoScreenSnapshot(t, horizontalTripleRoot(), 6, NewShellNode(21, 22), 21)
			before := snapshotDigest(snapshot)
			destination := mustRelativeDestination(t, 21, PlacementRight)
			command := mustMoveSubtree(t, 6, destination)
			_, err := Reduce(snapshot, RestoreIDAllocator(0), VersionedCommand{Command: command})
			requireReduceCode(t, err, ReduceAllocationExhausted)
			if !reflect.DeepEqual(snapshot, before) {
				t.Fatal("snapshot input changed")
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func reduceClose(t *testing.T, snapshot *Snapshot, leaf ObjectID, next uint64) Reduction {
	t.Helper()
	command, err := NewCloseLeaf(leaf)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Reduce(snapshot, RestoreIDAllocator(next), VersionedCommand{ExpectedRevision: snapshot.Revision(), Command: command})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func reduceMoveRelative(t *testing.T, snapshot *Snapshot, source, target ObjectID, placement Placement, next uint64) Reduction {
	t.Helper()
	destination := mustRelativeDestination(t, target, placement)
	command := mustMoveSubtree(t, source, destination)
	got, err := Reduce(snapshot, RestoreIDAllocator(next), VersionedCommand{ExpectedRevision: snapshot.Revision(), Command: command})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func mustRelativeDestination(t *testing.T, target ObjectID, placement Placement) MoveDestination {
	t.Helper()
	destination, err := NewRelativeDestination(target, placement)
	if err != nil {
		t.Fatalf("NewRelativeDestination(%d, %d): %v", target, placement, err)
	}
	return destination
}

func mustEmptyScreenDestination(t *testing.T, screen ObjectID) MoveDestination {
	t.Helper()
	destination, err := NewEmptyScreenDestination(screen)
	if err != nil {
		t.Fatalf("NewEmptyScreenDestination(%d): %v", screen, err)
	}
	return destination
}

func mustMoveSubtree(t *testing.T, source ObjectID, destination MoveDestination) Command {
	t.Helper()
	command, err := NewMoveSubtree(source, destination)
	if err != nil {
		t.Fatalf("NewMoveSubtree(%d): %v", source, err)
	}
	return command
}

func horizontalTripleRoot() *LayoutNode {
	return NewSplitNode(5, AxisHorizontal, 3333, NewShellNode(3, 4), NewSplitNode(8, AxisHorizontal, 5000, NewShellNode(6, 7), NewShellNode(9, 10)))
}

func horizontalTripleSnapshot(t *testing.T, revision uint64, focus ObjectID) *Snapshot {
	t.Helper()
	return oneScreenSnapshotWithRevision(t, revision, horizontalTripleRoot(), focus)
}

func mixedFourLeafRoot() *LayoutNode {
	vertical := NewSplitNode(8, AxisVertical, 5000, NewShellNode(6, 7), NewShellNode(9, 10))
	return NewSplitNode(5, AxisHorizontal, 3333, NewShellNode(3, 4), NewSplitNode(11, AxisHorizontal, 5000, vertical, NewShellNode(12, 13)))
}

func boundedDetachRoot() *LayoutNode {
	promoted := NewSplitNode(8, AxisHorizontal, 3700, NewShellNode(6, 7), NewShellNode(9, 10))
	dissolved := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), promoted)
	boundary := NewSplitNode(14, AxisVertical, 4100, NewShellNode(12, 13), dissolved)
	return NewSplitNode(16, AxisHorizontal, 4300, NewShellNode(18, 19), boundary)
}

func oneScreenSnapshot(t *testing.T, root *LayoutNode, focus ObjectID) *Snapshot {
	t.Helper()
	return oneScreenSnapshotWithRevision(t, 0, root, focus)
}

func oneScreenSnapshotWithRevision(t *testing.T, revision uint64, root *LayoutNode, focus ObjectID) *Snapshot {
	t.Helper()
	return mustSnapshot(t, revision, []Monitor{NewMonitor(1, []Screen{NewScreen(2, root, focus)}, 2, nil)})
}

func twoScreenSnapshot(t *testing.T, source *LayoutNode, sourceFocus ObjectID, destination *LayoutNode, destinationFocus ObjectID) *Snapshot {
	t.Helper()
	screens := []Screen{NewScreen(2, source, sourceFocus), NewScreen(20, destination, destinationFocus)}
	return mustSnapshot(t, 0, []Monitor{NewMonitor(1, screens, 2, nil)})
}
