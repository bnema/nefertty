package domain

import (
	"reflect"
	"testing"
)

func TestReduceTreeCommandMatrix(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "create leaf allocates leaf then PTY and emits spawn", check: func(t *testing.T) {
			snapshot := emptyTreeSnapshot(t, 7)
			command, err := NewCreateLeaf(2)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Reduce(snapshot, NewIDAllocator(3), VersionedCommand{ExpectedRevision: 7, Command: command})
			if err != nil {
				t.Fatal(err)
			}
			screen := got.Snapshot.monitors[0].screens[0]
			if screen.root.id != 3 || screen.root.PTY() != 4 || screen.focus != 3 || got.Allocator.Next() != 5 {
				t.Fatalf("create result = %#v, allocator next = %d", screen, got.Allocator.Next())
			}
			want := []PTYIntent{SpawnPTY{ID: IntentID{Revision: 8, Ordinal: 0}, LeafID: 3, PTYID: 4}}
			if !reflect.DeepEqual(got.Intents, want) {
				t.Fatalf("intents = %#v, want %#v", got.Intents, want)
			}
		}},
		{name: "create leaf rejects nonempty screen before allocation", check: func(t *testing.T) {
			snapshot := oneLeafSnapshot(t, 0)
			before := snapshotDigest(snapshot)
			command, err := NewCreateLeaf(2)
			if err != nil {
				t.Fatal(err)
			}
			_, err = Reduce(snapshot, NewIDAllocator(0), VersionedCommand{Command: command})
			requireReduceCode(t, err, ReduceScreenNotEmpty)
			requireInputsUnchanged(t, snapshot, before, NewIDAllocator(0), 0)
		}},
		{name: "four placements preserve side axis focus and isolated ratio", check: func(t *testing.T) {
			placements := []struct {
				name      string
				placement Placement
				axis      Axis
				order     []ObjectID
			}{
				{name: "left", placement: PlacementLeft, axis: AxisHorizontal, order: []ObjectID{6, 3}},
				{name: "right", placement: PlacementRight, axis: AxisHorizontal, order: []ObjectID{3, 6}},
				{name: "above", placement: PlacementAbove, axis: AxisVertical, order: []ObjectID{6, 3}},
				{name: "below", placement: PlacementBelow, axis: AxisVertical, order: []ObjectID{3, 6}},
			}
			for _, placement := range placements {
				t.Run(placement.name, func(t *testing.T) {
					command, err := NewSplitLeaf(3, placement.placement)
					if err != nil {
						t.Fatal(err)
					}
					got, err := Reduce(oneLeafSnapshot(t, 0), NewIDAllocator(5), VersionedCommand{Command: command})
					if err != nil {
						t.Fatal(err)
					}
					root := got.Snapshot.monitors[0].screens[0].root
					if root.id != 5 || root.Axis() != placement.axis || root.Ratio() != SplitRatio(5000) || got.Snapshot.monitors[0].screens[0].focus != 6 {
						t.Fatalf("unexpected split root/focus")
					}
					if order := leafOrder(root); !reflect.DeepEqual(order, placement.order) {
						t.Fatalf("order = %v, want %v", order, placement.order)
					}
					if firstLeafID(root) != placement.order[0] || lastLeafID(root) != placement.order[1] {
						t.Fatalf("first/last leaf do not match order")
					}
					wantIntent := SpawnPTY{ID: IntentID{Revision: 1, Ordinal: 0}, LeafID: 6, PTYID: 7}
					if len(got.Intents) != 1 || got.Intents[0] != wantIntent || got.Allocator.Next() != 8 {
						t.Fatalf("intent/allocator = %#v/%d", got.Intents, got.Allocator.Next())
					}
				})
			}
		}},
		{name: "split validates target before allocation", check: func(t *testing.T) {
			cases := []struct {
				name   string
				target ObjectID
				code   ReduceErrorCode
			}{
				{name: "absent", target: 99, code: ReduceNotFound},
				{name: "split", target: 5, code: ReduceNotLeaf},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					snapshot := horizontalPairSnapshot(t, 0, 5000)
					command, err := NewSplitLeaf(item.target, PlacementRight)
					if err != nil {
						t.Fatal(err)
					}
					_, err = Reduce(snapshot, NewIDAllocator(0), VersionedCommand{Command: command})
					requireReduceCode(t, err, item.code)
				})
			}
		}},
		{name: "resize is absolute and accepts no-op", check: func(t *testing.T) {
			cases := []struct {
				name  string
				ratio SplitRatio
			}{
				{name: "change", ratio: 4321},
				{name: "no-op", ratio: 5000},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					command, err := NewResizeSplit(5, item.ratio)
					if err != nil {
						t.Fatal(err)
					}
					got, err := Reduce(horizontalPairSnapshot(t, 2, 5000), NewIDAllocator(8), VersionedCommand{ExpectedRevision: 2, Command: command})
					if err != nil {
						t.Fatal(err)
					}
					if got.Snapshot.monitors[0].screens[0].root.Ratio() != item.ratio || got.Snapshot.Revision() != 3 || len(got.Intents) != 0 {
						t.Fatalf("resize result is incorrect")
					}
				})
			}
		}},
		{name: "resize reports leaf as not found", check: func(t *testing.T) {
			command, err := NewResizeSplit(3, 4000)
			if err != nil {
				t.Fatal(err)
			}
			_, err = Reduce(horizontalPairSnapshot(t, 0, 5000), NewIDAllocator(8), VersionedCommand{Command: command})
			requireReduceCode(t, err, ReduceNotFound)
		}},
		{name: "focus enforces screen ownership and leaf kind", check: func(t *testing.T) {
			other := NewMonitor(8, []Screen{NewScreen(9, NewShellNode(10, 11), 10)}, 9, nil)
			base := horizontalPairSnapshot(t, 0, 5000)
			base = mustSnapshot(t, 0, append(base.Monitors(), other))
			cases := []struct {
				name   string
				screen ObjectID
				leaf   ObjectID
				code   ReduceErrorCode
			}{
				{name: "other screen", screen: 2, leaf: 10, code: ReduceNotFound},
				{name: "split", screen: 2, leaf: 5, code: ReduceNotLeaf},
				{name: "absent screen", screen: 99, leaf: 3, code: ReduceNotFound},
			}
			for _, item := range cases {
				t.Run(item.name, func(t *testing.T) {
					command, err := NewSetFocusedLeaf(item.screen, item.leaf)
					if err != nil {
						t.Fatal(err)
					}
					_, err = Reduce(base, NewIDAllocator(12), VersionedCommand{Command: command})
					requireReduceCode(t, err, item.code)
				})
			}
		}},
		{name: "focus accepts current leaf", check: func(t *testing.T) {
			command, err := NewSetFocusedLeaf(2, 3)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Reduce(horizontalPairSnapshot(t, 4, 5000), NewIDAllocator(8), VersionedCommand{ExpectedRevision: 4, Command: command})
			if err != nil || got.Snapshot.Revision() != 5 || got.Snapshot.monitors[0].screens[0].focus != 3 {
				t.Fatalf("focus no-op failed: %v", err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestReduceSameAxisGroups(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "repeated directional splits flatten focus and equalize", check: func(t *testing.T) {
			sequences := []struct {
				name        string
				placement   Placement
				axis        Axis
				order       []ObjectID
				rootRatio   SplitRatio
				nestedFirst bool
			}{
				{name: "left", placement: PlacementLeft, axis: AxisHorizontal, order: []ObjectID{9, 6, 3}, rootRatio: 6667, nestedFirst: true},
				{name: "right", placement: PlacementRight, axis: AxisHorizontal, order: []ObjectID{3, 6, 9}, rootRatio: 3333},
				{name: "above", placement: PlacementAbove, axis: AxisVertical, order: []ObjectID{9, 6, 3}, rootRatio: 6667, nestedFirst: true},
				{name: "below", placement: PlacementBelow, axis: AxisVertical, order: []ObjectID{3, 6, 9}, rootRatio: 3333},
			}
			for _, sequence := range sequences {
				t.Run(sequence.name, func(t *testing.T) {
					first, err := NewSplitLeaf(3, sequence.placement)
					if err != nil {
						t.Fatal(err)
					}
					one, err := Reduce(oneLeafSnapshot(t, 0), NewIDAllocator(5), VersionedCommand{Command: first})
					if err != nil {
						t.Fatal(err)
					}
					if one.Snapshot.monitors[0].screens[0].focus != 6 {
						t.Fatalf("first split focus = %d, want 6", one.Snapshot.monitors[0].screens[0].focus)
					}
					second, err := NewSplitLeaf(6, sequence.placement)
					if err != nil {
						t.Fatal(err)
					}
					got, err := Reduce(one.Snapshot, one.Allocator, VersionedCommand{ExpectedRevision: 1, Command: second})
					if err != nil {
						t.Fatal(err)
					}
					root := got.Snapshot.monitors[0].screens[0].root
					if root.Axis() != sequence.axis {
						t.Fatalf("axis = %d, want %d", root.Axis(), sequence.axis)
					}
					if order := leafOrder(root); !reflect.DeepEqual(order, sequence.order) {
						t.Fatalf("order = %v, want %v", order, sequence.order)
					}
					nested := root.split.second
					if sequence.nestedFirst {
						nested = root.split.first
					}
					focus := got.Snapshot.monitors[0].screens[0].focus
					if root.Ratio() != sequence.rootRatio || nested.Ratio() != 5000 || focus != 9 {
						t.Fatalf("ratios/focus = %d/%d/%d, want %d/5000/9", root.Ratio(), nested.Ratio(), focus, sequence.rootRatio)
					}
				})
			}
		}},
		{name: "insertion before middle keeps requested flattened order", check: func(t *testing.T) {
			root := NewSplitNode(5, AxisHorizontal, 3333, NewShellNode(3, 4), NewSplitNode(8, AxisHorizontal, 5000, NewShellNode(6, 7), NewShellNode(9, 10)))
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, root, 6)}, 2, nil)})
			command, err := NewSplitLeaf(6, PlacementLeft)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Reduce(snapshot, NewIDAllocator(11), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			root = got.Snapshot.monitors[0].screens[0].root
			if order := leafOrder(root); !reflect.DeepEqual(order, []ObjectID{3, 12, 6, 9}) {
				t.Fatalf("order = %v", order)
			}
			if root.Ratio() != 2500 || root.split.second.Ratio() != 6667 || root.split.second.split.first.Ratio() != 5000 {
				t.Fatalf("ratios = %d/%d/%d", root.Ratio(), root.split.second.Ratio(), root.split.second.split.first.Ratio())
			}
		}},
		{name: "mixed-axis mutation preserves unaffected parent ratios", check: func(t *testing.T) {
			vertical := NewSplitNode(8, AxisVertical, 5000, NewShellNode(6, 7), NewShellNode(9, 10))
			root := NewSplitNode(5, AxisHorizontal, 4200, NewShellNode(3, 4), NewSplitNode(11, AxisHorizontal, 6100, vertical, NewShellNode(12, 13)))
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, root, 6)}, 2, nil)})
			command, err := NewSplitLeaf(6, PlacementBelow)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Reduce(snapshot, NewIDAllocator(14), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			root = got.Snapshot.monitors[0].screens[0].root
			if root.Ratio() != 4200 || root.split.second.Ratio() != 6100 {
				t.Fatalf("horizontal ratios changed to %d/%d", root.Ratio(), root.split.second.Ratio())
			}
			if root.split.second.split.first.Ratio() != 6667 || root.split.second.split.first.split.first.Ratio() != 5000 {
				t.Fatalf("vertical component was not equalized")
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestEqualizedRatio(t *testing.T) {
	tests := []struct {
		name         string
		first, total uint64
		want         SplitRatio
	}{
		{name: "half", first: 1, total: 2, want: 5000},
		{name: "third", first: 1, total: 3, want: 3333},
		{name: "two thirds", first: 2, total: 3, want: 6667},
		{name: "nearest even down", first: 1, total: 32, want: 312},
		{name: "nearest even up", first: 31, total: 32, want: 9688},
		{name: "lower clamp", first: 1, total: 20000, want: 1},
		{name: "upper clamp", first: 19999, total: 20000, want: 9999},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := equalizedRatio(tt.first, tt.total); got != tt.want {
				t.Fatalf("equalizedRatio(%d, %d) = %d, want %d", tt.first, tt.total, got, tt.want)
			}
		})
	}
}

func emptyTreeSnapshot(t *testing.T, revision uint64) *Snapshot {
	t.Helper()
	return mustSnapshot(t, revision, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil)})
}

func oneLeafSnapshot(t *testing.T, revision uint64) *Snapshot {
	t.Helper()
	return mustSnapshot(t, revision, []Monitor{NewMonitor(1, []Screen{NewScreen(2, NewShellNode(3, 4), 3)}, 2, nil)})
}

func horizontalPairSnapshot(t *testing.T, revision uint64, ratio SplitRatio) *Snapshot {
	t.Helper()
	root := NewSplitNode(5, AxisHorizontal, ratio, NewShellNode(3, 4), NewShellNode(6, 7))
	return mustSnapshot(t, revision, []Monitor{NewMonitor(1, []Screen{NewScreen(2, root, 3)}, 2, nil)})
}

func leafOrder(root *LayoutNode) []ObjectID {
	var ids []ObjectID
	stack := []*LayoutNode{root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node.IsShell() {
			ids = append(ids, node.id)
			continue
		}
		stack = append(stack, node.split.second, node.split.first)
	}
	return ids
}
