package domain

import (
	"errors"
	"reflect"
	"testing"
)

const reducerPropertyDepth = 10_000

func TestReduceDeepTreeOperations(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "split at depth 10000", check: checkDeepSplit},
		{name: "resize at depth 10000", check: checkDeepResize},
		{name: "close at depth 10000", check: checkDeepClose},
		{name: "move at depth 10000", check: checkDeepMove},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestReduceDeterministicSequences(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "complete lifecycle and tree sequence", check: checkDeterministicSequence},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestReductionIndependence(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "snapshot graph is independent in both directions", check: checkSnapshotIndependence},
		{name: "intent slices are independent", check: checkIntentIndependence},
		{name: "validation errors are independent", check: checkValidationIndependence},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestReduceIntentIdentity(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "spawn identity is stable", check: checkSpawnIdentity},
		{name: "close retains leaf and PTY identity", check: checkTerminateIdentity},
		{name: "move and rejection publish no identity", check: checkNoIntentIdentity},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func checkDeepSplit(t *testing.T) {
	snapshot, ids, allocator := deepReducerSnapshot(t, reducerPropertyDepth)
	command, err := NewSplitLeaf(ids.deepLeaf, PlacementRight)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Reduce(snapshot, allocator, VersionedCommand{Command: command})
	requireDeepReduction(t, got, err, snapshot.Revision()+1)
	order := leafOrder(got.Snapshot.monitors[0].screens[0].root)
	if len(order) != reducerPropertyDepth+2 || order[0] != ids.deepLeaf || order[1] != ObjectID(allocator.Next()+1) {
		t.Fatalf("split order prefix/length = %v/%d", order[:2], len(order))
	}
}

func checkDeepResize(t *testing.T) {
	snapshot, ids, allocator := deepReducerSnapshot(t, reducerPropertyDepth)
	command, err := NewResizeSplit(ids.deepSplit, 4321)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Reduce(snapshot, allocator, VersionedCommand{Command: command})
	requireDeepReduction(t, got, err, snapshot.Revision()+1)
	node, ok := got.Snapshot.FindNode(ids.deepSplit)
	if !ok || node.Ratio() != 4321 || leafOrder(got.Snapshot.monitors[0].screens[0].root)[0] != ids.deepLeaf {
		t.Fatal("deep resize changed identity, order, or wrong ratio")
	}
}

func checkDeepClose(t *testing.T) {
	snapshot, ids, allocator := deepReducerSnapshot(t, reducerPropertyDepth)
	command, err := NewCloseLeaf(ids.deepLeaf)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Reduce(snapshot, allocator, VersionedCommand{Command: command})
	requireDeepReduction(t, got, err, snapshot.Revision()+1)
	order := leafOrder(got.Snapshot.monitors[0].screens[0].root)
	if len(order) != reducerPropertyDepth || order[0] != ids.deepSibling || got.Snapshot.monitors[0].screens[0].focus != ids.deepSibling {
		t.Fatalf("close order/focus = %d/%d, want %d/%d", len(order), got.Snapshot.monitors[0].screens[0].focus, reducerPropertyDepth, ids.deepSibling)
	}
}

func checkDeepMove(t *testing.T) {
	snapshot, ids, allocator := deepReducerSnapshot(t, reducerPropertyDepth)
	destination, err := NewEmptyScreenDestination(ids.emptyScreen)
	if err != nil {
		t.Fatal(err)
	}
	command, err := NewMoveSubtree(ids.deepLeaf, destination)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Reduce(snapshot, allocator, VersionedCommand{Command: command})
	requireDeepReduction(t, got, err, snapshot.Revision()+1)
	source, target := got.Snapshot.monitors[0].screens[0], got.Snapshot.monitors[0].screens[1]
	if leafOrder(source.root)[0] != ids.deepSibling || target.root.id != ids.deepLeaf || target.focus != ids.deepLeaf || len(got.Intents) != 0 {
		t.Fatal("deep move changed order, focus, identity, or emitted an intent")
	}
}

func checkDeterministicSequence(t *testing.T) {
	snapshot := mustSnapshot(t, 0, nil)
	allocator := NewIDAllocator(1)
	hint := NewOutputBindingHint(NewOutputFingerprint("vendor", "model", "serial"), "connector")
	steps := []struct {
		name        string
		command     func(*testing.T) Command
		order       []ObjectID
		focus       ObjectID
		wantIntents []PTYIntent
	}{
		{name: "create monitor", command: func(*testing.T) Command { return NewCreateMonitor() }},
		{name: "create leaf", command: func(t *testing.T) Command { return mustCreateLeaf(t, 2) }, order: []ObjectID{3}, focus: 3, wantIntents: []PTYIntent{SpawnPTY{ID: IntentID{Revision: 2}, LeafID: 3, PTYID: 4}}},
		{name: "split right", command: func(t *testing.T) Command { return mustSplitLeaf(t, 3, PlacementRight) }, order: []ObjectID{3, 6}, focus: 6, wantIntents: []PTYIntent{SpawnPTY{ID: IntentID{Revision: 3}, LeafID: 6, PTYID: 7}}},
		{name: "create screen", command: func(t *testing.T) Command { return mustCreateScreen(t, 1) }, order: []ObjectID{3, 6}, focus: 6},
		{name: "move to empty", command: func(t *testing.T) Command { return mustMoveSubtree(t, 6, mustEmptyScreenDestination(t, 8)) }, order: []ObjectID{3}, focus: 3},
		{name: "move relative return", command: func(t *testing.T) Command {
			return mustMoveSubtree(t, 6, mustRelativeDestination(t, 3, PlacementRight))
		}, order: []ObjectID{3, 6}, focus: 6},
		{name: "resize", command: func(t *testing.T) Command { return mustResizeSplit(t, 9, 4000) }, order: []ObjectID{3, 6}, focus: 6},
		{name: "set focus", command: func(t *testing.T) Command { return mustSetFocusedLeaf(t, 2, 3) }, order: []ObjectID{3, 6}, focus: 3},
		{name: "close", command: func(t *testing.T) Command { return mustCloseLeaf(t, 6) }, order: []ObjectID{3}, focus: 3, wantIntents: []PTYIntent{TerminatePTY{ID: IntentID{Revision: 9}, LeafID: 6, PTYID: 7}}},
		{name: "remove screen", command: func(t *testing.T) Command { return mustRemoveScreen(t, 8) }, order: []ObjectID{3}, focus: 3},
		{name: "set binding hint", command: func(t *testing.T) Command { return mustSetBindingHint(t, 1, hint) }, order: []ObjectID{3}, focus: 3},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			command := step.command(t)
			request := VersionedCommand{ExpectedRevision: snapshot.Revision(), Command: command}
			first, firstErr := Reduce(snapshot, allocator, request)
			second, secondErr := Reduce(snapshot, allocator, request)
			if !reflect.DeepEqual(first, second) || !reflect.DeepEqual(firstErr, secondErr) {
				t.Fatalf("same inputs differ: first=%#v/%v second=%#v/%v", first, firstErr, second, secondErr)
			}
			if firstErr != nil {
				t.Fatal(firstErr)
			}
			if first.Snapshot.Revision() != snapshot.Revision()+1 || len(Validate(first.Snapshot)) != 0 {
				t.Fatalf("revision/validation = %d/%v", first.Snapshot.Revision(), Validate(first.Snapshot))
			}
			requireUniqueCanonicalIDs(t, first.Snapshot)
			if first.Allocator.Next() != 0 && first.Allocator.Next() < allocator.Next() {
				t.Fatalf("allocator regressed from %d to %d", allocator.Next(), first.Allocator.Next())
			}
			if !allocatorConsistent(first.Snapshot, first.Allocator) {
				t.Fatalf("allocator %d is inconsistent", first.Allocator.Next())
			}
			if !reflect.DeepEqual(first.Intents, step.wantIntents) {
				t.Fatalf("intents = %#v, want %#v", first.Intents, step.wantIntents)
			}
			if len(step.order) != 0 {
				screen := first.Snapshot.monitors[0].screens[0]
				if !reflect.DeepEqual(leafOrder(screen.root), step.order) || screen.focus != step.focus {
					t.Fatalf("order/focus = %v/%d, want %v/%d", leafOrder(screen.root), screen.focus, step.order, step.focus)
				}
			}
			snapshot, allocator = first.Snapshot, first.Allocator
		})
	}
}

func checkSnapshotIndependence(t *testing.T) {
	input := horizontalPairSnapshot(t, 0, 5000)
	before := snapshotDigest(input)
	command := mustResizeSplit(t, 5, 4321)
	got, err := Reduce(input, NewIDAllocator(8), VersionedCommand{Command: command})
	if err != nil {
		t.Fatal(err)
	}
	got.Snapshot.monitors[0].screens[0].root.split.first.shell.pty = 99
	got.Snapshot.monitors[0].outputBindingHint = NewOutputBindingHint(NewOutputFingerprint("a", "b", "c"), "d")
	if !reflect.DeepEqual(input, before) {
		t.Fatal("mutating candidate changed input")
	}
	candidate := snapshotDigest(got.Snapshot)
	input.monitors[0].screens[0].root.split.second.shell.pty = 100
	input.monitors[0].outputBindingHint = NewOutputBindingHint(NewOutputFingerprint("e", "f", "g"), "h")
	if !reflect.DeepEqual(got.Snapshot, candidate) {
		t.Fatal("mutating input changed candidate")
	}
}

func checkIntentIndependence(t *testing.T) {
	command := mustCreateLeaf(t, 2)
	input := emptyTreeSnapshot(t, 0)
	first, err := Reduce(input, NewIDAllocator(3), VersionedCommand{Command: command})
	if err != nil {
		t.Fatal(err)
	}
	second, err := Reduce(input, NewIDAllocator(3), VersionedCommand{Command: command})
	if err != nil {
		t.Fatal(err)
	}
	first.Intents[0] = TerminatePTY{}
	if reflect.DeepEqual(first.Intents, second.Intents) || !reflect.DeepEqual(second.Intents, []PTYIntent{SpawnPTY{ID: IntentID{Revision: 1}, LeafID: 3, PTYID: 4}}) {
		t.Fatal("intent results share mutable slice state")
	}
}

func checkValidationIndependence(t *testing.T) {
	invalid := &Snapshot{monitors: []Monitor{{id: 1, screens: []Screen{{id: 2, root: NewShellNode(0, 4), focus: 0}}, activeScreen: 2}}}
	_, firstErr := Reduce(invalid, NewIDAllocator(5), VersionedCommand{})
	_, secondErr := Reduce(invalid, NewIDAllocator(5), VersionedCommand{})
	var first, second *ReduceError
	if !errors.As(firstErr, &first) || !errors.As(secondErr, &second) || len(first.Validation) == 0 {
		t.Fatalf("validation errors = %#v/%#v", firstErr, secondErr)
	}
	originalSecond := append([]ValidationError(nil), second.Validation...)
	first.Validation[0].Code = "mutated"
	invalid.monitors[0].screens[0].root.id = 99
	if !reflect.DeepEqual(second.Validation, originalSecond) {
		t.Fatal("validation error slices share mutable state")
	}

	source := []ValidationError{{Code: ValidationZeroID, Node: 3}}
	owned := reduceError(ReduceValidationFailed, func(err *ReduceError) { err.Validation = source })
	owned.Validation[0].Node = 4
	if source[0].Node != 3 {
		t.Fatal("mutating ReduceError.Validation changed its source")
	}
	owned.Validation[0].Node = 3
	source[0].Node = 5
	if owned.Validation[0].Node != 3 {
		t.Fatal("mutating validation source changed ReduceError.Validation")
	}
}

func checkSpawnIdentity(t *testing.T) {
	command := mustCreateLeaf(t, 2)
	input := emptyTreeSnapshot(t, 4)
	first, err := Reduce(input, NewIDAllocator(3), VersionedCommand{ExpectedRevision: 4, Command: command})
	if err != nil {
		t.Fatal(err)
	}
	second, err := Reduce(input, NewIDAllocator(3), VersionedCommand{ExpectedRevision: 4, Command: command})
	if err != nil {
		t.Fatal(err)
	}
	want := SpawnPTY{ID: IntentID{Revision: 5, Ordinal: 0}, LeafID: 3, PTYID: 4}
	if len(first.Intents) != 1 || first.Intents[0] != want || !reflect.DeepEqual(first.Intents, second.Intents) {
		t.Fatalf("spawn identities = %#v/%#v", first.Intents, second.Intents)
	}
}

func checkTerminateIdentity(t *testing.T) {
	command := mustCloseLeaf(t, 3)
	got, err := Reduce(oneLeafSnapshot(t, 8), NewIDAllocator(5), VersionedCommand{ExpectedRevision: 8, Command: command})
	if err != nil {
		t.Fatal(err)
	}
	want := TerminatePTY{ID: IntentID{Revision: 9, Ordinal: 0}, LeafID: 3, PTYID: 4}
	if len(got.Intents) != 1 || got.Intents[0] != want {
		t.Fatalf("terminate intent = %#v, want %#v", got.Intents, want)
	}
}

func checkNoIntentIdentity(t *testing.T) {
	moveInput := twoScreenSnapshot(t, NewShellNode(3, 4), 3, nil, 0)
	move := mustMoveSubtree(t, 3, mustEmptyScreenDestination(t, 20))
	got, err := Reduce(moveInput, NewIDAllocator(21), VersionedCommand{Command: move})
	if err != nil || len(got.Intents) != 0 {
		t.Fatalf("move result = %#v/%v", got.Intents, err)
	}
	_, err = Reduce(moveInput, NewIDAllocator(21), VersionedCommand{ExpectedRevision: 1, Command: move})
	if err == nil {
		t.Fatal("rejected reduction unexpectedly succeeded")
	}
}

func requireDeepReduction(t *testing.T, got Reduction, err error, revision uint64) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if got.Snapshot.Revision() != revision || len(Validate(got.Snapshot)) != 0 {
		t.Fatalf("revision/validation = %d/%v", got.Snapshot.Revision(), Validate(got.Snapshot))
	}
	requireUniqueCanonicalIDs(t, got.Snapshot)
	if !allocatorConsistent(got.Snapshot, got.Allocator) {
		t.Fatalf("allocator next %d is inconsistent", got.Allocator.Next())
	}
}

func mustCreateLeaf(t *testing.T, screen ObjectID) Command {
	t.Helper()
	command, err := NewCreateLeaf(screen)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustSplitLeaf(t *testing.T, target ObjectID, placement Placement) Command {
	t.Helper()
	command, err := NewSplitLeaf(target, placement)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustCreateScreen(t *testing.T, monitor ObjectID) Command {
	t.Helper()
	command, err := NewCreateScreen(monitor)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustResizeSplit(t *testing.T, split ObjectID, ratio SplitRatio) Command {
	t.Helper()
	command, err := NewResizeSplit(split, ratio)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustSetFocusedLeaf(t *testing.T, screen, leaf ObjectID) Command {
	t.Helper()
	command, err := NewSetFocusedLeaf(screen, leaf)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustCloseLeaf(t *testing.T, leaf ObjectID) Command {
	t.Helper()
	command, err := NewCloseLeaf(leaf)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustRemoveScreen(t *testing.T, screen ObjectID) Command {
	t.Helper()
	command, err := NewRemoveScreen(screen)
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func mustSetBindingHint(t *testing.T, monitor ObjectID, hint *OutputBindingHint) Command {
	t.Helper()
	command, err := NewSetOutputBindingHint(monitor, hint)
	if err != nil {
		t.Fatal(err)
	}
	return command
}
