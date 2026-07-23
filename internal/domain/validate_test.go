package domain

import (
	"errors"
	"reflect"
	"testing"
)

func validCandidate() *Snapshot {
	root := NewSplitNode(4, AxisHorizontal, SplitRatio(5000), NewShellNode(5, 50), NewShellNode(6, 60))
	return &Snapshot{monitors: []Monitor{{
		id:                1,
		screens:           []Screen{{id: 2, root: root, focus: 6}, {id: 3}},
		activeScreen:      2,
		outputBindingHint: &OutputBindingHint{fingerprint: &OutputFingerprint{make: "Acme", model: "Panel", serial: "S1"}, connector: "DP-1"},
	}}}
}

func requireValidationErrors(t *testing.T, got, want []ValidationError) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Validate() = %#v, want %#v", got, want)
	}
}

func TestValidationErrorsErrorIncludesContext(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "ValidationErrorsErrorIncludesContext",
			check: func(t *testing.T) {
				errs := ValidationErrors{{Code: ValidationFocusNotOwned, Monitor: 1, Screen: 2, Node: 3, Related: 4}}
				want := "snapshot validation failed: focus_not_owned(monitor=1,screen=2,node=3,related=4)"
				if got := errs.Error(); got != want {
					t.Fatalf("ValidationErrors.Error() = %q, want %q", got, want)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestValidateCanonicalCandidate(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "ValidateCanonicalCandidate",
			check: func(t *testing.T) {
				candidate := validCandidate()
				requireValidationErrors(t, Validate(candidate), nil)
				snapshot, err := NewSnapshot(7, candidate.monitors)
				if err != nil {
					t.Fatalf("NewSnapshot(): %v", err)
				}
				if snapshot.Revision() != 7 {
					t.Errorf("Revision() = %d, want 7", snapshot.Revision())
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestValidateInvariantMatrix(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Snapshot)
		want []ValidationError
	}{
		{
			name: "zero monitor",
			edit: func(s *Snapshot) { s.monitors[0].id = 0 },
			want: []ValidationError{{Code: ValidationZeroID, Monitor: 0, Screen: 0, Node: 0, Related: 0}},
		},
		{
			name: "zero screen",
			edit: func(s *Snapshot) { s.monitors[0].screens[1].id = 0 },
			want: []ValidationError{{Code: ValidationZeroID, Monitor: 1, Screen: 0, Node: 0, Related: 0}},
		},
		{
			name: "zero node",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.id = 0 },
			want: []ValidationError{{Code: ValidationZeroID, Monitor: 1, Screen: 2, Node: 0, Related: 0}},
		},
		{
			name: "zero node with invalid kind",
			edit: func(s *Snapshot) {
				s.monitors[0].screens[0].root = NewSplitNode(4, AxisHorizontal, 5000, &LayoutNode{id: 0}, NewShellNode(6, 60))
				s.monitors[0].screens[0].focus = 6
			},
			want: []ValidationError{
				{Code: ValidationZeroID, Monitor: 1, Screen: 2, Node: 0, Related: 0},
				{Code: ValidationInvalidNodeKind, Monitor: 1, Screen: 2, Node: 0, Related: 0},
			},
		},
		{
			name: "duplicate monitor",
			edit: func(s *Snapshot) {
				s.monitors = append(s.monitors, Monitor{id: 1, screens: []Screen{{id: 8}}, activeScreen: 8})
			},
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 0, Node: 0, Related: 1}},
		},
		{
			name: "duplicate screen",
			edit: func(s *Snapshot) { s.monitors[0].screens[1].id = 2 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 0, Related: 2}},
		},
		{
			name: "screen ID equals monitor ID",
			edit: func(s *Snapshot) { s.monitors[0].screens[1].id = 1 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 1, Node: 0, Related: 1}},
		},
		{
			name: "node ID equals monitor ID",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.id = 1 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 1, Related: 1}},
		},
		{
			name: "node ID equals screen ID",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.id = 2 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 2, Related: 2}},
		},
		{
			name: "duplicate node",
			edit: func(s *Snapshot) {
				s.monitors[0].screens[0].root.split.second.id = 5
				s.monitors[0].screens[0].focus = 5
			},
			want: []ValidationError{
				{Code: ValidationDuplicateSplitChild, Monitor: 1, Screen: 2, Node: 4, Related: 5},
				{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 5, Related: 5},
			},
		},
		{
			name: "duplicate PTY",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.second.shell.pty = 50 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 6, Related: 50}},
		},
		{
			name: "PTY equals monitor ID",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.first.shell.pty = 1 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 5, Related: 1}},
		},
		{
			name: "PTY equals node ID",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.first.shell.pty = 4 },
			want: []ValidationError{{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 5, Related: 4}},
		},
		{
			name: "empty monitor",
			edit: func(s *Snapshot) {
				s.monitors[0].screens = nil
			},
			want: []ValidationError{{Code: ValidationActiveScreenNotOwned, Monitor: 1, Screen: 0, Node: 0, Related: 2}},
		},
		{
			name: "active absent",
			edit: func(s *Snapshot) { s.monitors[0].activeScreen = 0 },
			want: []ValidationError{{Code: ValidationActiveScreenNotOwned, Monitor: 1, Screen: 0, Node: 0, Related: 0}},
		},
		{
			name: "active unowned",
			edit: func(s *Snapshot) { s.monitors[0].activeScreen = 9 },
			want: []ValidationError{{Code: ValidationActiveScreenNotOwned, Monitor: 1, Screen: 0, Node: 0, Related: 9}},
		},
		{
			name: "empty focus",
			edit: func(s *Snapshot) { s.monitors[0].screens[1].focus = 6 },
			want: []ValidationError{{Code: ValidationEmptyScreenHasFocus, Monitor: 1, Screen: 3, Node: 0, Related: 6}},
		},
		{
			name: "nonempty no focus",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].focus = 0 },
			want: []ValidationError{{Code: ValidationNonEmptyScreenNoFocus, Monitor: 1, Screen: 2, Node: 0, Related: 0}},
		},
		{
			name: "focus absent",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].focus = 9 },
			want: []ValidationError{{Code: ValidationFocusNotOwned, Monitor: 1, Screen: 2, Node: 0, Related: 9}},
		},
		{
			name: "focus split",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].focus = 4 },
			want: []ValidationError{{Code: ValidationFocusNotShell, Monitor: 1, Screen: 2, Node: 4, Related: 0}},
		},
		{
			name: "zero PTY",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.first.shell.pty = 0 },
			want: []ValidationError{{Code: ValidationZeroPTY, Monitor: 1, Screen: 2, Node: 5, Related: 0}},
		},
		{
			name: "no kind",
			edit: func(s *Snapshot) {
				s.monitors[0].screens[0].root = &LayoutNode{id: 8}
				s.monitors[0].screens[0].focus = 8
			},
			want: []ValidationError{
				{Code: ValidationInvalidNodeKind, Monitor: 1, Screen: 2, Node: 8, Related: 0},
				{Code: ValidationFocusNotOwned, Monitor: 1, Screen: 2, Node: 0, Related: 8},
			},
		},
		{
			name: "both kinds",
			edit: func(s *Snapshot) {
				n := s.monitors[0].screens[0].root
				n.shell = &shellNode{pty: 9}
				s.monitors[0].screens[0].focus = 5
			},
			want: []ValidationError{
				{Code: ValidationInvalidNodeKind, Monitor: 1, Screen: 2, Node: 4, Related: 0},
				{Code: ValidationFocusNotOwned, Monitor: 1, Screen: 2, Node: 0, Related: 5},
			},
		},
		{
			name: "invalid axis",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.axis = 9 },
			want: []ValidationError{{Code: ValidationInvalidSplitAxis, Monitor: 1, Screen: 2, Node: 4, Related: 0}},
		},
		{
			name: "invalid ratio zero",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.ratio = 0 },
			want: []ValidationError{{Code: ValidationInvalidSplitRatio, Monitor: 1, Screen: 2, Node: 4, Related: 0}},
		},
		{
			name: "invalid ratio high",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.ratio = 10000 },
			want: []ValidationError{{Code: ValidationInvalidSplitRatio, Monitor: 1, Screen: 2, Node: 4, Related: 0}},
		},
		{
			name: "nil first",
			edit: func(s *Snapshot) { s.monitors[0].screens[0].root.split.first = nil },
			want: []ValidationError{{Code: ValidationNilSplitChild, Monitor: 1, Screen: 2, Node: 4, Related: 0}},
		},
		{
			name: "nil second",
			edit: func(s *Snapshot) {
				s.monitors[0].screens[0].root.split.second = nil
				s.monitors[0].screens[0].focus = 5
			},
			want: []ValidationError{{Code: ValidationNilSplitChild, Monitor: 1, Screen: 2, Node: 4, Related: 0}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := validCandidate()
			tc.edit(snapshot)
			requireValidationErrors(t, Validate(snapshot), tc.want)
		})
	}
}

func TestValidatePrecedenceAndTraversal(t *testing.T) {
	makeSplit := func(first, second *LayoutNode) *Snapshot {
		focus := ObjectID(0)
		if first != nil {
			focus = first.id
		}
		return &Snapshot{monitors: []Monitor{{id: 1, screens: []Screen{{id: 2, root: NewSplitNode(3, AxisHorizontal, 5000, first, second), focus: focus}}, activeScreen: 2}}}
	}
	shell := NewShellNode(4, 40)
	tests := []struct {
		name     string
		snapshot func() *Snapshot
		want     []ValidationError
	}{
		{
			name: "split diagnostic order",
			snapshot: func() *Snapshot {
				invalid := NewSplitNode(5, AxisHorizontal, 5000, nil, nil)
				invalid.split.axis = 7
				invalid.split.ratio = 10000
				snapshot := makeSplit(invalid, shell)
				snapshot.monitors[0].screens[0].focus = shell.id
				return snapshot
			},
			want: []ValidationError{
				{Code: ValidationInvalidSplitAxis, Monitor: 1, Screen: 2, Node: 5, Related: 0},
				{Code: ValidationInvalidSplitRatio, Monitor: 1, Screen: 2, Node: 5, Related: 0},
				{Code: ValidationNilSplitChild, Monitor: 1, Screen: 2, Node: 5, Related: 0},
				{Code: ValidationNilSplitChild, Monitor: 1, Screen: 2, Node: 5, Related: 0},
			},
		},
		{
			name:     "same pointer traversed once",
			snapshot: func() *Snapshot { return makeSplit(shell, shell) },
			want:     []ValidationError{{Code: ValidationDuplicateSplitChild, Monitor: 1, Screen: 2, Node: 3, Related: 4}},
		},
		{
			name:     "same ID distinct children",
			snapshot: func() *Snapshot { return makeSplit(NewShellNode(4, 5), NewShellNode(4, 6)) },
			want: []ValidationError{
				{Code: ValidationDuplicateSplitChild, Monitor: 1, Screen: 2, Node: 3, Related: 4},
				{Code: ValidationDuplicateID, Monitor: 1, Screen: 2, Node: 4, Related: 4},
			},
		},
		{
			name: "alias",
			snapshot: func() *Snapshot {
				shared := NewShellNode(7, 8)
				left := NewSplitNode(4, AxisHorizontal, 5000, shared, NewShellNode(5, 6))
				snapshot := makeSplit(left, shared)
				snapshot.monitors[0].screens[0].focus = 7
				return snapshot
			},
			want: []ValidationError{{Code: ValidationAliasedNode, Monitor: 1, Screen: 2, Node: 7, Related: 0}},
		},
		{
			name: "direct cycle",
			snapshot: func() *Snapshot {
				root := NewSplitNode(3, AxisHorizontal, 5000, shell, nil)
				root.split.second = root
				return &Snapshot{monitors: []Monitor{{id: 1, screens: []Screen{{id: 2, root: root, focus: 4}}, activeScreen: 2}}}
			},
			want: []ValidationError{{Code: ValidationCycle, Monitor: 1, Screen: 2, Node: 3, Related: 0}},
		},
		{
			name: "indirect cycle",
			snapshot: func() *Snapshot {
				a := NewSplitNode(3, AxisHorizontal, 5000, NewShellNode(10, 11), nil)
				b := NewSplitNode(4, AxisHorizontal, 5000, NewShellNode(5, 6), a)
				a.split.second = b
				return &Snapshot{monitors: []Monitor{{id: 1, screens: []Screen{{id: 2, root: a, focus: 5}}, activeScreen: 2}}}
			},
			want: []ValidationError{{Code: ValidationCycle, Monitor: 1, Screen: 2, Node: 3, Related: 0}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			requireValidationErrors(t, Validate(tc.snapshot()), tc.want)
		})
	}
}

func TestValidateDeterministicAndNonMutating(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "ValidateDeterministicAndNonMutating",
			check: func(t *testing.T) {
				snapshot := validCandidate()
				snapshot.monitors[0].screens[0].root.split.first.shell.pty = 0
				snapshot.monitors[0].screens[0].focus = 9
				want := []ValidationError{
					{Code: ValidationZeroPTY, Monitor: 1, Screen: 2, Node: 5, Related: 0},
					{Code: ValidationFocusNotOwned, Monitor: 1, Screen: 2, Node: 0, Related: 9},
				}
				first, second := Validate(snapshot), Validate(snapshot)
				requireValidationErrors(t, first, want)
				requireValidationErrors(t, second, want)
				if snapshot.monitors[0].screens[0].root.split.first.shell.pty != 0 {
					t.Fatal("Validate mutated input")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestValidateDeepTree(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "ValidateDeepTree",
			check: func(t *testing.T) {
				const splitCount = 10_000
				leaf := NewShellNode(10_003, 30_003)
				builtSplits := 0
				for index := splitCount - 1; index >= 0; index-- {
					leaf = NewSplitNode(ObjectID(index+3), AxisHorizontal, 5000, leaf, NewShellNode(ObjectID(index+10_004), ObjectID(index+30_004)))
					builtSplits++
				}
				if builtSplits != splitCount {
					t.Fatalf("built splits = %d, want %d", builtSplits, splitCount)
				}
				deep := &Snapshot{monitors: []Monitor{{id: 1, screens: []Screen{{id: 2, root: leaf, focus: 10_003}}, activeScreen: 2}}}
				requireValidationErrors(t, Validate(deep), nil)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestNewSnapshotDeepCopiesInputs(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "NewSnapshotDeepCopiesInputs",
			check: func(t *testing.T) {
				candidate := validCandidate()
				snapshot, err := NewSnapshot(7, candidate.monitors)
				if err != nil {
					t.Fatal(err)
				}
				candidate.monitors[0].id = 9
				candidate.monitors[0].screens[0].id = 10
				candidate.monitors[0].screens[0].root.split.first.id = 11
				candidate.monitors[0].screens[0].root.split.first.shell.pty = 12
				candidate.monitors[0].outputBindingHint.connector = "changed"
				candidate.monitors[0].outputBindingHint.fingerprint.make = "changed"
				got := snapshot.Monitors()[0]
				first, _ := got.Screens()[0].Root().Children()
				if got.ID() != 1 || got.Screens()[0].ID() != 2 || first.ID() != 5 || first.PTY() != 50 || got.OutputBindingHint().Connector() != "DP-1" || got.OutputBindingHint().Fingerprint().Make() != "Acme" {
					t.Fatalf("snapshot shares input: %#v", got)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestValidationErrorsImplementsError(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "ValidationErrorsImplementsError",
			check: func(t *testing.T) {
				var validationErrs ValidationErrors
				if _, ok := any(validationErrs).(error); !ok {
					t.Fatal("ValidationErrors must implement error")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestNewSnapshotRejectsInvalidInputs(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "NewSnapshotRejectsInvalidInputs",
			check: func(t *testing.T) {
				var validationErrs ValidationErrors
				if _, err := NewSnapshot(0, []Monitor{{id: 0}}); !errors.As(err, &validationErrs) {
					t.Fatalf("NewSnapshot invalid error = %v, want ValidationErrors", err)
				}
				requireValidationErrors(t, []ValidationError(validationErrs), []ValidationError{
					{Code: ValidationZeroID, Monitor: 0, Screen: 0, Node: 0, Related: 0},
					{Code: ValidationActiveScreenNotOwned, Monitor: 0, Screen: 0, Node: 0, Related: 0},
				})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}
