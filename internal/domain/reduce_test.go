package domain

import (
	"math"
	"reflect"
	"testing"
)

func TestCommandConstructors(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "valid lifecycle commands", check: func(t *testing.T) {
			commands := []Command{NewCreateMonitor()}
			for _, build := range []func() (Command, error){
				func() (Command, error) { return NewCreateScreen(1) },
				func() (Command, error) { return NewActivateScreen(1, 2) },
				func() (Command, error) { return NewRemoveScreen(2) },
				func() (Command, error) { return NewRemoveMonitor(1) },
				func() (Command, error) { return NewSetOutputBindingHint(1, nil) },
			} {
				command, err := build()
				if err != nil {
					t.Fatal(err)
				}
				commands = append(commands, command)
			}
			if len(commands) != 6 {
				t.Fatalf("commands = %d", len(commands))
			}
		}},
		{name: "invalid payloads", check: func(t *testing.T) {
			builders := []func() error{
				func() error { _, err := NewCreateScreen(0); return err },
				func() error { _, err := NewActivateScreen(1, 0); return err },
				func() error { _, err := NewSplitLeaf(1, Placement(99)); return err },
				func() error { _, err := NewResizeSplit(1, 0); return err },
				func() error { _, err := NewMoveSubtree(1, nil); return err },
			}
			for _, build := range builders {
				if err := build(); err != ErrInvalidCommandPayload {
					t.Fatalf("error = %v", err)
				}
			}
		}},
		{name: "error text and validation are deterministic copies", check: func(t *testing.T) {
			validation := []ValidationError{{Code: ValidationZeroID, Monitor: 1}}
			err := reduceError(ReduceValidationFailed, func(err *ReduceError) {
				err.ID, err.RelatedID = 2, 3
				err.ExpectedRevision, err.CurrentRevision = 4, 5
				err.Validation = validation
			})
			validation[0].Monitor = 9
			want := "validation_failed(id=2,related=3,expected=4,current=5,validation=[{zero_id 1 0 0 0}])"
			if got := err.Error(); got != want {
				t.Fatalf("Error() = %q, want %q", got, want)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestReduceProtocolMatrix(t *testing.T) {
	valid := func(revision uint64) *Snapshot {
		return mustSnapshot(t, revision, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil)})
	}
	tests := []struct {
		name  string
		build func() (*Snapshot, IDAllocator, VersionedCommand)
		code  ReduceErrorCode
	}{
		{name: "nil snapshot", build: func() (*Snapshot, IDAllocator, VersionedCommand) { return nil, NewIDAllocator(1), VersionedCommand{} }, code: ReduceInvalidSnapshot},
		{name: "stale revision precedes command inspection", build: func() (*Snapshot, IDAllocator, VersionedCommand) {
			return valid(2), NewIDAllocator(3), VersionedCommand{ExpectedRevision: 1}
		}, code: ReduceStaleRevision},
		{name: "invalid input snapshot", build: func() (*Snapshot, IDAllocator, VersionedCommand) {
			return &Snapshot{monitors: []Monitor{{id: 1, screens: []Screen{}}}}, NewIDAllocator(2), VersionedCommand{Command: NewCreateMonitor()}
		}, code: ReduceInvalidSnapshot},
		{name: "allocator behind canonical IDs", build: func() (*Snapshot, IDAllocator, VersionedCommand) {
			return valid(0), NewIDAllocator(2), VersionedCommand{Command: NewCreateMonitor()}
		}, code: ReduceAllocatorInconsistent},
		{name: "nil command after valid preflight", build: func() (*Snapshot, IDAllocator, VersionedCommand) {
			return valid(0), NewIDAllocator(3), VersionedCommand{}
		}, code: ReduceInvalidCommand},
		{name: "revision max rejects valid no-op", build: func() (*Snapshot, IDAllocator, VersionedCommand) {
			command, err := NewActivateScreen(1, 2)
			if err != nil {
				t.Fatal(err)
			}
			return valid(math.MaxUint64), NewIDAllocator(3), VersionedCommand{ExpectedRevision: math.MaxUint64, Command: command}
		}, code: ReduceRevisionExhausted},
		{name: "partial allocation exhaustion does not escape", build: func() (*Snapshot, IDAllocator, VersionedCommand) {
			return mustSnapshot(t, 0, nil), NewIDAllocator(math.MaxUint64), VersionedCommand{Command: NewCreateMonitor()}
		}, code: ReduceAllocationExhausted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snapshot, allocator, request := tt.build()
			before, next := snapshotDigest(snapshot), allocator.Next()
			reduction, err := Reduce(snapshot, allocator, request)
			requireReduceCode(t, err, tt.code)
			if !reflect.DeepEqual(reduction, Reduction{}) {
				t.Fatalf("reduction escaped: %#v", reduction)
			}
			requireInputsUnchanged(t, snapshot, before, allocator, next)
		})
	}
}
