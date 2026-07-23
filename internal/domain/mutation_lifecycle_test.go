package domain

import (
	"reflect"
	"testing"
)

func TestReduceLifecycleMatrix(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "create monitor and first active screen", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 4, nil)
			got, err := Reduce(snapshot, NewIDAllocator(10), VersionedCommand{ExpectedRevision: 4, Command: NewCreateMonitor()})
			if err != nil {
				t.Fatal(err)
			}
			requireCanonicalReduction(t, got)
			monitor := got.Snapshot.Monitors()[0]
			if monitor.ID() != 10 || monitor.ActiveScreen() != 11 || monitor.Screens()[0].ID() != 11 || got.Allocator.Next() != 12 {
				t.Fatalf("unexpected reduction: %#v", got)
			}
			if len(got.Intents) != 0 || got.Snapshot.Revision() != 5 {
				t.Fatalf("intents/revision incorrect")
			}
		}},
		{name: "create screen appends without activating", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil)})
			command, _ := NewCreateScreen(1)
			got, err := Reduce(snapshot, NewIDAllocator(3), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			monitor := got.Snapshot.Monitors()[0]
			if monitor.ActiveScreen() != 2 || len(monitor.Screens()) != 2 || monitor.Screens()[1].ID() != 3 {
				t.Fatalf("unexpected monitor")
			}
		}},
		{name: "missing target precedes allocator exhaustion", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, nil)
			command, _ := NewCreateScreen(99)
			_, err := Reduce(snapshot, NewIDAllocator(0), VersionedCommand{Command: command})
			requireReduceCode(t, err, ReduceNotFound)
		}},
		{name: "activate enforces ownership", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil), NewMonitor(3, []Screen{NewScreen(4, nil, 0)}, 4, nil)})
			command, _ := NewActivateScreen(1, 4)
			_, err := Reduce(snapshot, NewIDAllocator(5), VersionedCommand{Command: command})
			requireReduceCode(t, err, ReduceNotFound)
		}},
		{name: "remove active screen refocuses first", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0), NewScreen(3, nil, 0), NewScreen(4, nil, 0)}, 3, nil)})
			command, _ := NewRemoveScreen(3)
			got, err := Reduce(snapshot, NewIDAllocator(5), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			if got.Snapshot.Monitors()[0].ActiveScreen() != 2 {
				t.Fatalf("active screen not repaired")
			}
		}},
		{name: "remove screen rejects nonempty and last", check: func(t *testing.T) {
			cases := []struct {
				snapshot *Snapshot
				screen   ObjectID
				code     ReduceErrorCode
			}{
				{mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil)}), 2, ReduceLastScreen},
				{mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, NewShellNode(4, 5), 4), NewScreen(3, nil, 0)}, 2, nil)}), 2, ReduceScreenNotEmpty},
			}
			for _, item := range cases {
				command, _ := NewRemoveScreen(item.screen)
				_, err := Reduce(item.snapshot, NewIDAllocator(6), VersionedCommand{Command: command})
				requireReduceCode(t, err, item.code)
			}
		}},
		{name: "remove monitor requires empty screens", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, NewShellNode(3, 4), 3)}, 2, nil)})
			command, _ := NewRemoveMonitor(1)
			_, err := Reduce(snapshot, NewIDAllocator(5), VersionedCommand{Command: command})
			requireReduceCode(t, err, ReduceMonitorNotEmpty)
		}},
		{name: "remove empty monitor atomically", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil)})
			command, _ := NewRemoveMonitor(1)
			got, err := Reduce(snapshot, NewIDAllocator(3), VersionedCommand{Command: command})
			if err != nil || len(got.Snapshot.Monitors()) != 0 {
				t.Fatalf("remove failed: %v", err)
			}
		}},
		{name: "binding hint is deeply copied and can clear", check: func(t *testing.T) {
			snapshot := mustSnapshot(t, 0, []Monitor{NewMonitor(1, []Screen{NewScreen(2, nil, 0)}, 2, nil)})
			hint := NewOutputBindingHint(NewOutputFingerprint("make", "model", "serial"), "connector")
			command, _ := NewSetOutputBindingHint(1, hint)
			got, err := Reduce(snapshot, NewIDAllocator(3), VersionedCommand{Command: command})
			if err != nil {
				t.Fatal(err)
			}
			before := got.Snapshot.Monitors()[0].OutputBindingHint()
			hint.connector = "changed"
			hint.fingerprint.serial = "changed"
			if !reflect.DeepEqual(before, got.Snapshot.Monitors()[0].OutputBindingHint()) {
				t.Fatalf("hint aliases input")
			}
			clear, _ := NewSetOutputBindingHint(1, nil)
			cleared, err := Reduce(got.Snapshot, got.Allocator, VersionedCommand{ExpectedRevision: 1, Command: clear})
			if err != nil || cleared.Snapshot.Monitors()[0].OutputBindingHint() != nil {
				t.Fatalf("clear failed")
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}
