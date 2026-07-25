package ports

import "testing"

func TestSessionEventKinds(t *testing.T) {
	tests := []struct {
		name   string
		kind   SessionEventKind
		number uint8
	}{
		{name: "snapshot changed", kind: SessionEventSnapshotChanged, number: 1},
		{name: "pty output", kind: SessionEventPTYOutput, number: 2},
		{name: "pty exited", kind: SessionEventPTYExited, number: 3},
		{name: "runtime degraded", kind: SessionEventRuntimeDegraded, number: 4},
		{name: "runtime ready", kind: SessionEventRuntimeReady, number: 5},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := uint8(test.kind); got != test.number {
				t.Fatalf("SessionEventKind = %d, want %d", got, test.number)
			}
			for _, other := range tests {
				if test.name != other.name && test.kind == other.kind {
					t.Fatalf("event kind %d collides with %q", test.kind, other.name)
				}
			}
		})
	}
}

func TestRuntimeStates(t *testing.T) {
	tests := []struct {
		name   string
		state  RuntimeState
		number uint8
	}{
		{name: "ready", state: RuntimeReady, number: 1},
		{name: "degraded", state: RuntimeDegraded, number: 2},
		{name: "recovery required", state: RuntimeStateRecoveryRequired, number: 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := uint8(test.state); got != test.number {
				t.Fatalf("RuntimeState = %d, want %d", got, test.number)
			}
		})
	}
}
