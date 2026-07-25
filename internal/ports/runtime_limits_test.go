package ports

import (
	"testing"
	"time"
)

func TestRuntimeLimits(t *testing.T) {
	tests := []struct {
		name string
		got  any
		want any
	}{
		{name: "frame bytes", got: MaxFrameBytes, want: 256 << 10},
		{name: "pty chunk bytes", got: MaxPTYChunkBytes, want: 16 << 10},
		{name: "snapshot wire bytes", got: MaxSnapshotWireBytes, want: 32 << 20},
		{name: "replay pty bytes", got: MaxReplayPTYBytes, want: 1 << 20},
		{name: "replay live bytes", got: MaxReplayLiveBytes, want: 64 << 20},
		{name: "replay pinned bytes", got: MaxReplayPinnedBytes, want: 64 << 20},
		{name: "client messages", got: MaxClientMessages, want: 256},
		{name: "client payload", got: MaxClientPayload, want: 4 << 20},
		{name: "heartbeat interval", got: HeartbeatInterval, want: 5 * time.Second},
		{name: "heartbeat timeout", got: HeartbeatTimeout, want: 15 * time.Second},
		{name: "termination grace", got: TerminationGrace, want: 2 * time.Second},
		{name: "retry initial", got: RetryInitial, want: 100 * time.Millisecond},
		{name: "retry maximum", got: RetryMaximum, want: 30 * time.Second},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.got != test.want {
				t.Fatalf("value = %v, want %v", test.got, test.want)
			}
		})
	}
}
