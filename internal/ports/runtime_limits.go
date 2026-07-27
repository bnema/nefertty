package ports

import "time"

const (
	MaxFrameBytes            = 256 << 10
	MaxPTYChunkBytes         = 16 << 10
	MaxSnapshotWireBytes     = 32 << 20
	MaxReplayPTYBytes        = 1 << 20
	MaxReplayLiveBytes       = 64 << 20
	MaxReplayPinnedBytes     = 64 << 20
	MaxClientMessages        = 256
	MaxClientPayload         = 4 << 20
	MaxClientProjectionPTYs  = 65_536
	MaxClientReplayChunks    = 65_536
	MaxPendingHandshakes     = 16
	ProtocolHandshakeTimeout = 5 * time.Second
	HeartbeatInterval        = 5 * time.Second
	HeartbeatTimeout         = 15 * time.Second
	TerminationGrace         = 2 * time.Second
	RetryInitial             = 100 * time.Millisecond
	RetryMaximum             = 30 * time.Second
)
