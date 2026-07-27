# Architecture decisions and red-team constraints

## Vev-aligned hexagonal architecture

NeferTTY keeps thin `cmd` executables with dependency direction `cmd` → `internal/app` → `usecase` → `ports`. Adapters implement ports, and `internal/app` wires those adapters to usecases. The canonical model remains in the pure `internal/domain` package. Import-boundary tests enforce this direction.

Cross-layer interfaces live in `internal/ports`; Mockery v3.7.1 generates their test doubles. Go tests are table-driven, and handwritten fakes, stubs, and mocks are excluded. This convention adds ceremony but keeps layer ownership and test behavior explicit.

## Session and PTY ownership

`nefertty-session` is the sole owner of canonical state, the bbolt store, supervised shell processes, PTY masters, and raw replay. The compositor is only a protocol client and cannot keep a shell alive independently of the session owner.

Shell identity comes from the effective user's passwd entry rather than `$SHELL`. The shell starts as a login shell in its account home with a deterministic terminal environment, a controlling PTY, and `Pdeathsig=SIGKILL`. Explicit termination targets the attached process group with TERM followed by bounded KILL escalation. Deliberately detached descendants are outside the lifecycle guarantee.

A compositor disconnect or restart leaves PTYs running. Reconnection receives the same canonical IDs and PID plus bounded replay. A session restart does not recover old processes or file descriptors: canonical `LeafID` and `PTYID` values remain in the snapshot, while one replacement shell starts for each canonical terminal leaf.

## Persistence and effect semantics

The only persistence location is `$XDG_RUNTIME_DIR/nefertty/session.db`. The Linux runtime directory must be secure tmpfs with descriptor-based, no-follow path validation. There is no persistent-storage fallback. The database can survive a process restart in the same user session, while session loss or reboot can produce a new empty state.

bbolt stores the snapshot, allocator position, and ordered outbox in one transaction. Codec checksums, schema checks, logical invariants, and explicit limits remain NeferTTY responsibilities. A commit-phase error is ambiguous: the authority publishes no candidate state, enters `recovery_required`, stops mutation and effect admission, and must be closed and reopened.

PTY effects use strict FIFO and at-least-once delivery, not exactly-once. An unsuccessful effect remains pending at the head with bounded retry and observable `degraded` state. Spawn redelivery reuses the live `PTYID`, terminate redelivery accepts absence, and acknowledgement occurs only after the effect is complete. A failed head blocks later effects; there is no durable process ledger or skipped acknowledgement.

The store is bounded to a 16 MiB snapshot envelope, 65,536 outbox entries, 16 MiB of outbox key/value data, a 64 MiB database, and persisted tree depth 10,000. It performs no compaction, migration, format compatibility, repair, or storage fallback. Reaching a limit is an explicit failure even when deleted bbolt pages retain file space.

## Local protocol trust boundary

The only protocol endpoint is `$XDG_RUNTIME_DIR/nefertty/session.sock`. Its product directory is owner-only, the socket mode is exactly `0600`, and each accepted Unix connection must match the effective UID through Linux `SO_PEERCRED`. Path ownership alone and protobuf-supplied identity are not trusted. Stale-socket replacement and cleanup compare descriptor-backed inode identity and fail closed on symlinks, unexpected types, owners, or modes.

The endpoint admits one active local client. A second authenticated client receives `BUSY`; stalled handshakes are bounded. Framing is canonical length-delimited protobuf without gRPC, capped at 256 KiB before allocation. Handshake values, request IDs, command fields, PTY input, snapshot assembly, capabilities, and error classes are validated before use. OS errors, paths, commands, and environment details do not cross the wire.

Initial synchronization streams snapshot, PTY status, and replay before `SyncComplete`, then releases ordered post-barrier events. Snapshot wire data is bounded to 32 MiB and streamed outside the live queue. The queue is bounded to 256 messages and 4 MiB; overflow disconnects only that client rather than blocking PTY reads.

## Replay and memory bounds

Raw output chunks are at most 16 KiB. Replay retains at most 1 MiB per PTY and 64 MiB globally, evicting oldest data and reporting truncation and offsets. The one client's immutable baseline can pin at most 64 MiB beyond live replay, for a 128 MiB absolute replay budget. Pin release is required on successful synchronization, disconnect, and overflow.

Raw replay is bytes, not terminal state. It may begin inside UTF-8 or an escape sequence and is never interpreted or repaired.

## Unavailable scope

VT interpretation, semantic terminal snapshots, terminal damage, P05 capabilities, rendering, NeferWL runtime integration, SSH transport, TCP or other network listeners, TLS, remote input, and remote graphics are unavailable. The local protobuf endpoint does not constitute remote-access support.
