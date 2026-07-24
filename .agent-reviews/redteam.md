# Architecture decisions and red-team constraints

## Vev-aligned hexagonal architecture

NeferTTY keeps thin `cmd` executables with dependency direction `cmd` → `internal/app` → `usecase` → `ports`. Adapters implement ports, and `internal/app` wires those adapters to usecases. The canonical model remains in the pure `internal/domain` package. Import-boundary tests enforce this direction.

Cross-layer interfaces live in `internal/ports`; Mockery v3.7.1 generates their test doubles. Go tests are table-driven, and handwritten fakes, stubs, and mocks are excluded. This convention adds ceremony but keeps layer ownership and test behavior explicit.

## P03 durable session boundary

The only persistence location is `$XDG_RUNTIME_DIR/nefertty/session.db`. P03 treats the Linux runtime directory as a trust boundary: it requires tmpfs, validates ownership and permissions, and uses descriptor-based, no-follow path operations. There is no fallback to persistent storage. The database can survive a process restart in the same user session, but session loss or reboot may remove it and produce a new empty state.

bbolt provides the atomic single-writer transaction that stores the snapshot, allocator position, and ordered outbox together. Codec checksums, schema checks, logical invariants, and explicit limits remain NeferTTY responsibilities rather than bbolt guarantees. A commit-phase error is ambiguous: the authority publishes no candidate state, enters `recovery_required`, and must be closed and reopened to determine whether the old or new coherent transaction is durable.

Outbox delivery is strict FIFO and at-least-once, not exactly-once. Only the head can be acknowledged. A crash after an external effect but before acknowledgement redelivers the same `IntentID`; P04 owns effect execution and deduplication. Head-of-line blocking is accepted so acknowledgements cannot skip failed or unknown intents.

The store is bounded to a 16 MiB snapshot envelope, 65,536 outbox entries, 16 MiB of outbox key/value data, a 64 MiB database, and persisted tree depth 10,000. It performs no compaction, migration, format compatibility, repair, or storage fallback. Reaching a limit is an explicit failure even when deleted bbolt pages retain file space.

P03 has no PTY effect execution, retry/backoff worker, supervisor, session/compositor protocol, `internal/app` wiring, or `cmd` wiring; those runtime concerns belong to P04. Recovery tests use real tmpfs databases and deterministic subprocess barriers, but they do not claim to simulate hardware fsync failure; P03 claims and requires no hardware gate.
