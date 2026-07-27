# NeferTTY

NeferTTY is a Go terminal compositor with a persistent local session process. `nefertty-session` owns the canonical session, its bbolt state, and every supervised Linux PTY; `nefertty` is a reconnectable client and never owns shell processes.

## Canonical session model

`internal/domain` owns validated canonical snapshots. `domain.NewSnapshot` is the canonical construction path and makes a defensive copy. `internal/domain.Reduce` is the only canonical mutation path: it validates commands, advances the revision, and emits pure `SpawnPTY` or `TerminatePTY` intents without mutating rejected inputs.

## Local PTY session runtime

The session authority atomically persists each accepted snapshot, allocator position, and ordered PTY-intent outbox in `$XDG_RUNTIME_DIR/nefertty/session.db`. The runtime directory is a secure Linux tmpfs owned by the current user. State survives process restarts within that user session, but session loss or reboot can remove it.

The session executes PTY effects in strict FIFO order with at-least-once delivery. Failed effects remain at the outbox head and retry with bounded backoff; later effects stay blocked. Spawn redelivery does not create a second live PTY for the same canonical `PTYID`, and terminating an absent PTY succeeds. Exactly-once effects are not provided.

Each shell is resolved from the effective user's passwd entry and starts in a real PTY. The session owns the master descriptor, input, resize, output collection, process-group termination, and bounded raw replay. A shell exit persistently closes its canonical leaf.

## Local compositor protocol

One local `nefertty` client connects through the owner-only Unix socket at `$XDG_RUNTIME_DIR/nefertty/session.sock`. The socket has exact mode `0600`, and the server verifies the peer's effective UID with Linux `SO_PEERCRED`. The wire format is bounded, length-delimited protobuf without gRPC.

Synchronization sends the canonical snapshot, PTY status, and raw replay before ordered live events. Replay is limited to 1 MiB per PTY and 64 MiB of live process-wide data; the single client's immutable synchronization view can pin up to another 64 MiB temporarily. A slow client's bounded queue disconnects that client instead of blocking PTY output.

Restarting only the compositor preserves shell PIDs, canonical `LeafID`/`PTYID` values, and bounded replay. Restarting `nefertty-session` preserves the canonical snapshot and IDs but starts exactly one replacement shell for each canonical terminal leaf; it does not recover old processes or PTY descriptors.

VT interpretation, terminal grids and damage, P05 capabilities, rendering, hardware input, SSH transport, network clients, and remote graphics are unavailable.

## Persistence limits

The store limits the encoded snapshot to 16 MiB, the outbox to 65,536 entries and 16 MiB of key/value data, the database to 64 MiB, and persisted tree depth to 10,000. It fails closed on unsafe paths, corruption, unknown formats, and exceeded limits. It does not migrate, repair, compact, or fall back to an alternate store.

## Architecture

The dependency direction is `cmd → app → usecase → ports ← adapters`. The pure domain sits beneath the application layers, and `internal/app` composes each executable.

## Development

The local development module resolves NeferWL from the neighboring `../neferwl` checkout. No repository-wide Go workspace is required.

```sh
make check
make test
make mocks
```

The active product specification and stacked roadmap live in the Obsidian project documentation under `projects/nefertty/`.
