# NeferTTY

NeferTTY is the Go terminal compositor product built on NeferWL. The repository contains the module foundation and process boundaries for the compositor and session authority.

## Canonical session model

`internal/domain` owns validated canonical snapshots. `domain.NewSnapshot` is the canonical construction path and provides a defensive internal copy during construction.

## Transactional session reducer

`internal/domain.Reduce` is the only canonical mutation path. It applies a command against private snapshot and allocator candidates, validates the result, advances one revision, and returns pure PTY intents. Rejected commands leave both inputs unchanged.

## Durable session authority

The session authority persists each accepted snapshot, allocator position, and ordered PTY-intent outbox atomically in `$XDG_RUNTIME_DIR/nefertty/session.db`. The runtime directory must be a secure Linux tmpfs. State is scoped to the current user session, survives process restarts within that session, and may disappear after session loss or reboot.

Delivery is strict FIFO and at-least-once, not exactly-once. Consumers can acknowledge only the outbox head; an unacknowledged head blocks later intents, and a crash before acknowledgement redelivers the same `IntentID`.

The store limits the encoded snapshot to 16 MiB, the outbox to 65,536 entries and 16 MiB of key/value data, the database to 64 MiB, and persisted tree depth to 10,000. It fails closed on unsafe paths, corruption, unknown formats, and exceeded limits; it does not migrate, repair, or compact the database.

P03 does not execute PTY effects or wire persistence into `internal/app` or `cmd`. Effect execution, retry policy, redelivery deduplication by `IntentID`, the PTY supervisor, and the session/compositor protocol belong to P04.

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
