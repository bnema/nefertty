# NeferTTY

NeferTTY is the Go terminal compositor product built on NeferWL. The repository contains the module foundation and process boundaries for the compositor and session authority.

## Canonical session model

`internal/domain` owns validated canonical snapshots. `domain.NewSnapshot` is the only canonical construction path and provides a defensive internal copy during construction. P02 adds a public clone API and transactional mutations. Reducer, persistence, PTY lifecycle, projection, rendering, and input are outside the current scope.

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
