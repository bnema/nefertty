# NeferTTY

NeferTTY is the Go terminal compositor product built on NeferWL. The repository currently contains the module foundation and process boundaries for the compositor and session authority.

## Canonical session model

`internal/session` owns validated canonical snapshots. `session.NewSnapshot` is the only canonical construction path and provides a defensive internal copy during construction. P02 will add a public clone API and transactional mutations. Reducer, persistence, PTY lifecycle, projection, rendering, and input are not delivered here.

## Development

The local development module resolves NeferWL from the neighboring `../neferwl` checkout. No repository-wide Go workspace is required.

```sh
make check
```

The active product specification and stacked roadmap live in the Obsidian project documentation under `projects/nefertty/`.
