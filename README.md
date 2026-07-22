# NeferTTY

NeferTTY is the Go terminal compositor product built on NeferWL. The repository currently contains the module foundation and process boundaries for the compositor and session authority.

## Development

The local development module resolves NeferWL from the neighboring `../neferwl` checkout. No repository-wide Go workspace is required.

```sh
CGO_ENABLED=0 go test ./...
```

The active product specification and stacked roadmap live in the Obsidian project documentation under `projects/nefertty/`.
