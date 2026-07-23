# NeferTTY agent guide

## Architecture

- `cmd/` contains thin executables and depends only on `internal/app`.
- `internal/app` is the composition root.
- `internal/domain` contains pure business types and invariants.
- `internal/usecase` orchestrates domain behavior through `internal/ports`.
- `internal/adapters` implements ports. Usecases never import adapters.
- Keep `boundary_test.go` green.

## Tests and mocks

- Every Go test must be table-driven and execute cases with `t.Run`.
- Define cross-layer interfaces in `internal/ports`.
- Generate interface mocks with Mockery v3.7.1 and commit them.
- Use generated mocks with `.EXPECT()` in tests. Handwritten fakes, stubs, and mocks are forbidden.
- Run `make mocks` after changing a port.

## Commands

```sh
make check
make test
make mocks
```
