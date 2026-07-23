# Architecture decision review

## Vev-aligned hexagonal architecture

Decision: move the P01 model to `internal/domain`, retain thin `cmd` executables, use `internal/app` as the composition root, materialize `usecase`, `ports`, and `adapters`, enforce import boundaries, configure Mockery v3.7.1, prohibit handwritten fakes, and require table-driven tests.

Resolved objections:

- The `cmd` executables remain present and delegate to `internal/app`; they are not moved or removed.
- The master spec, P01 plan, roadmap, and README will be updated atomically with the package rename.
- The boundary detector will be tested against temporary allowed and forbidden imports instead of relying on empty packages.

Accepted risks:

- Single-case test tables and documentation-only layer packages add ceremony. This is an explicit repository convention requested by the project owner.
- Mockery is configured before the first port exists. No artificial interface or generated mock is introduced.

Evidence: independent critic re-review found no remaining high-impact objection.
