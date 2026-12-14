# Proposal

## Why

The 0.7.0 hardening pass closed the consensus-safety defects, but left the
structural debt it explicitly deferred (`docs/quality-baseline.md`): 150
Dialyzer warnings (`unmatched_return` 73, `contract_supertype` 23, `no_return`
13, …), `mix credo --strict` red on a clean checkout, and the hot modules
concentrated far beyond a single responsibility (`lib/domain/server/server.ex`
2,541 lines, `lib/app/server_runtime.ex` 2,238, `lib/infra/persistence/log.ex`
1,345, `log_wal.ex` 1,228, `log_segment_writer.ex` 1,027, `rpc_handler.ex`
1,008). Error handling is inconsistent: many functional paths rescue/catch and
return a bare `:ok` (10 such sites in `server_runtime.ex`, 6 in `log.ex`), so
failures surface as silent success, a hang, or a later timeout instead of an
actionable error; cluster join/wait paths poll with fixed `Process.sleep/1`
loops (`lib/app/cluster.ex`). The suite (1,262 tests) proves current behaviour
only where it has been written down — refactoring safety-critical consensus
code without first recording characterization and regression coverage would
risk reintroducing exactly the defects the hardening pass removed.

## What Changes

- **Baseline first (characterization):** record the pre-change test result,
  benchmark baseline (`bench/baseline.json`, `mix run scripts/bench.exs`),
  Dialyzer/Credo counts against `docs/quality-baseline.md`, and add regression
  tests that pin current externally observable behaviour, including the
  silent-failure paths, before any module is moved or split.
- **Full codebase refactor:** rework module boundaries across all `lib/`
  layers (`lib/domain/`, `lib/app/`, `lib/infra/`, facade). Split the
  oversized modules by responsibility (election/replication/query/effect
  handling in the domain server; runtime state machines and per-role handling
  in `server_runtime`; WAL/segment/meta/snapshot split in persistence) and
  extract shared helpers (deadline-aware waiting, error-context wrapping,
  best-effort execution) so each module owns one cohesive concern. Consensus
  semantics and on-disk WAL/snapshot formats are preserved; only the
  error-contract changes below are externally visible.
- **Error handling audit and normalization:** inventory every
  `rescue`/`catch`, ignored return, and polling loop in `lib/`. Functional
  failures (durable writes, replication, transport, startup, membership,
  command submission) SHALL propagate a structured `{:error, reason}` with the
  failing stage in the reason, SHALL be logged, and SHALL be counted — never
  swallowed as `:ok`, never reported as success, and never left to hang the
  caller. Genuinely best-effort operations (e.g. metrics/checkpoint
  housekeeping) may remain non-fatal only where documented at the call site,
  and must still be observable (log and/or counter).
  **BREAKING**: error reasons/tuples returned by the `RaftEx` facade, command
  submission, startup, and WAL/persistence callers may change to the
  normalized forms; failures previously swallowed or converted to success now
  return errors. Callers pattern-matching on old reason atoms must update.
- **Performance work, bench-gated:** profile with the existing scenario suite
  (`bench/scenarios.ex`), then remove the identified hot spots — starting
  with the fixed-sleep polling loops in `lib/app/cluster.ex` (join,
  membership confirmation, leader wait) replaced by deadline-bounded waits,
  and any redundant work the profiling/baseline comparison exposes on the
  WAL append, recovery, log fold, replication-batch, apply, and command
  paths. Acceptance: no scenario regresses beyond the existing 10% compare
  threshold against `bench/baseline.json`, and at least one hotspot shows a
  measured, recorded improvement.
- **Regression and quality gates:** add characterization, fault-injection,
  and error-path regression tests for every behaviour the refactor touches or
  every silent failure it converts; extend `test/bench_test.exs`-style
  assertions where a scenario can mis-measure. Ratchet static analysis down:
  Dialyzer and Credo findings strictly decrease, no new warning categories,
  with any residual recorded in `docs/quality-baseline.md` with rationale.
  `mix precommit` (warnings-as-errors compile, format, Credo strict, tests)
  and the bench compare gate must pass at the end of the change.
- **Docs:** update `docs/quality-baseline.md`, `docs/performance.md`, guides
  where error reasons or module layout are documented, and `CHANGELOG.md`
  with the BREAKING error-contract changes and migration notes.

Out of scope: new Raft features, wire-protocol changes, and WAL/snapshot
on-disk format changes. No new runtime dependencies.

## Capabilities

### New Capabilities

- `error-handling`: the cross-cutting error contract — structured, staged
  error reasons; propagation instead of silent success/hangs; logging and
  counting of failures; and the narrow, documented rules for the remaining
  best-effort (non-fatal) operations.

### Modified Capabilities

- `performance-benchmarks`: adds the pre/post regression gate for this
  refactor — baseline capture before work starts, characterization coverage
  as a precondition, the 10% no-regression rule with a required recorded
  improvement, and the Dialyzer/Credo ratchet.
- `observability`: failures that are handled internally (including any
  remaining best-effort operation) SHALL be logged and counted rather than
  silently swallowed.
- `command-submission`: submission failures return the normalized structured
  error to every affected caller (BREAKING reason shapes); no caller is
  acknowledged, left hanging, or timed out without an error.
- `raft-startup`: startup and recovery failures return normalized structured
  errors with the failing stage instead of being hidden or crashing the
  caller (BREAKING reason shapes).
- `write-ahead-log`: WAL/persistence failures propagate structured errors to
  the caller and are logged/counted; none are converted to success
  (BREAKING reason shapes where they were previously swallowed).

## Impact

- **Code:** all layers — `lib/raft_ex.ex` (facade error shapes),
  `lib/domain/server/{server,rpc_handler,election,cluster,effects}.ex`,
  `lib/app/{server_runtime,cluster,cluster_setup,recovery,system}.ex`,
  `lib/infra/persistence/{log,log_wal,log_segment_writer,log_meta,log_snapshot,shared_wal,snapshot}.ex`,
  `lib/infra/network/*`, `lib/infra/observability/*`, supervisors/registry.
  Internal module APIs may move or be renamed during splits; public facade
  function names stay.
- **APIs/compatibility:** **BREAKING** for error reasons returned where
  failures were previously swallowed, hung, or reported with ad-hoc atoms;
  WAL and snapshot on-disk formats and the RPC wire types are unchanged, so
  existing data directories remain readable. A changelog migration note is
  required.
- **Tests:** characterization + fault-injection/error-path regression tests
  added before moves; existing 1,262-test suite must pass throughout;
  bench suite (`bench/`, `scripts/bench.exs`) re-recorded on the target
  machine and compared at the 10% threshold.
- **Tooling/docs:** `docs/quality-baseline.md` baselines replaced by the
  post-change counts, `docs/performance.md` results updated,
  `mix.exs` aliases (`precommit`, `quality.ci`) used as the final gate.
- **Dependencies:** none added at runtime; dev/test-only tooling already in
  `mix.exs` (Credo, Dialyxir, ExCoveralls) is reused.
