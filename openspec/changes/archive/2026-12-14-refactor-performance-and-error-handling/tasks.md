# Tasks

## 1. Baseline and error inventory (pre-change evidence)

- [x] 1.1 Record pre-change test result (`mix test`, noting excluded distributed/chaos tests) in `docs/quality-baseline.md`; verify the recorded counts reproduce on a clean checkout.
- [x] 1.2 Record pre-change benchmark baseline to a separate file (e.g. `bench/pre-refactor.json`) via `mix run scripts/bench.exs --record`; verify every scenario in `bench/scenarios.ex` has an entry with revision and input size.
- [x] 1.3 Record pre-change Dialyzer and Credo counts by category (`mix dialyzer`, `mix credo --strict`) in `docs/quality-baseline.md`; verify counts match a rerun.
- [x] 1.4 Inventory every `rescue`/`catch`, ignored return, and `Process.sleep` polling loop in `lib/` with a verdict per site (functional-propagate / documented best-effort / supervision-restart / polling-to-replace) and its caller; verify the inventory covers `rg 'rescue|catch' lib` and the Dialyzer `unmatched_return` sites with no unclassified row.
- [x] 1.5 Define the documented error-stage registry and old-reason→stage mapping table from the inventory; verify every functional site in 1.4 maps to exactly one stage.

## 2. Characterization tests (pinned before any module moves)

- [x] 2.1 Add characterization tests for `Domain.Server` behaviour (leader/follower/candidate dispatch, queries, commit advancement, apply, membership accessors) under `test/domain/server/`; verify they pass on unmodified code.
- [x] 2.2 Add characterization tests for `App.ServerRuntime` (command batching, reply routing, effect execution, snapshot-send loops) under `test/app/`; verify they pass on unmodified code.
- [x] 2.3 Add characterization tests for persistence paths (`log.ex`, `log_wal.ex`, `log_segment_writer.ex`, `log_snapshot.ex`, `log_meta.ex`) including current silent-failure outcomes, paired with the new expected structured-error outcome; verify current-outcome tests pass pre-change and new-outcome tests are marked to flip in group 3.
- [x] 2.4 Add characterization/timing tests for `App.Cluster` join, membership-confirmation, and leader-wait paths recording current wall-clock behaviour; verify they pass pre-change and provide the before-timing for group 5.2.

## 3. Error-handling core and site conversions

- [x] 3.1 Implement the staged-error helpers (`wrap` in the pure layer, log+count `report` at app/infra boundaries) with the stage registry in docs/moduledocs; verify unit tests assert `{:error, {stage, cause}}` shape and stage stability.
- [x] 3.2 Add per-stage error counters to the metrics surface (`lib/infra/observability/`) readable via existing metrics reads; verify tests show WAL vs transport failures increment only their own stage counter.
- [x] 3.3 Convert persistence functional sites (WAL append/sync/truncate/rotation/recovery, meta, snapshot, segments) to propagated structured errors, flipping the group-2.3 tests; verify `test/infra/persistence/` error tests pass and no bare `_ -> :ok` remains there via `rg`.
- [x] 3.4 Convert domain/runtime functional sites (`server_runtime.ex`, `rpc_handler.ex`, `election.ex`, `server.ex`) to propagated structured errors or supervision verdicts per the inventory, with best-effort sites documented at the call site; verify `test/app/server_runtime*_test.exs` and `test/domain/server/` pass.
- [x] 3.5 Normalize facade, startup, and command-submission error returns (`lib/raft_ex.ex`, cluster setup/recovery) to the staged shape and document the registry for callers; verify facade/startup/submission tests assert staged reasons and no affected caller receives success, a hang, or a bare timeout.
- [x] 3.6 Convert remaining `lib/` sites (transport, distribution, supervisors, registry, machine, filesystem) per inventory verdicts; verify `rg -n '_ -> :ok|_, _ -> :ok' lib` shows only documented best-effort sites, each logging and counting.

## 4. Domain module splits

- [x] 4.1 Split `Domain.Server` into dispatch entry module plus query, commit/quorum, apply, and membership/accessor modules with the old API delegating; verify group-2.1 characterization and all `test/domain/server/` tests pass and update `guides/architecture.md` module map.
- [x] 4.2 Split `Domain.Server.RpcHandler` by RPC family (append-entries, snapshot, heartbeat, term adoption); verify `rpc_handler_test.exs` and replication/snapshot integration tests pass.
- [x] 4.3 Tidy remaining domain modules (`machine`, `pipeline`, `plug`, `utils`, `seq`, `range`) only where the inventory or Credo findings require it, keeping domain IO-free; verify domain tests pass with no new Credo warnings in touched files.

## 5. App/runtime splits and waiting

- [x] 5.1 Split `App.ServerRuntime` by state-callback group, command batching, effect execution, and snapshot-send handling; verify group-2.2 characterization and `test/app/` pass.
- [x] 5.2 Replace `App.Cluster` fixed-sleep polling with the single deadline-based `wait_until` helper (immediate first check, monotonic deadline, staged timeout error); verify group-2.4 timing tests show waits return without consuming a fixed sleep when the condition is already true, and join/membership/leader tests pass.
- [x] 5.3 Split/tidy `App.Cluster` join vs membership vs leader-wait responsibilities and `cluster_setup`/`recovery`/`system` per inventory; verify `test/app/cluster*_test.exs`, recovery tests, and integration cluster tests pass, with `guides/architecture.md` updated.

## 6. Persistence module splits

- [x] 6.1 Split `Persistence.Log` into read/fold, snapshot/checkpoint, and config modules behind the existing `Log` facade; verify `test/infra/persistence/log*_test.exs` and recovery-matrix integration tests pass.
- [x] 6.2 Split `Persistence.LogWal` into client API, GenServer callbacks, and on-disk codec (encode/CRC/recover/truncate/rotate); verify WAL tests including corruption, rotation, and truncation pass and on-disk format fixtures still recover identically.
- [x] 6.3 Split/tidy `LogSegmentWriter`, `LogSnapshot`, `LogMeta`, `SharedWal`, and `Snapshot` along the same seams; verify segment/snapshot/meta tests pass and `docs/persistence-invariants.md` still matches the code (update it if a boundary moved).

## 7. Remaining infra modules

- [x] 7.1 Split/tidy network (`transport`, `distribution`, `node_discovery`, `node_monitor`), registry, observability, and supervisor modules where inventory/Credo findings require, preserving the non-blocking transport and ETS metrics contracts; verify their `test/infra/` suites pass with no new warnings in touched files.
- [x] 7.2 Verify no module in `lib/` exceeds the ~800-line soft budget without a recorded single-responsibility justification in `docs/quality-baseline.md`; verify with `wc -l lib/**/*.ex` sorted descending.

## 8. Performance verification (bench-gated)

- [x] 8.1 Run the full bench suite and compare against the group-1.2 baseline at the 10% threshold after each of groups 4–7; verify no scenario regresses beyond threshold at any phase (fix or revert within the phase, recorded in phase notes).
- [x] 8.2 Adopt only profile-verified micro-optimizations on hot paths (candidates: cluster-wait latency already proven in 5.2, `Log.fetch_term` probes, `make_rpcs` per-peer rebuilds, WAL recovery decode); verify each adopted change's scenario via `mix run scripts/bench.exs --compare bench/pre-refactor.json --threshold 10` and revert any that do not measure as an improvement or neutral.
- [x] 8.3 Record the proven improvement (hotspot, before/after figures, cause) in `docs/performance.md`; verify the documented figures reproduce from the recorded bench output.

## 9. Final integration gates and release docs

- [x] 9.1 Drive Dialyzer and Credo to the ratchet: counts strictly below group-1.3 baseline, no new categories, root-cause fixes (not ignore-file suppression except documented false positives); verify `mix dialyzer` and `mix credo --strict` outputs and update `docs/quality-baseline.md` with final counts and any justified residuals.
- [x] 9.2 Run the full integration gate: `mix precommit`, `mix quality.ci`, `mix release.check`, and the full test suite including distributed/chaos where the environment supports it; verify all exit zero (or record environment exclusions explicitly).
- [x] 9.3 Re-record the bench baseline on the target machine, update `docs/performance.md` (machine, runtime, revision, results table, regression explanations), and add BREAKING error-contract migration notes plus the old→new reason mapping to `CHANGELOG.md` and affected guides; verify documented commands run as written.
- [x] 9.4 Final spec-conformance sweep: walk each delta spec scenario in `specs/` (error-handling, observability, command-submission, raft-startup, write-ahead-log, performance-benchmarks) to a named passing test or bench result; verify no scenario lacks evidence before marking the change ready to archive.

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived result (main specs updated, baseline docs present).
