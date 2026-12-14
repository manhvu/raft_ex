# Tasks

## 1. Baseline and budgets

- [x] 1.1 Regenerate coverage (`mix coveralls.json`) and time the default suite (`mix test`, wall time, test count, excluded tags, Elixir/OTP/machine), and record all of it as this change's baseline section in `docs/quality-baseline.md`. Verify: `cover/excoveralls.json` regenerated on the current tree and the recorded numbers match a parse of it.
- [x] 1.2 Produce the per-module missed-line inventory (file:line for every uncovered relevant line) from the fresh report and record it in the baseline section, noting which stale-report clusters moved. Verify: inventory lists every `coverage == 0` line from the regenerated report for the modules in design Context.
- [x] 1.3 Time the `:chaos` files under the default suite and record the keep-in-default vs move-to-`:faults` decision (design Decision 6) in the baseline section. Verify: decision and per-file timings recorded; if moved, the `test/test_helper.exs` change is in this task and the new default count is recorded.

## 2. Harness extensions and defect protocol

- [x] 2.1 Add bounded `assert_eventually`-style waiting and seeded-randomness helpers to `test/support/` (building on `FaultInjection`, `CHAOS_SEED`/ExUnit seed), with `on_exit` cleanup guarantees for processes/files/env. Verify: helper unit tests pass and a sample consumer test uses bounded waits with no bare `Process.sleep` assertion.
- [x] 2.2 Extend the RPC test interceptor with drop, delay-until-released, duplicate-n, reorder-permutation, and stale-term message builders. Verify: new pure unit tests for each builder pass deterministically (same seed → same sequence, run twice).
- [x] 2.3 Add targeted-corruption helpers (offset-targeted flip/zero range, truncation points, snapshot-file corruption) beside `WalFault`, plus a recorded root-guard for chmod-based disk faults. Verify: helper unit tests pass; chmod-based case skips with a recorded reason when run as root.
- [x] 2.4 Record the defect protocol in the baseline section: exposed defect → kept regression test → minimal fix → spec reference, and the stop-and-escalate rule for spec conflicts (design Decision 8). Verify: protocol text present and every later fix task references its log entry.
- [x] 2.5 **Conditional (only if a Level-B scenario demonstrably needs in-flight control, per design Decision 3):** add the smallest default-off `Transport` test hook with a passthrough test. Verify: existing transport tests pass unchanged with the hook unset, and a hook-based drop test shows messages withheld then delivered on release.

## 3. Partition/quorum and crash-restart fault matrices

- [x] 3.1 Odd-size partition matrix (3- and 5-member, suspend-based minority/majority): minority write never commits and errors/times out, majority commits, heal converges all members. Verify: scenarios pass twice consecutively at their assigned tier and committed state matches on every member after heal. If a row fails on current code, land it test-first with a minimal fix and a defect-log entry (task 2.4).
- [x] 3.2 Even-size quorum boundary (4 and 6 members: lose half → no commit; lose a minority → commits continue). Verify: both rows pass; quorum arithmetic (4→3, 6→4) asserted via commit outcomes, not internals.
- [x] 3.3 Crash-point matrix: leader hard-killed during command batching, follower killed during catch-up, and repeated crash-restart cycles of one server — new leader elected, committed entries preserved, restart rejoins durably with no duplicates. Verify: tagged-tier run passes; post-restart state equals pre-crash committed state.
- [x] 3.4 Leader killed during snapshot transfer, then restarted: transfer resumes or restarts cleanly and the follower ends with the correct snapshot state and subsequent entries. Verify: scenario passes and no partial-snapshot state is ever reported as installed.

## 4. Message-fault and membership-race matrices

- [x] 4.1 Level-A message faults at the domain boundary: duplicated, reordered, delayed, and stale-term RPCs per peer type; assert exactly-once in-order application and no incorrect commit advance. Verify: default-suite tests pass deterministically, each row twice.
- [x] 4.2 Level-B live-cluster message faults (`:faults` tier) using task 2.2/2.5 machinery, or a recorded note of why suspend/kill equivalents already cover each row. Verify: dropped/delayed peer does not block quorum commits and catches up when faults stop.
- [x] 4.3 Membership races: add/remove during an election, removal of a lagging/partitioned member, leader loss mid-membership-change, and promotion blocked until catch-up. Verify: single durable membership outcome and identical membership view on all members after convergence.
- [x] 4.4 Node-down/node-up and rejoin scenarios (in-BEAM fast form plus `:distributed` form where peers exist): `:nodedown` handling, host reboot/rejoin recovery, reconnect-on-RPC. Verify: rejoining node catches up and serves; env-limited rows record their limitation instead of silently passing.

## 5. Storage corruption and failure matrices

- [x] 5.1 WAL corruption matrix: torn tail, byte flips at header/first-payload/mid-payload/last-byte, truncations at several points, garbage suffix — restart recovers exactly the committed prefix and no phantom entries. Verify: recovered log equals the pre-corruption committed prefix in every row.
- [x] 5.2 Snapshot corruption matrix: flipped/truncated snapshot files on recovery and in transfer; assert structured error reporting and no false "installed" state. Verify: each row asserts the error outcome and the member's observable state.
- [x] 5.3 Durable-write failure at each WAL/snapshot stage via failing stand-ins (append, truncate/rewrite, snapshot write): caller gets a structured error and the entry is never acknowledged as committed. Verify: error tuple asserted per stage; committed state unchanged.
- [x] 5.4 Hard-kill during active WAL appends, then restart: no torn record is applied, committed prefix intact, new writes succeed. Verify: recovery assertions hold across repeated runs (run the scenario 3×).

## 6. Edge and boundary matrices

- [x] 6.1 Cluster-size matrix (1, 2, 4, 6 members): election and commit behaviour per quorum rule, including single-member commit-alone and two-member both-required. Verify: integration tests pass at default tier with small fixtures.
- [x] 6.2 Term/index decision table: term ∈ {stale, current, future} × each RPC type; index ∈ {empty log, single entry, last-log, commit boundary, boundary+1, snapshot boundary}; assert exactly-once application at boundaries. Verify: table-driven tests pass; every row asserts a structured outcome.
- [x] 6.3 Timeout and configuration edges: zero/negative/oversized waits and election timeouts, invalid config values — prompt structured results, never hang. Verify: each case completes within its bounded test deadline and asserts the outcome.
- [x] 6.4 Input edges: empty command, oversized command/entry, snapshot chunk counts 0/1/n+1, duplicate start/join/delete, unknown server/member, empty-range sequence operations, plug invoked with wrong arity. Verify: structured error or correct round-trip asserted per input class; durable state unchanged on rejection.
- [x] 6.5 Facade/cluster edges from the baseline inventory: `wait_for_leader` timeout path, `already_started` races in cluster setup/distribution, delete-cluster rollback branches. Verify: each named branch from task 1.2 is either covered by an asserting test or listed for task 7.4 justification.

## 7. Remaining uncovered-line closure (~99%)

- [x] 7.1 Close `server_runtime`/`rpc_handler` failure branches at the owning layer: RPC exit-reason mapping (`:badrpc`, timeout/`noproc`/`nodedown`/`shutdown`), snapshot-send resume, snapshot-failure replies, log-write failure handling. Verify: `mix coveralls.json` detail shows those lines covered, with outcome assertions (not touch-only tests).
- [x] 7.2 Close distribution/transport/Mix-task/supervisor/monitor/counters/filesystem/pipeline branches from the task 1.2 inventory. Verify: regenerated detail shows the named lines covered or carried to task 7.4 with a reason.
- [x] 7.3 Close election/`seq`/`server` branches (invalid election type, election-lost path, empty-range, fold-from-cache boundaries, checkpoint gating) and `RaftEx` facade error/rollback branches. Verify: regenerated detail shows the named lines covered.
- [x] 7.4 Record a written justification (unreachable/defensive) for every line still uncovered, and verify the ratchet: combined coverage (default + `:faults` + `:distributed` where supported; `:multi_host` excluded and noted) ≥ ~99% and no module below its task 1.1 baseline. Verify: numbers and justifications recorded in `docs/quality-baseline.md` final section.

## 8. Final gates and documentation

- [x] 8.1 Run the default suite twice consecutively; verify both pass with the same count and each finishes within 600s, and record both times in the baseline doc.
- [x] 8.2 Run the seeded `:faults` tier once (and `:distributed` where the environment supports peers); verify pass, or record the exact environment limitation per failing tier. Verify: seed and command recorded.
- [x] 8.3 Verify `mix compile --warnings-as-errors` and `mix format --check-formatted` pass, and Credo/Dialyzer counts are not above the recorded baseline (no new categories). Verify: outputs recorded in the final section.
- [x] 8.4 Update tier instructions in `docs/distributed-testing.md` (and `docs/multi-host-testing.md` if affected), the final numbers in `docs/quality-baseline.md`, and `CHANGELOG.md` including any **BREAKING** fix and any test-only seam. Verify: documented commands match what was actually run in 8.1–8.3.
- [x] 8.5 Audit the defect log: every defect exposed by a new scenario has its regression test plus minimal fix, or a recorded follow-up with the scenario tagged and reasoned. Verify: log entries cross-reference test names and fix commits; no silently dropped failures.

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived result contains the `test-coverage` capability spec.
