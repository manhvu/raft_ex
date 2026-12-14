# Proposal

## Why

Line coverage is already high (~97.6% in the last `cover/excoveralls.json`:
3,055/3,129 relevant lines, 113 test files), but that number overstates
confidence: the remaining ~74 uncovered lines sit in failure paths
(`server_runtime` RPC exit handling, `rpc_handler` snapshot failures,
`transport` timeout/`noconnection` exits, invalid election type, distribution
`already_started`/start-failure branches), and line coverage says nothing
about *scenario* coverage. Fault tolerance is exercised by only three chaos
files and a small harness (`FaultInjection` can kill/suspend a process and
chmod a directory; `WalFault` can flip/truncate/append garbage) with no
deterministic drop/delay/reorder/duplicate message control, no minority-vs-
majority partition matrix, and no repeated crash-restart loops. Edge inputs
(empty/singleton logs, stale terms and indices, zero/negative timeouts,
oversized entries, even-sized clusters, boundary snapshot chunks) are covered
opportunistically, per bug, rather than systematically. This change closes
the remaining line gaps to ~99%, and adds systematic fault-tolerance and
edge-case scenarios — with production fixes allowed where a new test exposes
a real defect.

Decisions recorded with the requester: (1) all three tracks — line coverage,
fault tolerance, edge cases — balanced across domain/app/infra/integration;
(2) fast deterministic tests run in the default suite, heavy multi-node/chaos
tests are tagged and excluded by default; (3) production fixes are in scope
where tests expose defects, but planned externally-visible behaviour changes
are not — any fix that must change a visible contract is flagged
**BREAKING** in this proposal's successor artifacts before it lands;
(4) coverage target ~99% with a no-regression ratchet; (5) hard budget: the
default `mix test` run finishes within **10 minutes** (600s).

## What Changes

- **Re-baseline first:** regenerate coverage on the current tree (the checked-in
  report predates the `refactor-performance-and-error-handling` work), record
  per-module uncovered lines, default-suite wall time, and test count in
  `docs/quality-baseline.md`. All targets below are measured against that
  fresh baseline, not the stale report.
- **Close remaining line-coverage gaps to ~99% overall** (no module regresses
  below its baseline), starting from the known clusters: `server_runtime`
  (`:badrpc`/exit-reason mapping, snapshot-send resume, leader-stepdown
  effects), `rpc_handler` snapshot-failure replies and log-write failure,
  `RaftEx` facade error passthrough/rollback branches, `cluster`/
  `cluster_setup` `already_started` races and `wait_for_leader` timeout,
  `distribution`/`transport` start-failure and exit mapping, `seq` empty-range
  edges, supervisor/monitor/counters branches, and the
  Mix task error paths. Each line left uncovered needs a written justification
  (unreachable/defensive) recorded with the coverage results.
- **Fault-tolerance scenarios (new):** deterministic, seeded where randomness
  is involved — minority/majority network partitions (writes rejected on the
  minority, commits continue on the majority, convergence after heal);
  leader crash/kill mid-batch and during snapshot transfer; follower crash
  loops and repeated crash-restart; slow/stalled follower backpressure and
  catch-up via AppendEntries vs snapshot; dropped, delayed, duplicated,
  reordered and stale-term RPCs; node down/up (`:nodedown`) and rejoins;
  WAL corruption at multiple offsets (torn tail, flipped bytes in header/
  payload/index, truncated segment, garbage suffix) and snapshot
  corruption/truncation; disk-write failures at each WAL stage; membership
  change racing an election/partition. Extend `test/support` fault harness
  with message-level controls (drop/delay/duplicate/reorder per peer) rather
  than ad-hoc sleeps.
- **Edge/boundary scenarios (new):** cluster sizes 1, 2, 4, 6 (even-sized
  quorum boundaries) in addition to existing odd sizes; empty log, single
  entry, and entries exactly at `lastLogIndex`/`commitIndex`/snapshot
  boundaries; stale/future term on every RPC type; duplicate/out-of-order
  replies and acknowledgements; zero/negative/oversized timeouts and invalid
  config values; empty and oversized commands/entries; duplicate
  start/join/delete and unknown-server operations; empty-range and
  prefix/suffix sequence operations; snapshot chunk counts of 0, 1, and
  n+1. Assertions pin the *existing* spec'd behaviour (error tuples, no
  silent success, no hang, no state corruption) — see Capabilities.
- **Harness and tagging discipline:** keep the existing excluded tags
  (`:distributed`, `:multi_host`, `:faults`) and add heavy new chaos/soak
  cases under them (plus `:chaos` usage made consistent); fast cases live in
  the default suite. Record how to run each tier in `docs/` (existing
  distributed-testing docs updated). New tests must be deterministic or
  seeded, use bounded waits (no unbounded sleeps/polling), and clean up
  processes/files/registries on exit.
- **Fixes exposed by new tests:** where a new scenario fails against current
  code, fix the defect (test-first: the failing scenario lands with the fix).
  No new Raft features, no wire-protocol or on-disk format changes; a fix
  needing either is out of scope for this change and must be raised as a
  follow-up. Any externally-visible contract change is marked **BREAKING**
  and called out in `CHANGELOG.md`.
- **Gates and docs:** `mix coveralls.json` (or detail) run recorded at the
  end; default `mix test` ≤ 600s and coverage ≥ ~99% with no per-module
  regression are hard gates; `mix compile --warnings-as-errors` and
  `mix format --check-formatted` pass; Credo/Dialyzer counts do not exceed
  the recorded baseline (per `docs/quality-baseline.md` policy). Update
  `docs/quality-baseline.md`, testing docs, and `CHANGELOG.md`.

Out of scope: new runtime dependencies; Jepsen/multi-host soak runs in the
default gate (they remain opt-in tagged tiers); performance work beyond not
regressing the 10-minute budget; rewriting existing tests except where a
new scenario supersedes a weaker duplicate.

## Capabilities

### New Capabilities

- `test-coverage`: the test suite as a verifiable system — coverage
  measurement and the ~99% ratchet with justified exclusions, required
  fault-tolerance and edge/boundary scenario classes (partition, crash,
  message faults, storage corruption, membership races; size/term/index/
  timeout/config boundaries), deterministic fault-injection harness
  capabilities, tiered execution (default vs tagged `:distributed`/
  `:multi_host`/`:faults`/`:chaos`), and the 600s default-suite budget.

### Modified Capabilities

(none) — existing product requirements are unchanged. New scenarios pin the
behaviour already specified in `leader-election`, `log-replication`,
`write-ahead-log`, `snapshots`, `distributed-clusters`, `cluster-membership`,
`command-submission`, `raft-queries`, `raft-startup`, `log-storage`,
`observability`, and `plug-pipeline`; bug fixes align code to those specs.
If implementation finds a spec itself is wrong or ambiguous, that capability
must gain a delta spec in this change *before* the code fix — not silently.

## Impact

- **Code:** `test/` (new domain/app/infra/integration/chaos cases),
  `test/support/` (message-level fault harness, corruption helpers),
  `test/test_helper.exs` only if tag tiers change; `lib/` only for
  defect fixes and minimal test seams exposed by failing scenarios
  (each called out in tasks).
- **APIs:** none planned; **BREAKING** only if a discovered defect forces a
  visible contract change (to be flagged + changelogged, see above).
- **Dependencies:** none new. ExCoveralls already configured.
- **CI/systems:** `.github/workflows/ci.yml` unchanged unless a coverage/
  budget gate step is added; default `mix test` must stay ≤ 600s; tagged
  tiers remain opt-in locally and in CI as today.
- **Docs:** `docs/quality-baseline.md` (fresh baseline + final numbers),
  `docs/distributed-testing.md` / `docs/multi-host-testing.md` as needed,
  `CHANGELOG.md`.
