# Design

## Context

See `proposal.md` for motivation and decisions. Facts shaping this design,
verified in the current tree:

- **Coverage data is stale and the tree is mid-change.** `cover/excoveralls.json`
  (3,055/3,129 lines, ~97.6%) predates the uncommitted
  `refactor-performance-and-error-handling` work now in the working tree
  (`lib/app/server_runtime.ex`, `lib/domain/server/rpc_handler.ex`, etc. are
  modified). The known uncovered clusters from that report — `server_runtime`
  RPC-exit mapping (`:badrpc`, `:timeout`/`:noproc`/`:nodedown`/`:shutdown`),
  snapshot-send resume, `rpc_handler` snapshot-failure replies, facade
  error/rollback branches, `wait_for_leader` timeout, `already_started` races
  in cluster setup/distribution, `transport` remote-call exits, `seq`
  empty-range edges — are a starting map, not ground truth.
- **A fault harness already exists but is shallow.**
  `test/support/fault_injection.ex` offers kill, `hard_kill_and_wait`,
  `:sys.suspend`/resume "partition", read-only directory, and a sleep-based
  delay. `test/support/wal_fault.ex` offers byte-flip, truncate, garbage
  append, and a failing-WAL stand-in. `RpcInterceptor` only duplicates/swaps
  message lists for pure tests. There is no per-peer drop/delay/duplicate/
  reorder control over a live cluster, and `Transport.send_rpc/3` is called
  directly (`lib/infra/network/transport.ex`), so live-cluster message faults
  currently have no seam.
- **Tiering today:** `test/test_helper.exs` excludes `:distributed`,
  `:multi_host`, `:faults` by default; `:chaos` files in `test/chaos/` are
  *not* excluded and run in the default suite. ~1,262 default tests, 27
  excluded at last recorded full run (`docs/quality-baseline.md`).
- **Hard constraints from the requester:** default `mix test` ≤ 600s;
  ~99% line coverage with no per-module regression vs the fresh baseline;
  deterministic fast tests by default, heavy tiers opt-in; production fixes
  allowed when a new test exposes a defect.

## Goals / Non-Goals

**Goals:**

- A regenerated, recorded baseline (coverage per module, test count, wall
  time) that every later gate compares against.
- The remaining uncovered lines closed at the lowest layer that owns the
  branch, with assertions on observable outcomes — not line-touching tests.
- A reusable message-level fault capability (drop/delay/duplicate/reorder/
  stale per peer) usable by both fast and tagged tests.
- Systematic fault matrices (partition × quorum, crash point × role,
  corruption offset × artefact) and edge matrices (size × term × index ×
  timeout) following the existing decision-table precedent in
  `test/domain/decision_table_test.exs`.
- Defect fixes landed test-first, minimal, with no format/protocol changes.

**Non-Goals:**

- New Raft features, wire-protocol or on-disk format changes.
- Jepsen/multi-host soak infrastructure; those stay opt-in as today.
- Mutation testing, property-based frameworks, or new dependencies — the
  matrices are hand-written/generated loops inside ExUnit.
- A CI coverage-gate workflow change as a deliverable (see Decision 6);
  gates are recorded locally and documented so CI can adopt them later.
- Rewriting/deleting existing tests except superseding weaker duplicates,
  each called out in tasks.

## Decisions

### 1. Re-baseline before writing any new test

Regenerate coverage (`mix coveralls.json`), run and time the default suite,
and record per-module missed lines, counts, wall time, tags excluded, and
machine/OTP/Elixir versions in `docs/quality-baseline.md` as this change's
baseline section. *Alternative rejected:* trusting the committed report —
its line numbers no longer match the refactored modules. The recorded
baseline is also what resolves the pre-existing dirty tree question: this
change's apply starts from whatever tree the baseline was taken on, and
production-code fixes from the prior change are not re-litigated here.

### 2. Close coverage gaps at the owning layer, with hand-written fakes

Each uncovered branch is tested where it lives: pure domain tests for
`seq`/`election`/`rpc_handler` snapshot-failure and log-write-failure
branches (crafted state + RPC structs, following existing
`rpc_handler_test`/`snapshot_hardening_test` patterns); app/infra tests for
`server_runtime` exit mapping, `transport` exits, distribution
`already_started`, and cluster-setup races using the existing fake styles
(`WalFault.FailingWal`, suspended/killed peers, `:erpc`-style failure
stand-ins in `test/support`). New fakes go in `test/support/`, mirroring
`FaultInjection`/`WalFault`. *Alternatives rejected:* adding a mocking
library (new dependency, contradicts proposal); integration-only tests for
pure branches (slow, flaky, and often cannot reach the branch at all);
test-only `lib/` seams for branches reachable with fakes.

### 3. Two-level message faults; smallest live seam only if needed

- **Level A (default suite, no production change):** deliver crafted,
  duplicated, reordered, delayed-until-released, and stale-term RPCs
  directly at the domain/`RpcHandler` boundary and record applied-state
  outcomes. This deterministically covers duplicate/out-of-order/stale
  semantics.
- **Level B (tagged `:faults`):** live-cluster faults. Partition is modelled
  two ways, labelled honestly: `:sys.suspend` = *unresponsive node* (process
  frozen, timers frozen too); true *network partition* needs messages
  dropped while processes stay alive. Today that is impossible without a
  seam because `Transport` is called directly. Decision: first build the
  partition/crash matrices on suspend/kill; only if a scenario demonstrably
  needs in-flight control (e.g. majority-commits-while-minority-leader-stays-
  alive-and-times-out — the classic split-brain check), add the smallest
  opt-in seam: an application-env hook consulted by `Transport` that defaults
  to nil/pass-through, is documented as test-only, and is itself covered by a
  passthrough test. Anything larger (a transport behaviour/`@callback`
  refactor) is out of scope and becomes a follow-up. *Alternative rejected:*
  always-on dependency injection through every caller — churn across
  `server_runtime` for test-only benefit.

### 4. Corruption and storage-failure matrices are table-driven and small

Extend `WalFault`-style helpers with range/offset-targeted corruption
(header, first payload byte, mid-payload, last byte, beyond-EOF/truncation
points) and equivalent snapshot-file corruption, driven by loops over small
fixtures so each case stays fast. For "disk write fails at stage X", prefer
the failing-stand-in pattern (deterministic `{:error, reason}` at a chosen
stage) over real filesystem sabotage; read-only-directory faults are used
only where the test user is not root (chmod is a no-op for root), guarded
with an explicit skip reason recorded in the baseline doc if unsupported.
Assertions check the spec'd outcomes: committed prefix recovered exactly,
corrupt tail yields no phantom entries, failed durable write is never
acknowledged.

### 5. Edge matrices follow the decision-table precedent

Boundary cases are generated loops (term ∈ {stale, current, future} × RPC
type; index ∈ {empty, first, last, commit, commit+1}; timeout ∈ {0, -1,
oversized}; cluster size ∈ {1, 2, 4, 6}) with one assertion template per
row class: structured result, no hang (bounded wait), no unrelated crash,
state unchanged on rejection. Even sizes exist specifically to pin quorum
arithmetic (`4 → 3`, `6 → 4`). *Alternative rejected:* one-off tests per
bug as before — that is how the current opportunistic coverage arose.

### 6. Tiering reconciled; coverage gate measured on combined tiers

Keep the excluded-by-default tags; classify new heavy in-BEAM fault/chaos
cases under `:faults` (already excluded) and heavy multi-node cases under
`:distributed`. Existing `:chaos` files keep running by default only if the
baseline timing shows they are cheap; if the 600s budget requires it, they
move to `:faults` with the count change recorded in the baseline doc (not
silent). Final coverage is reported two ways: default-suite coverage (must
not regress vs baseline) and combined coverage including `:faults` and
`:distributed` where the environment supports the peers (the ~99% target
applies to the combined number, since excluded-by-default tests legitimately
own some failure lines; `:multi_host` stays out — it needs several hosts).
No `.github/workflows` change in this change: CI adopts the recorded gate
later, avoiding a red multi-host-dependent CI step. *Alternative rejected:*
measuring ~99% on the default suite alone, which would force duplicating
heavy-tier branches into fast tests or marking real branches "defensive".

### 7. Determinism and flake control are harness features, not test prose

Extend `test/support` with: seeded randomness (`CHAOS_SEED` env or ExUnit
seed → `:rand` stream recorded on failure), bounded `assert_eventually`
helpers building on the existing deadline-aware waiting in the codebase
(no bare `Process.sleep` + assert), and `on_exit` cleanup guarantees
(process kill, dir removal, env restore — the pattern `FaultInjection`
already uses). A twice-run gate (two consecutive default runs) plus one
seeded re-run of any randomized tier is part of the final gate; an
intermittent new test is fixed or retagged, never left flaky in default.

### 8. Defect fixes: test-first, minimal, spec-anchored

When a matrix row fails: (a) keep the row as the regression test; (b) fix
the smallest production change satisfying the *existing* capability spec;
(c) if the spec itself is the problem, stop — add a delta to that capability
in this change before touching code (per proposal). Fixes never change
on-disk formats or wire protocol; if one seems to require it, that fix is
split out as a follow-up change and the scenario is left tagged with a
recorded reason. Any externally visible change is **BREAKING** + changelog.

## Risks / Trade-offs

- [Live-cluster fault tests flake under load] → Level-A domain tests carry
  the semantics deterministically; Level-B scenarios assert eventually-style
  outcomes with generous-but-bounded deadlines and are tagged out of the
  default suite; two-consecutive-run gate before declaring done.
- [Coverage gaming: lines touched without meaningful asserts] → each
  gap-closure task names the observable outcome asserted (error tuple,
  applied state, recovered prefix); reviewers reject touch-only tests. The
  ~99% ratchet is a floor, with the fault/edge matrices as the real target.
- [Test seam in `Transport` leaks into production behaviour] → hook defaults
  to nil/no-op, passthrough behaviour covered by existing transport tests,
  seam documented as test-only; if the seam proves unnecessary (Decision 3),
  it is not added.
- [600s budget blown by matrix growth] → baseline timing first; matrices run
  on small fixtures; heavy cells go to `:faults`; budget is a hard gate, so
  the last task may retag/relocate cells rather than exceed it.
- [Baseline conflates with the prior uncommitted refactor change] → Decision
  1 records the exact tree state; this change does not alter that change's
  code except for defects its own new tests expose, each called out.
- [Read-only-dir disk faults silently no-op as root] → prefer failing
  stand-ins; filesystem-sabotage tests skip with recorded reason under root.
- [Even-size / singleton clusters expose real quorum bugs] → that is a
  desired outcome; fixes follow Decision 8, and a genuine spec dispute
  stops that fix for a delta-spec decision.

## Migration Plan

Phased, each phase independently revertible (tests first, fixes with their
tests):
1. Baseline regeneration + recording (docs only).
2. Harness extensions in `test/support/` (+ seam only if Decision 3 triggers).
3. Fault matrices: partition/quorum, crash points, message faults,
   storage corruption/failure, membership races — fast cells first, tagged
   cells after.
4. Edge matrices: sizes, term/index/timeout/config/input boundaries.
5. Remaining uncovered-line closure per fresh baseline, with justifications
   recorded for anything left.
6. Final gates: combined + default coverage, two consecutive default runs
   ≤ 600s each, compile/format, Credo/Dialyzer not above baseline, docs and
   changelog updated.
Rollback: revert individual test/fix commits; no data migration, no on-disk
format change, and no config migration is involved at any phase.

## Open Questions

- None blocking. The reference machine for the 600s budget is whichever
  machine records the baseline; its identity is written into the baseline
  section so later runs are comparable.
