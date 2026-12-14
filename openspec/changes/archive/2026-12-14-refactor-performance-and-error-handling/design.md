# Design

## Context

See `proposal.md` for motivation and the delta specs for the required
behaviour. Current constraints that shape this design, from the code:

- Layering is load-bearing and stays (`guides/architecture.md`): `lib/domain/`
  is pure logic returning `{state, effects}`, `lib/app/` owns the
  `:gen_statem` runtime that executes effects, `lib/infra/` owns processes
  (WAL, segments, transport, metrics ETS), `lib/raft_ex.ex` is the facade.
  Any split must preserve "domain never performs IO/logging; runtime does".
- The oversized modules mix several responsibilities each: `Domain.Server`
  (2,541 lines) interleaves leader/follower/candidate dispatch, queries,
  commit advancement, apply, membership accessors, and checkpointing;
  `App.ServerRuntime` (2,238) interleaves per-state callbacks, command
  batching, effect execution, and snapshot sending; `Persistence.Log`
  (1,345) interleaves reads/fold, snapshot/checkpoint, config persistence,
  and segment delegation; `LogWal` (1,228) interleaves its client API, the
  GenServer callbacks, and file codec/rotation/truncation; `RpcHandler`
  (1,008) handles every RPC type in one module.
- Error handling today is site-by-site: dozens of `rescue`/`catch` blocks,
  many returning a bare `:ok` (10 in `server_runtime.ex`, 6 in `log.ex`),
  plus Dialyzer's 73 `unmatched_return` warnings — ignored results are the
  same defect in another form.
- `lib/app/cluster.ex` waits with fixed sleeps (`:timer.sleep(200)` after
  starting servers, 100–200 ms recursive polls for membership/leader), and
  the budget arithmetic is handrolled per loop (`timeout - 200` can overshoot
  or go negative asymmetrically).
- The bench suite (`bench/scenarios.ex`, `scripts/bench.exs`) and the
  quality baseline (`docs/quality-baseline.md`: 150 Dialyzer warnings,
  Credo strict red pre-existing) already exist as measurement harnesses;
  `mix precommit` and `mix quality.ci` aliases are the intended gates.
- Existing specs already require error reporting on the WAL, submission,
  and startup paths; this change strengthens "reported" to "structured,
  staged, logged, and counted" and makes the implementation match.

## Goals / Non-Goals

**Goals:**

- Every `lib/` module ends with a single cohesive responsibility; the five
  >1,000-line modules are split along the seams already visible in their
  function groupings, with the domain/app/infra layering and effects
  pattern unchanged.
- Every functional failure propagates a normalized staged error to its
  caller; the only non-fatal failures are documented best-effort sites that
  still log and count.
- Characterization tests pin behaviour before each move; the refactor is
  done in reviewable per-module phases, never as one big-bang rewrite.
- Post-change evidence: full suite green, `mix precommit` green (including
  Credo strict), Dialyzer/Credo counts strictly below baseline with no new
  categories, bench gate at 10% passing with at least one recorded,
  attributed improvement.

**Non-Goals:**

- No new Raft features, no wire-protocol or RPC-type changes, no WAL or
  snapshot on-disk format changes, no new runtime dependencies.
- No public facade function renames/removals; only error reasons change
  (BREAKING, per proposal).
- Not chasing a specific absolute throughput number; the bar is
  no-regression vs baseline plus a proven improvement on a measured hotspot.

## Decisions

### Decision 1: Phased strangler moves, characterization first

Each module is refactored in its own phase: (1) write characterization
tests against the current public/internal behaviour, run them green on
unmodified code; (2) extract/split with behaviour-preserving moves,
keeping the old module as a thin delegating facade where callers/tests
reference it; (3) repoint callers; (4) remove the shim only when nothing
references it. Phases are independently committable and revertible.

Alternatives considered: big-bang rewrite of `lib/` in one pass (rejected:
unreviewable, and a semantics drift would be indistinguishable from the
hundreds of simultaneous moves); sequential opportunistic cleanup during
feature work (rejected: this debt is what the quality-baseline policy
already deferred twice, and the user scoped a dedicated full refactor).

### Decision 2: Normalized error shape `{:error, {stage, cause}}`

All functional failures surface as `{:error, {stage, cause}}` where
`stage` is an atom from a documented registry (e.g. `:wal_append`,
`:wal_sync`, `:wal_truncate`, `:transport_send`, `:startup`,
`:command_append`, `:membership`, `:snapshot_install`) and `cause` is the
original error term. The registry lives in one place (facade docs +
`@moduledoc` of the error helper) and is enumerated in the changelog.

- Domain code only *constructs* `{stage, cause}` tuples — it never logs,
  counts, or raises — preserving purity; the app/infra boundary that
  receives the tuple logs, increments the per-stage counter, and replies
  or returns the error.
- Two shared helpers, one per layer that needs them: a pure
  `wrap(stage, result)` for domain/persistence return values, and an
  effectful `report(stage, cause)` at runtime boundaries that logs +
  counts and returns the normalized tuple. Existing ad-hoc reasons are
  mapped onto stages during the audit; the mapping table is a task
  deliverable reviewed before code changes that surface it.

Alternatives considered: exception structs / `{:error, %RaftEx.Error{}}`
(richer, but a bigger break for every pattern match and serializes poorly
across `:erpc`; rejected); plain atom reasons (current, ambiguous across
stages and entry points — the defect being fixed); keyword-list reasons
(status-quo-plus, no ordering/type benefit over the tuple).

### Decision 3: Every rescue/catch/ignored return gets an explicit verdict

The audit produces an inventory of every `rescue`/`catch` block and every
Dialyzer `unmatched_return` site in `lib/`, each classified:

1. **Functional → propagate** the normalized error (and log/count at the
   boundary). Includes WAL writes/syncs, transport sends, membership RPCs,
   startup/recovery steps, and any result a caller depends on.
2. **Best-effort → keep non-fatal** only where failure cannot affect
   durability, correctness, or a caller-visible result (metrics updates,
   checkpoint housekeeping). The site carries a comment stating why it is
   best-effort, and still logs + counts. Metrics-store failures are the
   canonical exception that must not log through the same failing store.
3. **Supervision → restart** where the correct response is process restart
   under the existing supervisors rather than an error reply (gen_statem
   callback crashes); the crash is logged by OTP and counted, and callers
   awaiting a reply get the normalized error via the existing
   reply-on-failure paths — never a fabricated success.

No site may remain as a bare `_ -> :ok` catch-all. Dialyzer's
`ignore_warnings` file is not used to hide verdicts 1–2; suppression is
only for documented false positives.

### Decision 4: Split targets follow existing function groupings

Target boundaries (final names may adjust during apply, facades preserved):

- `Domain.Server`: dispatch (`handle_leader/follower/candidate`) stays as
  the entry module; extract query handling (`state_query`, consistent
  queries), commit advancement/quorum, apply pipeline, and
  membership/accessor helpers into sibling domain modules operating on the
  same state map. `election.ex` and `rpc_handler.ex` keep their roles;
  `RpcHandler` splits per RPC family (append, snapshot, heartbeat, term
  adoption).
- `App.ServerRuntime`: split by state-callback group (leader/follower/
  candidate/pre_vote), command batching, effect execution, and
  snapshot-send loops, coordinated through the existing state struct/map.
- `Persistence.Log`: extract read/fold (`fetch_term`, `fold`, sparse/
  partial reads), snapshot+checkpoint lifecycle, and config
  read/write into sibling modules; segment delegation stays behind `Log`.
- `Persistence.LogWal`: separate client API, GenServer callbacks, and the
  on-disk codec (encode/CRC/recover/truncate-rewrite/rotation).
- `App.Cluster`: extract join/membership/leader waiting (Decision 5).

Soft budget: no module over ~800 lines afterwards unless a single
responsibility genuinely requires it, recorded in the phase notes.
`mix.exs` `elixirc_paths` and docs groups are updated with any new module
discovered by the compiler, not hand-maintained lists beyond that.

### Decision 5: Deadline-based waiting replaces fixed sleeps

One helper (app layer) owns waiting: `wait_until(deadline_ms, poll_ms, fun)`
checks immediately, then polls on a monotonic-clock deadline, returning
`{:ok, value}` or a staged `{:error, {:wait_timeout, last_result}}`. All
`cluster.ex` loops (seed reachability settling, membership confirmation,
server readiness, leader wait, leader lookup retries) are rewritten onto
it, deleting the unconditional `:timer.sleep(200)` after server start and
the handrolled `timeout - 200` arithmetic. Condition-met latency drops
from "up to one poll interval + fixed sleeps" to "next poll", which is the
designated proven-win hotspot: a unit test asserts the wait returns
without consuming a full fixed sleep when the condition is already true,
and before/after wall-clock timings for a local join are recorded.

Timeouts remain caller-configured and bounded exactly as today; no new
event/PubSub subscription is introduced (rejected: larger surface, and
membership/leader state has no existing broadcast to subscribe to — the
helper is the seam if that changes later).

### Decision 6: Profile-guided performance fixes, bench-gated

Candidates are verified with the existing scenarios, not assumed:
cluster join/wait latency (Decision 5, expected win), plus re-measuring
the paths the hardening pass optimized (`log_fold`, `replication_batch`,
`wal_recovery`, `apply_committed`, `command_*`) after each phase to catch
refactor-induced regressions early. A micro-optimization (e.g. narrowing
`Log.fetch_term` segment probes, avoiding per-peer batch rebuilds in
`make_rpcs`, recovery decode) is adopted only if its scenario improves or
stays within noise *and* the compare gate passes; otherwise reverted and
noted. Baseline is re-recorded on the target machine at the end
(`mix run scripts/bench.exs --record`) and `docs/performance.md` updated
with machine/runtime/revision, per the existing spec.

### Decision 7: Quality ratchet via existing gates, not new tooling

No new dependencies. Final acceptance runs `mix precommit` (compile
warnings-as-errors, format, Credo strict, tests) and `mix dialyzer`,
comparing counts to the recorded baseline in `docs/quality-baseline.md`.
Fixes address root categories: `unmatched_return` via Decision 3 verdicts,
`contract_supertype`/specs by tightening typespecs to match the (now
narrower) error returns, `no_return`/`unused_fun` by removing or wiring
dead helpers found during splits. Credo refactoring opportunities in
touched code are fixed as part of each phase rather than at the end, so
the strict gate goes green incrementally per phase.

## Risks / Trade-offs

- [Semantics drift during splits: a moved clause changes behaviour
  subtly] → Characterization tests per phase (Decision 1); moves are
  verbatim where possible; full suite + chaos/distributed tests run per
  phase, not only at the end.
- [Error propagation crashes callers that survived swallowed failures,
  e.g. gen_statem callbacks or cluster waits] → Each converted site lists
  its caller in the inventory and the caller's new error handling is part
  of the same phase; supervision verdicts (Decision 3.3) keep restart
  semantics where replying is impossible.
- [Full-codebase scope makes the change long and mid-flight priorities
  shift] → Phases are independently valuable and revertible; stopping
  after any phase leaves the tree green with a smaller, recorded baseline.
- [Bench variance produces false regressions/wins] → Same machine and
  arguments pre/post, 10% threshold, warm-up iterations already in the
  harness; only claim the Decision-5 win (also unit-asserted), treat
  noise-level scenario moves as neutral with a recorded note.
- [Dialyzer PLT cost and Credo-strict churn tempt suppression] →
  Decision 3 forbids hiding verdicts in ignore files; residual findings
  must be listed with rationale in `docs/quality-baseline.md`.
- [BREAKING reasons break downstream pattern matches] → Acknowledged and
  accepted by the user; mitigated by the stage registry, facade docs, and
  a changelog migration section mapping old ad-hoc reasons to stages.

## Migration Plan

1. Phase 0: record baseline (tests, bench, Dialyzer/Credo counts); land
   characterization tests; land the error-stage registry + mapping table.
2. Phases 1..N per module group (domain server → runtime → persistence →
   cluster/app → facade error shapes last, so BREAKING surface changes in
   one reviewed step). Each phase: characterization green → move →
   error-verdict conversion → suite + bench quick-compare → gate status
   recorded.
3. Final phase: full `mix precommit`, `mix dialyzer`, bench compare at
   10% + re-record baseline on target machine, update
   `docs/quality-baseline.md` and `docs/performance.md`, changelog with
   BREAKING migration notes.
4. Rollback: revert the offending phase commit(s); because on-disk formats
   and wire types never change, no data migration or downgrade handling is
   needed at any point. Earlier phases can remain landed independently.

## Open Questions

- Exact stage-atom list and old-reason→stage mapping: to be fixed by the
  Phase 0 inventory task; the spec requires only that reasons name a
  stage, so this does not change scope or tasks.
- Final names for extracted modules: settled during apply within the
  Decision 4 boundaries; no spec impact.
- Whether any Dialyzer residual is genuinely unavoidable: answered by the
  final run and recorded per the ratchet requirement; tasks already
  include the fallback (record with rationale) rather than assuming zero.
