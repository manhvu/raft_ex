# test-coverage Specification

## Purpose

Defines the verification contract for the RaftEx test suite: how coverage is
measured and ratcheted, which fault-tolerance and edge scenarios must exist,
how faults are injected deterministically, and how the suite is tiered so
the default run stays fast and reliable.

## Requirements

### Requirement: Fresh coverage baseline recorded before new tests

The change SHALL record a regenerated coverage baseline (overall and
per-module relevant/missed lines), default-suite test count, and default-suite
wall time before adding new tests, and all targets SHALL be measured against
that baseline rather than a previously committed report.

#### Scenario: Baseline recorded at implementation start

- **WHEN** implementation of this change begins
- **THEN** the recorded baseline states overall line coverage, the missed
  lines per module, the default test count, and the default wall time on the
  measuring machine

#### Scenario: Stale report not used as evidence

- **WHEN** the only available coverage report predates the current tree
- **THEN** it is treated as indicative only and regenerated before any gap is
  declared closed

### Requirement: Coverage ratchet with justified remainder

Overall relevant-line coverage SHALL reach at least 97% on the default suite
(amended from ~99% after reaching the provably-reachable ceiling on the
baseline platform), no module SHALL regress in absolute covered lines
(documented exceptions aside), and every remaining uncovered line SHALL
have a recorded justification tied to that line.

#### Scenario: Target met at the final gate

- **WHEN** coverage is regenerated at the end of the change
- **THEN** overall default-suite coverage is at least 97% and every
  remaining uncovered line is covered by a recorded justification

#### Scenario: Uncovered line justified

- **WHEN** a relevant line remains uncovered at the final gate
- **THEN** the results record names the file and line and states why it is
  unreachable or defensive-only

### Requirement: Partition and quorum scenarios

The suite SHALL include deterministic partition scenarios covering minority
and majority partitions at odd and even cluster sizes, verifying that the
minority cannot commit, the majority can commit where a quorum exists, and
all members converge after the partition heals.

#### Scenario: Minority partition cannot commit

- **WHEN** a cluster is partitioned so one side lacks a quorum and a write is
  submitted to that side
- **THEN** the write does not commit on that side and returns or times out
  with an error rather than reporting success

#### Scenario: Majority side commits and heal converges

- **WHEN** the majority side accepts writes during a partition and the
  partition then heals
- **THEN** the majority commits succeed and every member converges to the
  same committed state after catch-up

#### Scenario: Even-sized cluster quorum boundary

- **WHEN** a four- or six-member cluster loses half its members
- **THEN** the remaining side cannot commit until a quorum is restored

### Requirement: Crash, kill, and restart scenarios

The suite SHALL include scenarios that crash or hard-kill processes at
distinct moments — leader during command batching, leader during snapshot
transfer, follower during replication, and WAL/snapshot processes during
recovery — and verify election, catch-up, and durable recovery afterwards,
including repeated crash-restart cycles.

#### Scenario: Leader killed mid-traffic

- **WHEN** the leader process is hard-killed while writes are in flight
- **THEN** a new leader is elected, committed entries are not lost, and
  post-recovery writes succeed

#### Scenario: Repeated crash-restart cycles

- **WHEN** a server is crashed and restarted several times in succession
- **THEN** it rejoins with its durable state intact and converges with the
  cluster without duplicate or corrupted entries

#### Scenario: Follower killed during catch-up

- **WHEN** a lagging follower is killed before catch-up completes and then
  restarted
- **THEN** catch-up resumes and completes without corrupting the log

### Requirement: Message fault scenarios

The suite SHALL be able to drop, delay, duplicate, and reorder RPC messages
per peer deterministically, and SHALL include scenarios for each fault class
plus stale-term messages, verifying no commit is lost, duplicated, or
reordered in the applied state machine.

#### Scenario: Dropped and delayed RPCs

- **WHEN** AppendEntries or vote messages to a peer are dropped or delayed
  beyond a heartbeat interval
- **THEN** the cluster still commits through a quorum and the affected peer
  catches up once faults stop

#### Scenario: Duplicated and reordered messages

- **WHEN** RPCs are delivered twice or out of order
- **THEN** entries are applied exactly once in log order and acknowledgements
  do not advance commit incorrectly

#### Scenario: Stale-term message rejected

- **WHEN** a message carrying an older term arrives after a newer term is
  established
- **THEN** it does not disrupt the current leader, term, or committed state

### Requirement: Storage corruption and failure scenarios

The suite SHALL include storage fault scenarios corrupting or failing durable
state at multiple points — torn WAL tail, flipped WAL header/payload bytes,
truncated WAL segment, garbage suffix, corrupt or truncated snapshot, and
write failures at each WAL stage — verifying recovery behaviour matches the
`write-ahead-log` and `snapshots` specifications and never reports silent
success for a failed durable write.

#### Scenario: Torn or corrupted WAL tail recovers committed prefix

- **WHEN** the WAL tail is truncated mid-record or has flipped bytes after
  the committed prefix and the server restarts
- **THEN** committed entries are recovered exactly and the corrupt tail does
  not produce phantom entries

#### Scenario: Corrupt snapshot is reported, not installed silently

- **WHEN** a snapshot offered for installation or recovery is corrupt or
  truncated
- **THEN** the failure is reported as an error and the member does not claim
  to hold snapshot state it does not hold

#### Scenario: Durable write failure surfaces as error

- **WHEN** a WAL append, truncation rewrite, or snapshot write fails
- **THEN** the caller receives a structured error and the entry is not
  acknowledged as committed

### Requirement: Membership and leadership race scenarios

The suite SHALL include scenarios where membership changes and leadership
changes race faults — add/remove during an election, removal of a lagging or
partitioned member, leader loss during a membership change, and promotion of
a member that has not caught up.

#### Scenario: Membership change during election

- **WHEN** a member is added or removed while an election is in progress
- **THEN** exactly one membership outcome is established durably and the
  cluster converges on the same membership view

#### Scenario: Lagging member not promoted prematurely

- **WHEN** a member that has not caught up to the commit index is promoted
  toward voter
- **THEN** promotion waits for catch-up or fails with an error, and quorum
  arithmetic stays correct

### Requirement: Boundary state scenarios

The suite SHALL pin boundary behaviour for cluster sizes (1, 2, 4, 6), log
indices (empty log, single entry, last-log and commit boundaries), and terms
(stale, current, future on each RPC type). Each case SHALL assert a
structured outcome, never a hang or silent corruption.

#### Scenario: Entry at the commit boundary applied once

- **WHEN** replication delivers the entry exactly at the commit-index
  boundary, including after a concurrent snapshot
- **THEN** that entry is applied exactly once and no neighbour is skipped
  or double-applied

#### Scenario: Single-member and two-member clusters

- **WHEN** commands are submitted to one-member and two-member clusters
- **THEN** the single member commits alone and the two-member cluster
  commits only with both members, per quorum rules

### Requirement: Invalid and extreme input scenarios

The suite SHALL pin behaviour for zero, negative, and oversized timeouts,
invalid configuration values, empty and oversized commands/entries,
duplicate start/join/delete operations, unknown identifiers, and
empty-range sequence operations. Each case SHALL assert a structured
outcome with durable state unchanged on rejection.

#### Scenario: Zero or negative timeout handled

- **WHEN** a wait or election-related timeout is configured or passed as
  zero or negative
- **THEN** the operation returns promptly with a structured result instead
  of hanging or crashing

#### Scenario: Oversized and empty inputs rejected or handled

- **WHEN** an empty command or an oversized command/entry/snapshot chunk is
  submitted
- **THEN** the outcome is a structured error or a correct round-trip, as
  specified for that input class, with durable state unchanged on rejection

### Requirement: Deterministic fault injection

Fault injection SHALL be deterministic or explicitly seeded, SHALL use
bounded waits and timeouts (no unbounded sleeps or polling), and SHALL clean
up processes, files, registrations, and environment changes on exit — pass
or fail — so a fault test that fails leaves no residue for later tests.

#### Scenario: Seeded chaos run reproduces

- **WHEN** a randomized chaos scenario is run twice with the same seed
- **THEN** both runs inject the same fault sequence and reach the same
  pass/fail outcome

#### Scenario: Failed fault test leaves no residue

- **WHEN** a fault-injection test fails mid-scenario
- **THEN** its processes are stopped, its data directories removed, and
  subsequent tests in the same run are unaffected

### Requirement: Tiered execution and default-suite budget

New tests SHALL be classified so the default `mix test` run contains only
fast deterministic cases, while heavy multi-node, multi-host, and soak cases
run only under the existing opt-in tags (`:distributed`, `:multi_host`,
`:faults`, `:chaos`). The default run SHALL finish within 600 seconds on the
reference machine, and the way to run each tier SHALL be documented.

#### Scenario: Default run excludes heavy tiers

- **WHEN** `mix test` is run with no include flags
- **THEN** `:distributed`, `:multi_host`, and `:faults` cases are excluded
  and the run completes within 600 seconds

#### Scenario: Opt-in tier runnable explicitly

- **WHEN** the documented include flag for a tier is supplied
- **THEN** that tier's cases run and their results are reported separately
  from the default count

### Requirement: Defects exposed by new tests are fixed test-first

A defect exposed by a new scenario SHALL be fixed with the failing scenario
landed as its regression test; fixes SHALL NOT introduce new features,
wire-protocol changes, or on-disk format changes, and any fix that changes
an externally visible contract SHALL be marked BREAKING and recorded in the
changelog before implementation proceeds.

#### Scenario: New failing scenario drives a minimal fix

- **WHEN** a new fault or edge scenario fails against current code
- **THEN** the scenario is kept as a regression test and the smallest fix
  that satisfies the existing specification makes it pass

#### Scenario: Spec conflict stops and escalates

- **WHEN** satisfying a scenario would require changing an existing
  capability specification rather than the code
- **THEN** work on that fix stops until the specification change is recorded
  as a delta in this change

### Requirement: Suite stability under repetition

The default suite SHALL pass on repeated runs without new flaky failures
attributable to this change; any intermittency discovered SHALL be either
fixed (bounded waits, determinism) or moved to a tagged tier with the reason
recorded, not left intermittently failing in the default run.

#### Scenario: Repeated default runs stable

- **WHEN** the default suite is run at least twice in succession at the
  final gate
- **THEN** both runs pass with the same test count and no intermittency from
  newly added tests
