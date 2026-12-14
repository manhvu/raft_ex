# Performance Benchmarks Specification

## Purpose

Defines a repeatable benchmark suite that measures RaftEx hot paths, records comparable baselines, and reports regressions so performance work can be validated with evidence.

## Requirements

### Requirement: Benchmark scenarios

The suite SHALL measure WAL append, log fold, committed-entry apply, WAL recovery, replication batch construction, query handling, end-to-end command processing, follower catch-up, WAL truncation, and snapshot transfer, and SHALL report each scenario separately.

#### Scenario: All scenarios run

- **GIVEN** a clean checkout with dependencies installed
- **WHEN** the benchmark suite runs without arguments
- **THEN** every scenario executes and a result row is printed for each one

#### Scenario: Scenario selection

- **GIVEN** a caller who names one scenario
- **WHEN** the suite runs
- **THEN** only that scenario executes

### Requirement: Isolated runs

Each benchmark run SHALL use a fresh temporary data directory and SHALL remove it afterward, so results are not affected by prior runs.

#### Scenario: Repeated runs start clean

- **GIVEN** a completed benchmark run
- **WHEN** the suite runs again
- **THEN** it starts with empty WAL and snapshot directories

### Requirement: Stable measurement

The suite SHALL perform warm-up iterations before measuring, SHALL use a fixed input size and seed, and SHALL report the iteration count, elapsed time, and a throughput or latency figure for each scenario.

#### Scenario: Reported figures are reproducible

- **GIVEN** two runs on the same machine with the same arguments
- **WHEN** their reports are compared
- **THEN** each scenario reports the same iteration count and input size, and throughput figures are within normal run-to-run variance

### Requirement: Baseline recording

The suite SHALL write results to a versioned baseline file containing the scenario name, metrics, input size, timestamp, and the source revision.

#### Scenario: Baseline written

- **GIVEN** a benchmark run with baseline recording enabled
- **WHEN** the run completes
- **THEN** the baseline file contains one entry per scenario with its metrics and the current source revision

### Requirement: Regression comparison

The suite SHALL support comparing a run against a recorded baseline, SHALL report the percentage change per scenario, SHALL verify that each scenario used its configured input, and SHALL exit non-zero when a scenario exceeds a configurable regression threshold.

#### Scenario: Improvement reported

- **GIVEN** a baseline and a run whose WAL append throughput is higher
- **WHEN** comparison runs
- **THEN** the report shows a positive throughput change for that scenario and the suite exits successfully

#### Scenario: Regression fails the run

- **GIVEN** a baseline and a run whose recovery time exceeds the configured threshold
- **WHEN** comparison runs
- **THEN** the report marks the scenario as a regression and the suite exits non-zero

#### Scenario: Misconfigured scenario fails

- **GIVEN** a scenario configured to build 100-entry batches
- **WHEN** the implementation builds one-entry batches
- **THEN** the scenario reports a configuration error and the suite exits non-zero

### Requirement: Documented results

Recorded baseline results SHALL be documented alongside the command used to produce them, the machine and runtime versions, and the source revision, and the documentation SHALL explain any scenario that regressed.

#### Scenario: Results are traceable

- **GIVEN** a recorded baseline
- **WHEN** a reader opens the performance documentation
- **THEN** the command, machine, runtime versions, source revision, and result table are present

#### Scenario: Regression is explained

- **GIVEN** a baseline comparison in which one scenario regressed
- **WHEN** a reader opens the performance documentation
- **THEN** the regression is called out with its cause or an explicit follow-up

### Requirement: End-to-end command benchmark

The suite SHALL measure command processing from client submission through durable append, replication, commit, and reply, for a single server and for three- and five-server clusters, with sequential and concurrent clients.

#### Scenario: Single-server command latency

- **GIVEN** a single-server cluster
- **WHEN** one client submits commands sequentially
- **THEN** the suite reports throughput and per-command latency for the full path

#### Scenario: Concurrent clients

- **GIVEN** a three-server cluster
- **WHEN** multiple clients submit commands concurrently
- **THEN** the suite reports throughput and latency under concurrency

### Requirement: Follower catch-up benchmark

The suite SHALL measure how long an idle leader takes to bring a lagging follower from a known index to the leader's last index without new client commands.

#### Scenario: Lagging follower catches up

- **GIVEN** a leader with 10,000 entries and an idle client
- **WHEN** a follower starts at index 1
- **THEN** the suite reports the time and batches needed to reach the leader's last index

### Requirement: WAL truncation benchmark

The suite SHALL measure prefix and suffix truncation on a large WAL, SHALL verify the file size after truncation, and SHALL verify recovery returns only the retained entries after a restart.

#### Scenario: Truncation measured and verified

- **GIVEN** a WAL with 100,000 records
- **WHEN** the truncation scenario runs
- **THEN** it reports truncation latency, the resulting file size, and a successful recovery of the retained range

### Requirement: Snapshot transfer benchmark

The suite SHALL measure snapshot transfer for a snapshot larger than one chunk, SHALL exercise the first, middle, and last chunk paths, and SHALL verify the follower installs the complete snapshot.

#### Scenario: Multi-chunk transfer measured

- **GIVEN** a snapshot larger than the configured chunk size
- **WHEN** the snapshot transfer scenario runs
- **THEN** it reports transfer time and chunk count, and the follower's state matches the leader's snapshot

### Requirement: Pre-change baseline before refactoring

Before code is moved, split, or optimized, the current revision SHALL be measured and recorded: the full test suite result, a benchmark run recorded to the versioned baseline, and Dialyzer and Credo finding counts by category.

#### Scenario: Baseline recorded before any move

- **GIVEN** the unmodified codebase at the change's starting revision
- **WHEN** baseline capture runs
- **THEN** test counts, per-scenario benchmark figures, and Dialyzer/Credo counts are recorded in the change's working notes and the quality-baseline document

#### Scenario: Refactor step cannot start without a baseline

- **GIVEN** no recorded baseline for the starting revision
- **WHEN** a refactor or optimization step is proposed
- **THEN** the step is blocked until the baseline exists

### Requirement: Characterization and regression coverage precedes moves

Behaviour that a refactor step touches SHALL be pinned by automated tests covering the current externally observable behaviour before that step's code is moved or rewritten, including known silent-failure paths.

#### Scenario: Behaviour pinned before a module split

- **GIVEN** a module about to be split by responsibility
- **WHEN** the split begins
- **THEN** characterization tests for its election, replication, query, and error behaviours exist and pass on the unmodified code

#### Scenario: Silent failure pinned before conversion

- **GIVEN** a path that currently swallows a failure
- **WHEN** characterization tests are written for it
- **THEN** a test records the current observable outcome, and a paired regression test records the new propagated-error outcome required by the error-handling capability

### Requirement: No-regression gate with a recorded improvement

At the end of the change, the benchmark suite compared against the pre-change baseline SHALL show no scenario regressed beyond the configured 10% threshold, and SHALL show at least one hotspot scenario improved, with the improvement and its cause recorded.

#### Scenario: Gate passes with a proven win

- **GIVEN** a pre-change baseline and a post-change benchmark run on the same machine with the same arguments
- **WHEN** the comparison gate runs at the 10% threshold
- **THEN** it exits successfully, no scenario is marked regressed, and at least one scenario reports an improvement attributed to a named change

#### Scenario: Regression beyond threshold fails the change

- **GIVEN** a post-change run whose scenario throughput drops beyond the threshold
- **WHEN** the comparison gate runs
- **THEN** it exits non-zero and the change is not complete until the regression is fixed or explicitly explained with a follow-up

### Requirement: Static-analysis ratchet

Dialyzer and Credo findings SHALL strictly decrease over the change, SHALL NOT introduce any new warning category, and any residual findings SHALL be recorded with counts by category and rationale in the quality-baseline document.

#### Scenario: Counts only move down

- **GIVEN** the recorded pre-change Dialyzer and Credo counts
- **WHEN** the final static-analysis run completes
- **THEN** each count is lower than its baseline (or zero), no new category appears, and `mix precommit` passes including Credo strict

#### Scenario: Residual debt is explicit

- **GIVEN** findings that remain after the refactor
- **WHEN** the quality-baseline document is updated
- **THEN** it lists the residual counts by category, why each remains, and the command that reproduces them
