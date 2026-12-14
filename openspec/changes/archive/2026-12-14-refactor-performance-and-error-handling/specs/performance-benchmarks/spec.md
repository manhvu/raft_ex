# Performance Benchmarks Specification Delta

## ADDED Requirements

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
