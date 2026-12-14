# Write-Ahead Log Specification Delta

## MODIFIED Requirements

### Requirement: WAL error propagation

A WAL write, sync, truncate, rotation, or recovery failure SHALL be reported to the caller, SHALL NOT be swallowed or converted to success, and SHALL leave the WAL in a state from which recovery can proceed.

#### Scenario: Sync failure reported

- **GIVEN** a WAL whose sync returns an error
- **WHEN** a synchronous append runs
- **THEN** the caller receives an error and the entries are not acknowledged as durable

#### Scenario: Failure does not wedge the writer

- **GIVEN** a WAL that experienced a transient write failure
- **WHEN** the next append runs after the failure clears
- **THEN** the WAL accepts the append and the server does not remain permanently blocked

## ADDED Requirements

### Requirement: WAL failures are staged, logged, and counted

A WAL failure SHALL be reported as a structured `{:error, reason}` naming the failing WAL stage and cause, SHALL be logged and counted, and SHALL NOT be hidden by discarding a persistence result. BREAKING: reason shapes are normalized.

#### Scenario: Truncate or rotation failure reported, not hidden

- **GIVEN** a WAL whose truncation or rotation fails
- **WHEN** the truncation or rotation is invoked
- **THEN** the caller receives a structured error naming that stage, the failure is logged and counted, and the WAL on disk still recovers to the last valid record

#### Scenario: Sync failure names its stage

- **GIVEN** a WAL whose sync returns an error
- **WHEN** a synchronous append runs
- **THEN** the caller receives a structured error naming the sync stage and the entries are not acknowledged as durable
