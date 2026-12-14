# Observability Specification Delta

## ADDED Requirements

### Requirement: Handled failures are logged and counted

A failure that is handled internally instead of propagated — including every remaining best-effort operation — SHALL emit a log record identifying the stage and cause and SHALL increment an error counter attributable to that stage.

#### Scenario: Best-effort failure is visible

- **GIVEN** a documented best-effort operation that fails
- **WHEN** the failure is caught and execution continues
- **THEN** a log record naming the stage and cause is emitted and the corresponding error counter increases

#### Scenario: Retried failure is visible on each attempt

- **GIVEN** an operation that fails transiently and is retried
- **WHEN** an attempt fails
- **THEN** the failure is logged and counted for that attempt, whether or not a later attempt succeeds

### Requirement: Error counters are per-stage and readable

Error counters SHALL be keyed by the failing stage so operators can distinguish persistence, transport, replication, and runtime failures, and SHALL be readable through the existing metrics surface.

#### Scenario: Stage attribution

- **GIVEN** one WAL failure and one transport failure
- **WHEN** metrics are read after both failures
- **THEN** each stage's counter reflects only its own failures
