# Error Handling Specification

## Purpose

Defines the cross-cutting error contract for RaftEx: functional failures are propagated as structured, staged errors instead of being swallowed, converted to success, or left to hang the caller.

## ADDED Requirements

### Requirement: Functional failures propagate as structured errors

When a functional operation fails (durable write, replication, transport, membership, startup, or command submission), the affected caller SHALL receive `{:error, reason}` where `reason` identifies the failing stage and the underlying cause, and the operation SHALL NOT report success.

#### Scenario: Durable write failure reaches the caller

- **GIVEN** a WAL write that fails with a filesystem error
- **WHEN** a command submission triggers that write
- **THEN** the submitting caller receives an error naming the append/write stage and the command is not acknowledged as stored

#### Scenario: Transport failure reaches the caller

- **GIVEN** a peer that cannot be reached over the transport
- **WHEN** an operation depending on that peer is attempted
- **THEN** the caller receives an error naming the transport stage instead of a hang or a timeout with no reason

### Requirement: No silent success

A failure SHALL NOT be caught and converted to `:ok`, a bare success reply, or an empty/nil result on any functional path, and SHALL NOT be discarded by ignoring the return value of an operation whose result the caller depends on.

#### Scenario: Ignored persistence result is not treated as success

- **GIVEN** a persistence operation whose result indicates failure
- **WHEN** the calling code handles that result
- **THEN** the failure is propagated to that function's caller rather than treated as success

#### Scenario: Exception in a worker is not swallowed as success

- **GIVEN** a runtime callback or worker that raises or exits abnormally
- **WHEN** the failure is caught by a supervising or handling layer
- **THEN** the affected caller receives an error or the process is restarted under supervision, and the failure is not reported as a successful reply

### Requirement: Failures are observable

Every propagated or internally handled failure SHALL be logged with its stage and cause and SHALL increment a counter or error metric, so an operator can detect and attribute failures without reading source code.

#### Scenario: Propagated failure is logged and counted

- **GIVEN** an operation that fails and returns an error
- **WHEN** the failure occurs
- **THEN** a log record naming the stage and cause is emitted and the error counter for that stage increases by one

#### Scenario: Internally retried failure is visible before retry

- **GIVEN** a transient failure that the system retries internally
- **WHEN** the first attempt fails
- **THEN** the failure is logged and counted before the retry, even if a later attempt succeeds

### Requirement: Best-effort operations are explicitly bounded

An operation MAY remain non-fatal only if it is genuinely best-effort (its failure cannot affect durability, correctness, or a caller's result) and that classification is documented at its call site; such failures SHALL still be logged and counted.

#### Scenario: Documented best-effort failure stays non-fatal but visible

- **GIVEN** a documented best-effort housekeeping operation (for example a metrics or checkpoint side effect)
- **WHEN** that operation fails
- **THEN** the caller continues, but the failure is logged and counted and no success value is fabricated for the failed operation itself

#### Scenario: Undocumented swallow is a contract violation

- **GIVEN** a failure on a path whose result affects durability, replication, or a caller-visible reply
- **WHEN** that failure is caught
- **THEN** it is propagated per this capability and is not classified as best-effort

### Requirement: Structured reason shape is stable and documented

Public error reasons SHALL have a documented, stable shape that names the failing stage, and the same failure SHALL produce the same reason shape from every entry point that can surface it.

#### Scenario: Same stage, same shape

- **GIVEN** a WAL append failure surfaced through the facade and through a direct persistence caller
- **WHEN** each caller receives its error
- **THEN** both reasons identify the append stage in the documented shape, differing at most in caller-specific context

#### Scenario: Reasons are documented for callers

- **GIVEN** a caller integrating against the `RaftEx` facade
- **WHEN** the caller reads the public documentation
- **THEN** the documented error reasons for startup, command submission, and cluster operations enumerate the normalized stage names
