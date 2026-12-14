# Raft Startup Specification Delta

## MODIFIED Requirements

### Requirement: Startup result

`RaftEx.start/1` and `RaftEx.start_in/1` SHALL start the default system and return `:ok` on success or a structured `{:error, reason}` naming the failing startup stage and cause when the application, system, or a server cannot start; they SHALL NOT hide a startup failure, report success for a partially started system, or crash the caller for an expected startup failure. BREAKING: reason shapes are normalized; callers matching on previous ad-hoc reasons must update.

#### Scenario: Successful start

- **GIVEN** a writable data directory
- **WHEN** a caller invokes `RaftEx.start_in/1`
- **THEN** the call returns `:ok` and the default system is running

#### Scenario: Failure reported

- **GIVEN** a data directory that cannot be created
- **WHEN** a caller invokes `RaftEx.start_in/1`
- **THEN** the call returns a structured error naming the startup stage and the cause

#### Scenario: Partial start is not reported as success

- **GIVEN** a system where the application starts but a server fails to start
- **WHEN** a caller invokes `RaftEx.start/1`
- **THEN** the call returns a structured error for the failing server stage and does not report `:ok`
