# Command Submission Specification Delta

## MODIFIED Requirements

### Requirement: Submission failure reporting

When a command cannot be durably appended, the leader SHALL return a structured `{:error, reason}` — naming the failing stage and cause per the error-handling capability — to every affected caller, and SHALL NOT acknowledge success, advance the log as if the command were stored, swallow the failure as `:ok`, or leave the caller to hang or time out without an error. BREAKING: reason shapes are normalized; callers matching on previous ad-hoc reasons must update.

#### Scenario: WAL write failure

- **GIVEN** a leader whose WAL write fails
- **WHEN** a command is submitted
- **THEN** the caller receives a structured error naming the append stage and the command is not reported as appended

#### Scenario: Batched callers all fail

- **GIVEN** several callers batched into one append
- **WHEN** that append fails
- **THEN** every caller in the batch receives the structured error for that append

#### Scenario: Failure is never silent success or a bare timeout

- **GIVEN** a submission path whose append, replication, or reply routing fails
- **WHEN** the failure occurs
- **THEN** the affected caller receives the structured error promptly and no caller receives a success reply for the failed command
