# Architecture Deep-Dive

RaftEx is a pure-functional Raft implementation layered over OTP.

## Layers

- **Domain** (`lib/domain/`): pure logic — election, replication, state machine application. No processes.
- **Infra** (`lib/infra/`): persistence (WAL, segments, snapshots), networking, registry, observability.
- **App** (`lib/app/`): OTP processes — `ServerRuntime` (gen_statem), supervisors, system.
- **Facade** (`lib/raft_ex.ex`): public API.

## Domain server modules

- `RaftEx.Domain.Server` — dispatch entry (`handle_leader/follower`), delegates to:
- `RaftEx.Domain.Server.Accessors` — state accessors and membership helpers.
- `RaftEx.Domain.Server.Queries` — `state_query/2`, `overview/1`, `machine_query/2`.
- `RaftEx.Domain.Server.Commit` — quorum/commit advancement and `fetch_term/2`.
- `RaftEx.Domain.Server.Apply` — committed-entry application pipeline.
- `RaftEx.Domain.Server.RpcHandler` — facade delegating to `.AppendEntries`, `.Snapshot`, `.Heartbeat`, and `.TermAdoption`.
- `RaftEx.Domain.Server.Election` — election and pre-vote logic.

## App runtime modules

- `RaftEx.App.ServerRuntime` — `:gen_statem` state-function callbacks (leader/follower/candidate/pre-vote/receive_snapshot/await_condition), delegating to:
- `RaftEx.App.ServerRuntime.Effects` — domain effect execution.
- `RaftEx.App.ServerRuntime.Batching` — bounded pending-command queue.
- `RaftEx.App.ServerRuntime.SnapshotSend` — snapshot chunk sending and timers.
- `RaftEx.App.ServerRuntime.SenderResolution` — transport envelope peeling and pid→server-id cache.
- `RaftEx.App.Cluster` — form/join/topology orchestration, delegating waits to `RaftEx.App.Cluster.Waiting`; all polling goes through `RaftEx.App.WaitUntil` (deadline-based, monotonic clock).

## gen_statem lifecycle

`RaftEx.App.ServerRuntime` is a `:gen_statem` with states `:follower`, `:candidate`, `:leader`. Transitions are driven by effects returned from the domain layer.

## Effects system

Domain functions return `{new_state, effects}` where effects are tuples like
`{:send_rpc, peer, rpc}`, `{:store_meta, key, value}`, `{:become, :leader}`.
The runtime executes them. This keeps domain logic testable without OTP.

## RPC routing

RPCs are sent via `RaftEx.Infra.Network.Transport` (in-BEAM or distributed).
Replies are routed back to the originating server process.

## Data flow

1. Client calls `RaftEx.process_command/3`.
2. Runtime appends to Raft log (WAL).
3. Leader replicates via AppendEntries.
4. On quorum, commit index advances.
5. Committed entries applied to state machine.
6. Reply sent to client.