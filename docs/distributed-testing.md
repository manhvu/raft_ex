# Distributed testing

RaftEx ships an opt-in distributed test suite tagged `:distributed`. It spawns
separate BEAM nodes via `:peer` and runs consensus/snapshot scenarios across
them.

## Running

Distributed tests require a named (distributed) node:

```bash
elixir --sname raft_test_node -S mix test --include distributed
```

By default (`mix test`) they are excluded, so CI and local runs stay fast and
deterministic.

## Test tiers

| Tier | Invocation | Default run |
|---|---|---|
| Default (fast, deterministic) | `mix test` | included |
| Faults (crash/partition/membership matrices, in-BEAM) | `CHAOS_SEED=917690 mix test --seed 917690 --include faults test/integration/crash_restart_matrix_test.exs test/integration/membership_races_test.exs test/integration/partition_quorum_matrix_test.exs` | excluded (`:faults`) |
| Distributed (real `:peer` nodes) | `elixir --sname raft_test_node -S mix test --include distributed` | excluded (`:distributed`) |
| Multi-host | `RAFT_EX_HOSTS=... elixir --sname raft_test_node -S mix test --include multi_host` | excluded (`:multi_host`) |

Coverage gate numbers and the 600s default-suite budget are recorded in
`docs/quality-baseline.md`. Note: `:peer` boot can time out on some
machines (observed on the macOS arm64 baseline machine), in which case
distributed-tier results should be recorded as an environment limitation
rather than a product failure. Running the full default suite together
with `--include faults` in one VM is not supported (global node/app
state interactions); run the faults files as a separate invocation.

## Multi-host

For multi-host runs, set `RAFT_EX_HOSTS=host1,host2` and use the
`RaftEx.TestSupport.DistributedCluster` helper with `:host`. Multi-host runs
are manual and require a shared cookie, reachable epmd, and open ports.

## Reproducibility

- Seeds: ExUnit prints the seed per run; pass `--seed N` to reproduce.
- Timeouts: default 60s per test; override with `--timeout`.
- Flaky timing: distributed tests use bounded waits (poll loops with 250ms
  steps, up to ~10s). A failure that disappears on retry is usually timing;
  re-run with `--seed` to confirm.

## Fault injection

Set `RAFT_EX_FAULTS=1` to enable env-gated network-delay/partition scenarios
(see `test/support/fault_injection.ex`). These are disabled by default.
