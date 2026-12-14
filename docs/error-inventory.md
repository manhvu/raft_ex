# Error-handling inventory (pre-refactor)

Generated for task 1.4 of `refactor-performance-and-error-handling` from
`rg 'rescue|catch|Process.sleep|:timer.sleep' lib` on revision `7cc1106`,
plus the Dialyzer `unmatched_return` sites from the group-1.3 run.
Verdicts: `functional-propagate` (group 3 converts/wraps to staged error),
`best-effort-documented` (non-fatal, why-comment + log/count),
`control-flow` (internal throw, kept), `polling-to-replace` (group 5.2),
`keep-retry-backoff` (bounded retry delay, kept).

Total rescue/catch/sleep sites listed: 110

## Rescue / catch / sleep sites

| Site | Enclosing function | Verdict | Rationale |
|---|---|---|---|
| `lib/app/cluster.ex:98` | `do_join` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:134` | `trigger_local_election` | best-effort-documented | best-effort election trigger within budget per existing comment; log+count |
| `lib/app/cluster.ex:177` | `wait_for_membership` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:182` | `wait_for_membership` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:221` | `retry_add_local_members` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:450` | `trigger_election_safe` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/cluster.ex:479` | `wait_for_servers` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:497` | `wait_for_leader` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:534` | `retry_find_leader` | polling-to-replace | group 5.2 deadline wait_until |
| `lib/app/cluster.ex:581` | `ensure_distribution_started!` | functional-propagate | startup stage; failure must surface, not :ok |
| `lib/app/cluster.ex:583` | `ensure_distribution_started!` | functional-propagate | startup stage; failure must surface, not :ok |
| `lib/app/server_runtime.ex:961` | `terminate` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:963` | `terminate` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:1092` | `gave_vote_away?` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/app/server_runtime.ex:1094` | `gave_vote_away?` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/app/server_runtime.ex:1160` | `safe_call` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:1162` | `safe_call` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:1172` | `safe_call` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:1174` | `safe_call` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:1350` | `handle_leader` | control-flow | internal throw for delete-and-terminate, not error suppression |
| `lib/app/server_runtime.ex:1363` | `handle_follower` | control-flow | internal throw for delete-and-terminate, not error suppression |
| `lib/app/server_runtime.ex:1376` | `delete_server_data` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:1378` | `delete_server_data` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:1394` | `delete_server_data` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:1396` | `delete_server_data` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:1757` | `handle_effect` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:1788` | `handle_effect` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:1794` | `handle_effect` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/app/server_runtime.ex:2195` | `pid_cache_lookup` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/app/server_runtime.ex:2197` | `pid_cache_lookup` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/app/server_runtime.ex:2205` | `pid_cache_store` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:2207` | `pid_cache_store` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/app/server_runtime.ex:2223` | `pid_to_server_id_uncached` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/domain/machine/machine.ex:244` | `call_optional` | best-effort-documented | optional machine callback absent by design |
| `lib/domain/server/election.ex:660` | `persist_vote_ets_fallback` | functional-propagate | term_persist stage signalled to caller (already :no_fallback, wrap stage) |
| `lib/domain/server/election.ex:662` | `persist_vote_ets_fallback` | functional-propagate | term_persist stage signalled to caller (already :no_fallback, wrap stage) |
| `lib/domain/server/rpc_handler.ex:939` | `adopt_term` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/domain/server/server.ex:784` | `voter?` | functional-propagate | fail-closed: log/count and do not default to voter on lookup failure |
| `lib/domain/server/server.ex:786` | `voter?` | functional-propagate | fail-closed: log/count and do not default to voter on lookup failure |
| `lib/domain/server/server.ex:1794` | `append_log_as_leader` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/domain/server/server.ex:1835` | `append_command_batch` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/domain/server/server.ex:1874` | `append_cluster_change` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/filesystem.ex:92` | `retry_on_error` | keep-retry-backoff | bounded retry delay in retry_on_error, not condition polling |
| `lib/infra/network/distribution.ex:78` | `connect_seed` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/network/transport.ex:173` | `do_send_remote` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/network/transport.ex:194` | `do_call_local` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/network/transport.ex:207` | `do_call_remote` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/network/transport.ex:246` | `matched_server_procs` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/infra/observability/metrics.ex:29` | `init` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/observability/metrics.ex:48` | `inc` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/observability/metrics.ex:62` | `set` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/observability/metrics.ex:78` | `observe` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/observability/metrics.ex:125` | `get` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/observability/metrics.ex:156` | `all` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/observability/metrics.ex:180` | `reset` | best-effort-documented | ETS metrics store init race; must not log through failing store |
| `lib/infra/persistence/log.ex:408` | `backfill_from_segments` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log.ex:410` | `backfill_from_segments` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log.ex:465` | `sparse_read` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log.ex:467` | `sparse_read` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log.ex:608` | `fetch_term_from_segment` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log.ex:610` | `fetch_term_from_segment` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log.ex:663` | `install_snapshot` | best-effort-documented | snapshot-install cleanup; log+count (group 3.3 confirm caller-visible install result) |
| `lib/infra/persistence/log.ex:859` | `safe_truncate` | functional-propagate | wal_truncate stage; truncation result is caller-visible |
| `lib/infra/persistence/log.ex:961` | `safe_truncate_from` | functional-propagate | wal_truncate stage; truncation result is caller-visible |
| `lib/infra/persistence/log.ex:983` | `replace_from` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log.ex:1123` | `sync_dir` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log.ex:1144` | `read_config` | functional-propagate | already returns {:error, err} |
| `lib/infra/persistence/log.ex:1149` | `read_config` | functional-propagate | already returns {:error, err} |
| `lib/infra/persistence/log.ex:1218` | `evict_range` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/infra/persistence/log.ex:1242` | `delete_segments_up_to` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/infra/persistence/log.ex:1244` | `delete_segments_up_to` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/infra/persistence/log.ex:1304` | `recover_snapshot_state` | best-effort-documented | documented fallback to WAL replay; already warns, add counter |
| `lib/infra/persistence/log.ex:1308` | `recover_snapshot_state` | best-effort-documented | documented fallback to WAL replay; already warns, add counter |
| `lib/infra/persistence/log_meta.ex:54` | `store_sync` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:70` | `delete_sync` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:162` | `handle_info` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:251` | `write_ets_dets` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:253` | `write_ets_dets` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:266` | `delete_ets_dets` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:268` | `delete_ets_dets` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:279` | `sync_dets` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:281` | `sync_dets` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_meta.ex:300` | `ets_lookup` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/infra/persistence/log_segment_writer.ex:700` | `safe_command` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log_segment_writer.ex:702` | `safe_command` | functional-propagate | log-read/segment stage; caller must not treat missing segment data as empty log |
| `lib/infra/persistence/log_snapshot.ex:82` | `abort` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/infra/persistence/log_snapshot.ex:305` | `sync_dir` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:329` | `read_meta_internal` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:331` | `read_meta_internal` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:342` | `read_meta_body` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:344` | `read_meta_body` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:405` | `validate` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:407` | `validate` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:424` | `parse_snapshot` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_snapshot.ex:426` | `parse_snapshot` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_wal.ex:867` | `sync_fd` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_wal.ex:881` | `close_original_fd` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_wal.ex:905` | `sync_dir` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_wal.ex:1048` | `rotate_active_file` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/persistence/log_wal.ex:1170` | `decode` | functional-propagate | invalid record signalled as :error to recovery loop (already) |
| `lib/infra/persistence/log_wal.ex:1172` | `decode` | functional-propagate | invalid record signalled as :error to recovery loop (already) |
| `lib/infra/persistence/log_wal.ex:1225` | `overview` | best-effort-documented | observability read; returning empty overview must log |
| `lib/infra/process/worker.ex:32` | `handle_cast` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/registry/leaderboard.ex:57` | `forget_leader` | best-effort-documented | cleanup/cache housekeeping; add why-comment + log/count where safe |
| `lib/infra/registry/leaderboard.ex:134` | `lookup` | best-effort-documented | probe/lookup miss returns nil/[] by design; distinguish missing-table from miss in group 3 |
| `lib/infra/supervisor/server_sup_supervisor.ex:193` | `find_child` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/supervisor/systems_supervisor.ex:50` | `stop_system` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/supervisor/systems_supervisor.ex:56` | `stop_system` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/infra/supervisor/systems_supervisor.ex:62` | `stop_system` | functional-propagate | already returns/propagates error; wrap with stage in group 3 |
| `lib/raft_ex.ex:625` | `wait_for_leader` | polling-to-replace | group 5.2 deadline wait_until |

## Dialyzer unmatched_return sites (73)

Verdict for all: `functional-propagate` where the ignored value is a write/send/store the caller depends on (persistence, transport, RPC replies, cluster/session ops); `best-effort-documented` where it is an ETS/metrics/registry init or cache housekeeping write. Group 3 assigns the per-site handling while fixing each; the count must drop in the group-9.1 ratchet.

| Site |
|---|
| `lib/app/cluster.ex:273` |
| `lib/app/cluster.ex:95:16` |
| `lib/app/cluster_setup.ex:46` |
| `lib/app/cluster_setup.ex:44:5` |
| `lib/app/server_runtime.ex:1785` |
| `lib/app/server_runtime.ex:818:5` |
| `lib/app/server_runtime.ex:959:5` |
| `lib/app/server_runtime.ex:1684:5` |
| `lib/app/server_runtime.ex:1710:5` |
| `lib/app/server_runtime.ex:1735:7` |
| `lib/app/server_runtime.ex:1786:7` |
| `lib/app/server_runtime.ex:1883:9` |
| `lib/app/server_runtime.ex:1902:9` |
| `lib/domain/server/rpc_handler.ex:532` |
| `lib/domain/server/rpc_handler.ex:369:27` |
| `lib/domain/server/rpc_handler.ex:425:5` |
| `lib/domain/server/rpc_handler.ex:599:5` |
| `lib/infra/filesystem.ex:76:15` |
| `lib/infra/network/node_discovery.ex:41:18` |
| `lib/infra/network/transport.ex:136:5` |
| `lib/infra/network/transport.ex:148:5` |
| `lib/infra/observability/metrics.ex:21:9` |
| `lib/infra/observability/metrics.ex:46:12` |
| `lib/infra/observability/metrics.ex:51:14` |
| `lib/infra/observability/metrics.ex:89:10` |
| `lib/infra/observability/metrics_ets.ex:15:10` |
| `lib/infra/observability/metrics_ets.ex:18:10` |
| `lib/infra/persistence/log.ex:660` |
| `lib/infra/persistence/log.ex:675` |
| `lib/infra/persistence/log.ex:816` |
| `lib/infra/persistence/log.ex:830` |
| `lib/infra/persistence/log.ex:903` |
| `lib/infra/persistence/log.ex:1015` |
| `lib/infra/persistence/log.ex:109:16` |
| `lib/infra/persistence/log.ex:800:15` |
| `lib/infra/persistence/log.ex:869:13` |
| `lib/infra/persistence/log.ex:891:5` |
| `lib/infra/persistence/log.ex:1114:17` |
| `lib/infra/persistence/log_ets.ex:28:10` |
| `lib/infra/persistence/log_ets.ex:29:10` |
| `lib/infra/persistence/log_ets.ex:30:10` |
| `lib/infra/persistence/log_meta.ex:107:10` |
| `lib/infra/persistence/log_meta.ex:145:5` |
| `lib/infra/persistence/log_meta.ex:150:5` |
| `lib/infra/persistence/log_meta.ex:189:13` |
| `lib/infra/persistence/log_meta.ex:193:11` |
| `lib/infra/persistence/log_meta.ex:194:11` |
| `lib/infra/persistence/log_segment_writer.ex:280:14` |
| `lib/infra/persistence/log_segment_writer.ex:429:11` |
| `lib/infra/persistence/log_segment_writer.ex:431:10` |
| `lib/infra/persistence/log_segment_writer.ex:458:14` |
| `lib/infra/persistence/log_segment_writer.ex:680:14` |
| `lib/infra/persistence/log_segment_writer.ex:760:15` |
| `lib/infra/persistence/log_snapshot.ex:39:14` |
| `lib/infra/persistence/log_snapshot.ex:80:5` |
| `lib/infra/persistence/log_snapshot.ex:86:10` |
| `lib/infra/persistence/log_snapshot.ex:199:17` |
| `lib/infra/persistence/log_snapshot.ex:247:15` |
| `lib/infra/persistence/log_snapshot.ex:296:17` |
| `lib/infra/persistence/log_wal.ex:893:17` |
| `lib/infra/persistence/log_wal.ex:1076:19` |
| `lib/infra/process/machine_ets.ex:18` |
| `lib/infra/process/machine_ets.ex:24` |
| `lib/infra/registry/directory.ex:18:10` |
| `lib/infra/registry/directory.ex:19:16` |
| `lib/infra/registry/directory.ex:77:15` |
| `lib/infra/registry/leaderboard.ex:18:14` |
| `lib/infra/supervisor/root.ex:18:12` |
| `lib/infra/supervisor/server_sup_supervisor.ex:227:9` |
| `lib/mix/tasks/raft_ex.cluster.ex:46:5` |
| `lib/mix/tasks/raft_ex.cluster.ex:71:5` |
| `lib/mix/tasks/raft_ex.cluster.ex:81:12` |
| `lib/mix/tasks/raft_ex.cluster.ex:96:5` |

## Error-stage registry (task 1.5)

Normalized shape: `{:error, {stage, cause}}`. `stage` is one of:

| Stage | Covers |
|---|---|
| `:startup` | `RaftEx.start/1`, `start_in/1`, application/system start, distribution start |
| `:recovery` | registered-server recovery and persisted-config restart |
| `:command_append` | leader append of submitted/batched commands |
| `:wal_append` | WAL append/write (incl. group commit) |
| `:wal_sync` | WAL fsync/datasync and directory sync |
| `:wal_truncate` | WAL prefix/suffix truncation and rewrite |
| `:wal_rotate` | WAL rotation |
| `:wal_recovery` | WAL recovery decode/CRC |
| `:wal_read` | WAL/range reads |
| `:log_read` | log fold, `fetch_term`, sparse/partial reads, segment backfill |
| `:segment_read` | segment-store reads |
| `:segment_write` | segment-store writes/seal/truncate/delete, `safe_command` |
| `:meta_store` | DETS/ETS metadata and server-config persistence (`log_meta`, `log.ex` config) |
| `:term_persist` | term/vote persistence (`election.ex`, `adopt_term` in rpc_handler) |
| `:snapshot_install` | snapshot install/promote/checkpoint on a follower |
| `:snapshot_transfer` | chunked snapshot send/receive |
| `:snapshot_read` | snapshot meta parse/validate/read |
| `:transport_send` | transport send / `:erpc` cast failures |
| `:transport_call` | transport call timeout/noproc/nodedown |
| `:membership` | add/remove/join confirmation, seed reachability |
| `:cluster_wait` | `wait_until` timeouts (join, readiness, leader wait) |
| `:rpc` | RPC handling failures surfaced to a caller |
| `:machine_apply` | state-machine apply/query callback failures |
| `:internal` | fallback for caught exceptions with no narrower stage (must be logged with the exception) |

## Old-reason → stage mapping (BREAKING summary)

Representative pre-change reasons and their normalized stage; the full
per-site mapping is the verdict column above plus this table. Callers
pattern-matching the old bare atoms must match `{stage, cause}` instead.

| Old reason examples | New stage |
|---|---|
| `:wal_down`, raw `:eisdir`/write errors from append paths | `:wal_append` |
| wal sync/dir-sync errors, `:rewrite_failed` | `:wal_sync` / `:wal_truncate` |
| `:invalid_format`, `:invalid_metadata`, `:checksum_error`, `:unexpected_eof*` (snapshot files) | `:snapshot_read` |
| `:timeout`, `:noproc`, `:nodedown`, `:noconnection`, `:name_not_registered` (call paths) | `:transport_call` |
| `:seed_unreachable`, `:membership_not_confirmed`, `:add_member_failed`, `:servers_not_ready`, `:nodes_not_ready` | `:membership` / `:cluster_wait` |
| `:system_not_started`, `:already_started` (startup/distribution) | `:startup` |
| `:invalid_chunk`, snapshot-after-wal/applied tuples | `:snapshot_transfer` / `:snapshot_install` |
| segment tuples `{:segment_missing, _}`, `{:segment_corrupt, _}` | `:segment_read` |
| invariant tuples (`:commit_after_log`, `:applied_after_commit`, …) | `:internal` (cause preserved) |
| any other caught exception with no narrower stage | `:internal` |

Every functional site from the inventory maps to exactly one stage above;
best-effort sites keep their current return but log/count under the
nearest stage.

## Spec-conformance evidence (task 9.4)

Each delta-spec scenario mapped to its principal test/evidence:

| Scenario | Evidence |
|---|---|
| error-handling: durable write failure reaches caller | `LogTest` "write reports a WAL failure" asserts `{:error, {:wal_append, :wal_write_failed}}`; characterization truncate test |
| error-handling: transport failure reaches caller | `RaftEx.ErrorTest` "ping to a missing server returns a staged transport_call error"; transport tests |
| error-handling: ignored persistence not success | characterization `LogMeta.store_sync` to unstarted server |
| error-handling: exception in worker not swallowed | `WorkerTest` "reports errors through the error fun"; `RaftEx.ErrorTest` attempt_best_effort |
| error-handling: propagated failure logged/counted | `RaftEx.ErrorTest` report/2 (log + only-own-stage counter) |
| error-handling: retried failure visible | `WaitUntilTest` raised-exception retry (log + stage counter) |
| error-handling: documented best-effort visible | characterization sparse_read/fetch_term segment-failure log assertions |
| error-handling: undocumented swallow is violation | this inventory verdict columns + group-3 conversions |
| error-handling: same stage same shape / documented reasons | `RaftEx.ErrorTest` wrap idempotence; stage registry above + `RaftEx` moduledoc |
| observability: best-effort visible / retried visible / per-stage counters | characterization segment tests; `WaitUntilTest`; `RaftEx.ErrorTest` only-own-stage |
| command-submission: WAL failure / batched all fail / never silent | `CommandBatchTest` 8.4; `ServerCoverageTest` WAL write errors; facade delete_cluster staged tests |
| raft-startup: success / failure reported / partial not success | `RaftExFacadeTest` lifecycle + start_cluster tests (staged `:startup` asserts) |
| write-ahead-log: sync reported / not wedged / truncate-rotation / sync stage | `LogWalErrorTest`; characterization truncate; WAL rotation tests |
| performance-benchmarks: baseline first / blocked without / pinned before moves / paired silent tests | `bench/pre-refactor.json`; `docs/quality-baseline.md` pre-refactor section; characterization test files |
| performance-benchmarks: gate + proven win / regression fails / ratchet / residual explicit | `docs/performance.md` refactor section; `test/bench_test.exs`; `docs/quality-baseline.md` post-refactor + final-gate sections |
