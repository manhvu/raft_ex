defmodule RaftEx.App.ServerRuntimeReachabilityTest do
  @moduledoc """
  Reachability tests for ServerRuntime lines missed by the other runtime
  test modules. State functions are called directly with crafted state
  (copying the builders from server_runtime_callbacks_test.exs /
  server_runtime_state_clauses_test.exs); Effects, Batching and
  SenderResolution public functions are called directly where the missed
  lines live behind private delegates or effect clauses.
  """
  use ExUnit.Case, async: false

  alias RaftEx.App.ServerRuntime
  alias RaftEx.App.ServerRuntime.Batching
  alias RaftEx.App.ServerRuntime.Effects
  alias RaftEx.App.ServerRuntime.SenderResolution
  alias RaftEx.Domain.Server.Config
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Persistence.{Log, LogMeta}

  @self_id {:server1, node()}
  @peer2 {:server2, node()}

  setup do
    name = :runtime_reach_meta
    dir = Path.join(System.tmp_dir!(), "runtime_reach_#{System.unique_integer([:positive])}")

    case Process.whereis(name) do
      nil ->
        {:ok, pid} =
          LogMeta.start_link(%{
            name: :runtime_reach_setup,
            data_dir: dir,
            names: %{log_meta: name}
          })

        Process.unlink(pid)

      _ ->
        :ok
    end

    :ok = RaftEx.Leaderboard.init()
    :ok
  end

  # RPC plug that halts every RPC (pipeline returns {:halted, conn}).
  defmodule HaltRpcPlug do
    def init(opts), do: opts
    def call(conn, _opts), do: RaftEx.Domain.Conn.halt(conn)
  end

  # Machine whose follower state-enter aux effect restores a leader_id.
  # Domain become(:follower, ...) clears leader_id on enter, so the
  # leaderboard-recording branch in follower(:enter, ...) can only fire if a
  # later effect puts a leader back; the aux handler is that contract.
  defmodule LeaderRestoringMachine do
    def init(_conf), do: :initial
    def apply(_meta, _cmd, state), do: {state, :ok, []}
    def state_enter(:follower, _state), do: [{:aux, :restore_leader}]
    def state_enter(_, _state), do: []

    def handle_aux(:follower, :cast, :restore_leader, aux, state) do
      {:no_reply, aux, Map.put(state, :leader_id, {:server2, node()})}
    end
  end

  defp server_state(opts) do
    cfg =
      struct!(Config,
        id: @self_id,
        uid: "runtime-reach-uid",
        log_id: "runtime-reach-log",
        metrics_key: :runtime_reach_metrics,
        machine: {:machine, RaftEx.Domain.Machine.Simple, %{}},
        machine_version: 0,
        effective_machine_version: 0,
        effective_machine_module: RaftEx.Domain.Machine.Simple,
        system_config: %{
          data_dir: "/tmp/runtime_reach",
          names: %{log_meta: :runtime_reach_meta}
        },
        rpc_plugs: Keyword.get(opts, :rpc_plugs, [])
      )

    %{
      cfg: cfg,
      current_term: Keyword.get(opts, :term, 2),
      commit_index: 1,
      last_applied: 1,
      persisted_last_applied: 1,
      leader_id: Keyword.get(opts, :leader_id, nil),
      voted_for: Keyword.get(opts, :voted_for, nil),
      membership: :voter,
      cluster_change_permitted: Keyword.get(opts, :cluster_change_permitted, false),
      pending_consistent_queries: [],
      rpc_from: @peer2,
      cluster: %{
        @self_id => %{
          voter_status: %{membership: :voter},
          next_index: 3,
          match_index: 2,
          query_index: 0,
          commit_index_sent: 0,
          status: :normal
        },
        @peer2 => %{
          voter_status: %{membership: :voter},
          next_index: 1,
          match_index: 0,
          query_index: 0,
          commit_index_sent: 0,
          status: :normal
        }
      },
      log: %Log{
        entries: %{1 => {1, 2, :cmd}, 2 => {2, 2, :cmd}},
        range: {1, 2},
        last_term: 2,
        next_index: 3,
        last_written_index_term: {2, 2}
      },
      machine_state: {:simple, fn _cmd, s -> s end, 0},
      aux_state: nil
    }
  end

  defp state(opts \\ []) do
    %{
      conf: %{
        name: :runtime_reach,
        cluster_name: Keyword.get(opts, :cluster_name, :runtime_reach_cluster),
        data_dir: "/tmp/runtime_reach",
        log_id: "runtime-reach-log",
        broadcast_time: 100,
        tick_timeout: 100
      },
      server_state: server_state(opts),
      election_timeout_set: false,
      pending_commands: [],
      election_context: %{
        state: Keyword.get(opts, :context_state, :pre_vote),
        term: 2,
        votes_received: MapSet.new([@self_id]),
        total_voters: 3,
        last_log_index: 2,
        last_log_term: 2
      }
    }
  end

  # State whose log entry 2 is a committed cluster delete: applying it
  # throws {:delete_and_terminate, ...} in the domain layer.
  defp state_with_delete_entry(opts \\ []) do
    base = state(opts)
    ss = base.server_state
    entries = Map.put(ss.log.entries, 2, {2, 2, {:"$ra_cluster", %{}, :delete, :noreply}})
    log = %{ss.log | entries: entries}

    %{base | server_state: %{ss | log: log}}
  end

  defp delete_commit_rpc do
    %Types.AppendEntriesRpc{
      term: 2,
      leader_id: @peer2,
      prev_log_index: 2,
      prev_log_term: 2,
      entries: [],
      leader_commit: 2
    }
  end

  defp unique_atom(prefix),
    do: String.to_atom("#{prefix}_#{System.unique_integer([:positive])}")

  describe "follower enter leaderboard branch (440-441)" do
    test "records the leader restored by a machine aux effect on follower enter" do
      cluster_name = unique_atom(:reach_leaderboard)
      base = state(cluster_name: cluster_name)

      cfg = %{
        base.server_state.cfg
        | machine: {:machine, LeaderRestoringMachine, %{}},
          effective_machine_module: LeaderRestoringMachine,
          effective_handle_aux_fun: {:handle_aux, 5}
      }

      ss = %{base.server_state | cfg: cfg, machine_state: :initial, leader_id: @peer2}
      s = %{base | server_state: ss}

      assert {:keep_state, _state, _actions} =
               ServerRuntime.follower(:enter, :candidate, s)

      # Compare by server name: node() at runtime may be a distributed
      # name left by an earlier suite test, while @peer2 is compile-time.
      assert {:server2, _any_node} = RaftEx.Leaderboard.lookup_leader(cluster_name)
    end
  end

  describe "delete-and-terminate stop branches" do
    test "leader delete with an unremovable data dir stops and warns (1346)" do
      base = state()
      ss = base.server_state

      long_dir =
        Path.join(System.tmp_dir!(), String.duplicate("a", 300))

      entries = Map.put(ss.log.entries, 2, {2, 2, {:"$ra_cluster", %{}, :delete, :noreply}})
      log = %{ss.log | entries: entries, data_dir: long_dir}

      ss = %{
        ss
        | log: log,
          cluster: %{@self_id => Map.fetch!(ss.cluster, @self_id)}
      }

      assert {:stop, :normal, _s} =
               ServerRuntime.leader(:info, {:ra_log_event, {:written, [], []}}, %{
                 base
                 | server_state: ss
               })
    end

    # Defect D9 (fixed): on follower-family states the domain defers
    # application to an {:apply_committed, _} effect, and the cluster-delete
    # throw used to escape Effects.handle_effect/5 and crash the server
    # process. The runtime generic clauses now catch it and map it to the
    # same clean {:stop, :normal, _} (with data cleanup) as the leader path.
    test "follower: committed cluster delete stops cleanly (D9)" do
      assert {:stop, :normal, _state} =
               ServerRuntime.follower(:info, delete_commit_rpc(), state_with_delete_entry())
    end

    test "pre_vote: committed cluster delete stops cleanly (D9)" do
      assert {:stop, :normal, _state} =
               ServerRuntime.pre_vote(:info, delete_commit_rpc(), state_with_delete_entry())
    end

    test "candidate: committed cluster delete stops cleanly (D9)" do
      assert {:stop, :normal, _state} =
               ServerRuntime.candidate(:info, delete_commit_rpc(), state_with_delete_entry())
    end

    test "receive_snapshot: committed cluster delete stops cleanly (D9)" do
      assert {:stop, :normal, _state} =
               ServerRuntime.receive_snapshot(
                 :info,
                 delete_commit_rpc(),
                 state_with_delete_entry()
               )
    end
  end

  describe "candidate / pre_vote / receive_snapshot generic transitions" do
    test "pre_vote moves to candidate on a TimeoutNow from the known leader (594-595)" do
      rpc = %Types.TimeoutNowRpc{term: 2, leader_id: @peer2}

      assert {:next_state, :candidate, _s, _actions} =
               ServerRuntime.pre_vote(:info, rpc, state(leader_id: @peer2))
    end

    test "candidate keeps campaigning on its own TimeoutNow outcome (702-703)" do
      rpc = %Types.TimeoutNowRpc{term: 2, leader_id: @peer2}

      assert {:keep_state, _s, _actions} =
               ServerRuntime.candidate(:info, rpc, state(leader_id: @peer2))
    end

    test "receive_snapshot falls through to the generic next-state clause (778-779)" do
      rpc = %Types.TimeoutNowRpc{term: 2, leader_id: @peer2}

      assert {:next_state, :candidate, s, _actions} =
               ServerRuntime.receive_snapshot(:info, rpc, state(leader_id: @peer2))

      assert is_nil(s.server_state.snapshot_state)
    end

    test "candidate is demoted by same-term InstallSnapshotRpc traffic (1064)" do
      rpc = %Types.InstallSnapshotRpc{
        term: 2,
        leader_id: @peer2,
        meta: %{index: 3, term: 2},
        chunk_state: :first,
        data: <<>>
      }

      s = state(rpc_plugs: [{HaltRpcPlug, []}])

      assert {:next_state, :follower, _s, _actions} =
               ServerRuntime.candidate(:info, rpc, s)
    end
  end

  describe "deferred replies in ensure_call_replied" do
    test "leader consistent_aux call is deferred, not failed (986)" do
      from = {self(), make_ref()}
      base = state()

      # make_heartbeat_rpc_effects/2 pattern-matches these server_state keys.
      ss =
        base.server_state
        |> Map.put(:query_index, 0)
        |> Map.put(:queries_waiting_heartbeats, :queue.new())

      s = %{base | server_state: ss}

      assert {:keep_state, _s, actions} =
               ServerRuntime.leader({:call, from}, {:consistent_aux, :some_aux}, s)

      assert is_list(actions)
      refute Enum.member?(actions, {:reply, from, {:error, :unsupported}})
    end

    test "follower command deferred shapes are not failed (992-997)" do
      from = {self(), make_ref()}
      peer3 = {:server3, node()}

      deferred_commands = [
        # 4-tuple modes: lines 992, 993, 994
        {:"$ra_join", %{}, peer3, :await_consensus},
        {:"$ra_join", %{}, peer3, {:await_consensus, {self(), make_ref()}}},
        {:"$ra_join", %{}, peer3, {:notify, ["corr"], self()}},
        # 3-tuple modes: lines 995, 996, 997
        {:"$ra_join", peer3, :await_consensus},
        {:"$ra_join", peer3, {:await_consensus, {self(), make_ref()}}},
        {:"$ra_join", peer3, {:notify, ["corr"], self()}}
      ]

      for cmd <- deferred_commands do
        assert {:keep_state, _s, []} =
                 ServerRuntime.follower({:call, from}, {:command, cmd}, state()),
               "expected deferred reply shape to stay unanswered: #{inspect(cmd)}"
      end
    end

    test "follower command with a non-deferred mode is failed as unsupported (998)" do
      from = {self(), make_ref()}

      assert {:keep_state, _s, [{:reply, ^from, {:error, :unsupported}}]} =
               ServerRuntime.follower(
                 {:call, from},
                 {:command, {:"$ra_join", {:server3, node()}, :noreply}},
                 state()
               )
    end
  end

  describe "election reply sender resolution" do
    test "pre_vote reply from a {name, node} sender counts that peer (1369-1370)" do
      reply = %Types.PreVoteResult{term: 2, vote_granted: true}
      peer = {:candidate9, node()}
      from = {peer, make_ref()}

      assert {:next_state, :candidate, s, _actions} =
               ServerRuntime.pre_vote({:cast, {from, reply}}, :pre_vote_reply, state())

      assert MapSet.member?(s.election_context.votes_received, peer)
    end

    test "vote reply from an unresolvable sender falls back to nil peer (1419-1420)" do
      reply = %Types.RequestVoteResult{term: 2, vote_granted: false}
      from = {:bogus_sender_atom, make_ref()}

      assert {:keep_state, s, _actions} =
               ServerRuntime.candidate(
                 {:cast, {from, reply}},
                 :vote_reply,
                 state(context_state: :candidate)
               )

      assert MapSet.member?(Map.get(s.election_context, :votes_rejected, MapSet.new()), nil)
    end
  end

  describe "network events and peer marking fallbacks" do
    test "unknown network event is ignored (1516)" do
      s = state()

      assert {:keep_state, ^s, []} =
               ServerRuntime.follower(
                 :info,
                 {:ra_network_event, :some_other_event, node()},
                 s
               )
    end

    test "mark_node_peers with a non-map cluster leaves state unchanged (1532)" do
      base = state()
      s = %{base | server_state: %{base.server_state | cluster: nil}}

      assert {:keep_state, returned, []} =
               ServerRuntime.follower(:info, {:ra_network_event, :nodedown, node()}, s)

      assert returned.server_state.cluster == nil
    end

    test "mark_node_peers without cfg in server_state leaves state unchanged (1536)" do
      s = %{conf: %{}, server_state: %{cluster: %{}, current_term: 1}}

      assert {:keep_state, ^s, []} =
               ServerRuntime.follower(:info, {:ra_network_event, :nodedown, node()}, s)
    end

    test "leader tick reaps a long-suspect peer back to normal (1548)" do
      base = state()
      since = System.monotonic_time(:millisecond) - 60_000
      peer = %{base.server_state.cluster[@peer2] | status: {:suspect, since}}

      ss = %{base.server_state | cluster: Map.put(base.server_state.cluster, @peer2, peer)}

      s = %{
        base
        | conf: Map.put(base.conf, :node_suspect_timeout_ms, 1_000),
          server_state: ss
      }

      assert {:keep_state, s1, _actions} =
               ServerRuntime.leader({:timeout, :tick}, :tick_timeout, s)

      assert s1.server_state.cluster[@peer2].status == :normal
    end

    test "leader tick with a non-map cluster leaves peers unchanged (1556)" do
      base = state()
      s = %{base | server_state: %{base.server_state | cluster: []}}

      assert {:keep_state, s1, _actions} =
               ServerRuntime.leader({:timeout, :tick}, :tick_timeout, s)

      assert s1.server_state.cluster == []
    end
  end

  describe "becoming leader with a queued batch (419, 1572)" do
    test "winning a vote schedules a flush for the queued batch" do
      base = state(context_state: :candidate)

      s =
        base
        |> Map.put(:cmd_batch_queue, :queue.from_list([:queued_cmd]))
        |> Map.put(:batch_flush_scheduled?, false)

      from = {@peer2, make_ref()}
      reply = %Types.RequestVoteResult{term: 2, vote_granted: true}

      assert {:next_state, :leader, s1, _actions} =
               ServerRuntime.candidate({:cast, {from, reply}}, :vote_reply, s)

      assert s1.batch_flush_scheduled? == true
      assert_receive :flush_commands
    end
  end

  describe "safe_call local rescue (1128, 1142)" do
    test "ping with a non-address server id is converted to {:error, :bad_rpc}" do
      assert {:error, :bad_rpc} == ServerRuntime.ping(12_345, 100)
    end

    test "ping to a remote ghost node reports the erpc reason" do
      assert {:error, reason} = ServerRuntime.ping({:remote_server, :nope@badhost}, 100)
      assert reason in [:noconnection, :nodedown]
    end
  end

  describe "Effects direct clauses" do
    test "release_cursor effect delegates to Server.update_release_cursor (105-106)" do
      base = state()
      cfg = %{base.server_state.cfg | machine_versions: [{0, 0}]}
      s = %{base | server_state: %{base.server_state | cfg: cfg}}

      assert {^s, []} =
               Effects.handle_effect(
                 :leader,
                 {:release_cursor, 1, s.server_state.machine_state},
                 :cast,
                 s,
                 []
               )
    end

    test "send_snapshot effect with no snapshot file is a no-op (179-180)" do
      empty = Path.join(System.tmp_dir!(), "reach_empty_#{System.unique_integer([:positive])}")
      File.mkdir_p!(empty)
      on_exit(fn -> File.rm_rf!(empty) end)

      base = state()
      ss = %{base.server_state | log: %{base.server_state.log | data_dir: empty}}
      s = %{base | server_state: ss}

      assert {^s, []} =
               Effects.handle_effect(
                 :leader,
                 {:send_snapshot, @peer2, {:snap_state, @self_id, 2}},
                 :cast,
                 s,
                 []
               )
    end

    test "failed AppendEntries send rolls the peer back and empties in-flight (221-222, 350-351)" do
      # A non-atom node makes :erlang.send/3 raise, which Transport turns
      # into {:error, _}; an unconnected atom node would silently succeed.
      ghost = {:ghost_peer, "ghost.invalid"}

      peer = %{
        voter_status: %{membership: :voter},
        next_index: 10,
        match_index: 0,
        query_index: 0,
        commit_index_sent: 0,
        status: :normal,
        in_flight: :bogus_not_a_queue
      }

      base = state(context_state: :leader)
      ss = %{base.server_state | cluster: Map.put(base.server_state.cluster, ghost, peer)}
      s = %{base | server_state: ss}

      rpc = %Types.AppendEntriesRpc{
        term: 2,
        leader_id: @self_id,
        prev_log_index: 3,
        prev_log_term: 2,
        entries: [],
        leader_commit: 0
      }

      assert {s1, []} = Effects.handle_effect(:leader, {:send_rpc, ghost, rpc}, :cast, s, [])
      assert s1.server_state.cluster[ghost].next_index == 4
      assert :queue.is_empty(s1.server_state.cluster[ghost].in_flight)
    end

    test "store_meta effect with a missing meta process is discarded (271-283)" do
      base = state()

      cfg = %{
        base.server_state.cfg
        | system_config: %{
            data_dir: "/tmp/runtime_reach",
            names: %{log_meta: unique_atom(:reach_missing_meta)}
          }
      }

      s = %{base | server_state: %{base.server_state | cfg: cfg}}

      assert {^s, []} =
               Effects.handle_effect(:leader, {:store_meta, :current_term, 3}, :cast, s, [])
    end
  end

  describe "Batching.drain_batch_queue (44-46)" do
    test "replies to queued callers and ignores malformed entries" do
      ref1 = make_ref()
      ref2 = make_ref()
      from1 = {self(), ref1}
      from2 = {self(), ref2}

      q =
        :queue.from_list([
          {:"$usr", %{from: from1}, :cmd, :await_consensus},
          :bare_command,
          {:"$usr", %{from: nil}, :cmd, :noreply},
          {:"$usr", :no_from_key, :cmd, :noreply},
          {:"$usr", %{from: from2}, :cmd, :noreply}
        ])

      s = state() |> Map.put(:cmd_batch_queue, q)

      assert :ok == Batching.drain_batch_queue(s, :shutdown)
      assert_receive {^ref1, {:error, :shutdown}}
      assert_receive {^ref2, {:error, :shutdown}}
    end
  end

  describe "SenderResolution pid cache" do
    test "pid_to_server_id returns the cached id on a hit (64-67)" do
      ensure_pid_table!()
      pid = spawn(fn -> Process.sleep(:infinity) end)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)
      on_exit(fn -> delete_pid_cache_key(pid) end)

      assert {:cached_reach, node()} ==
               SenderResolution.pid_cache_store(pid, {:cached_reach, node()})

      assert {:cached_reach, node()} == SenderResolution.pid_to_server_id(pid)
    end

    test "pid cache lookup/store tolerate a missing table (81, 92)" do
      pid = spawn(fn -> Process.sleep(:infinity) end)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      entries =
        if :ets.whereis(:ra_pid_to_server_id) != :undefined do
          :ets.tab2list(:ra_pid_to_server_id)
        else
          []
        end

      if :ets.whereis(:ra_pid_to_server_id) != :undefined do
        true = :ets.delete(:ra_pid_to_server_id)
      end

      try do
        assert nil == SenderResolution.pid_cache_lookup(pid)

        assert {:gone_reach, node()} ==
                 SenderResolution.pid_cache_store(pid, {:gone_reach, node()})

        assert nil == SenderResolution.pid_to_server_id(pid)
      after
        restore_pid_table(entries)
      end
    end
  end

  defp ensure_pid_table! do
    if :ets.whereis(:ra_pid_to_server_id) == :undefined do
      restore_pid_table([])
    end

    :ok
  end

  defp restore_pid_table(entries) do
    parent = self()

    spawn(fn ->
      :ets.new(:ra_pid_to_server_id, [:named_table, :public, {:write_concurrency, true}])
      Enum.each(entries, &:ets.insert(:ra_pid_to_server_id, &1))
      send(parent, :pid_table_restored)
      Process.sleep(:infinity)
    end)

    assert_receive :pid_table_restored, 1_000
    :ok
  end

  defp delete_pid_cache_key(pid) do
    if :ets.whereis(:ra_pid_to_server_id) != :undefined do
      :ets.delete(:ra_pid_to_server_id, pid)
    end

    :ok
  end
end
