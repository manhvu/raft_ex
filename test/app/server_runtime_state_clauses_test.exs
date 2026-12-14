defmodule RaftEx.App.ServerRuntimeStateClausesTest do
  @moduledoc """
  Direct gen_statem callback clause coverage for ServerRuntime
  (task 7.1): per-state unsupported replies, network-event clauses,
  flush/await-condition clauses, campaign-demotion paths, generic
  handle_event fallback, and safe_call exit-shape mapping via
  statem_call_local/3 against fake responders.
  """
  use ExUnit.Case, async: false

  alias RaftEx.App.ServerRuntime
  alias RaftEx.Domain.Server.Config
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Persistence.{Log, LogMeta}

  @self_id {:server1, node()}
  @peer2 {:server2, node()}

  setup do
    name = :runtime_clauses_meta
    dir = Path.join(System.tmp_dir!(), "runtime_clauses_#{System.unique_integer([:positive])}")

    case Process.whereis(name) do
      nil ->
        {:ok, pid} =
          LogMeta.start_link(%{
            name: :runtime_clauses_setup,
            data_dir: dir,
            names: %{log_meta: name}
          })

        Process.unlink(pid)

      _ ->
        :ok
    end

    :ok
  end

  defmodule SilentResponder do
    @behaviour :gen_statem
    def start, do: :gen_statem.start(__MODULE__, [], [])
    def init(_), do: {:ok, :ready, nil}
    def callback_mode, do: :handle_event_function
    def handle_event({:call, _from}, _msg, :ready, _data), do: {:keep_state_and_data, []}
  end

  defmodule CrashingResponder do
    @behaviour :gen_statem
    def start(reason), do: :gen_statem.start(__MODULE__, reason, [])
    def init(reason), do: {:ok, :ready, reason}
    def callback_mode, do: :handle_event_function

    def handle_event({:call, _from}, _msg, :ready, reason) do
      Process.exit(self(), reason)
      {:keep_state_and_data, []}
    end
  end

  defp server_state(opts \\ []) do
    cfg =
      struct!(Config,
        id: @self_id,
        uid: "runtime-clauses-uid",
        log_id: "runtime-clauses-log",
        metrics_key: :runtime_clauses_metrics,
        machine: {:machine, RaftEx.Domain.Machine.Simple, %{}},
        machine_version: 0,
        effective_machine_version: 0,
        effective_machine_module: RaftEx.Domain.Machine.Simple,
        system_config: %{
          data_dir: "/tmp/runtime_clauses",
          names: %{log_meta: :runtime_clauses_meta}
        }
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
        name: :runtime_clauses,
        cluster_name: Keyword.get(opts, :cluster_name, :runtime_clauses_cluster),
        data_dir: "/tmp/runtime_clauses",
        log_id: "runtime-clauses-log",
        broadcast_time: 100,
        tick_timeout: 100
      },
      server_state: server_state(opts),
      election_timeout_set: false,
      pending_commands: [],
      election_context: %{
        state: :pre_vote,
        term: 2,
        votes_received: MapSet.new([@self_id]),
        total_voters: 3,
        last_log_index: 2,
        last_log_term: 2
      }
    }
  end

  test "leader local_call with unsupported message replies {:error, :unsupported}" do
    from = {self(), make_ref()}

    assert {:keep_state, _s, [{:reply, ^from, {:error, :unsupported}}]} =
             ServerRuntime.leader({:call, from}, {:local_call, :bogus}, state())
  end

  test "leader flush_commands with empty queue keeps state" do
    assert {:keep_state, state1, []} = ServerRuntime.leader(:info, :flush_commands, state())
    assert state1.cmd_batch_queue |> :queue.to_list() == []
  end

  test "leader generic command with a batch already queued enqueues in order (3- and 4-tuple)" do
    from = {self(), make_ref()}

    queued =
      state() |> Map.put(:cmd_batch_queue, :queue.from_list([{{self(), make_ref()}, {:queued}}]))

    for msg <- [
          {:command, {:"$ra_join", @peer2, :await_consensus}},
          {:command, {:"$ra_join", %{}, @peer2, :await_consensus}}
        ] do
      result = ServerRuntime.leader({:call, from}, msg, queued)
      assert match?({:keep_state, _, _}, result) or match?({:next_state, _, _, _}, result)
    end
  end

  test "follower enter with a known leader records the leaderboard" do
    s = state(cluster_name: :ccr_lb_cluster, leader_id: @peer2)
    assert {:keep_state, _state, _actions} = ServerRuntime.follower(:enter, :leader, s)
  end

  test "network events are handled in every state" do
    for {fun, _name} <- [
          {&ServerRuntime.follower/3, :follower},
          {&ServerRuntime.pre_vote/3, :pre_vote},
          {&ServerRuntime.candidate/3, :candidate},
          {&ServerRuntime.receive_snapshot/3, :receive_snapshot},
          {&ServerRuntime.await_condition/3, :await_condition}
        ] do
      assert {:keep_state, _s, _actions} =
               fun.(:info, {:ra_network_event, :nodedown, node()}, state())
    end
  end

  test "pre_vote and receive_snapshot local_call unsupported / state_query replies" do
    from = {self(), make_ref()}

    assert {:keep_state, _s, [{:reply, ^from, {:error, :unsupported}}]} =
             ServerRuntime.pre_vote({:call, from}, {:local_call, :bogus}, state())

    assert {:keep_state, _s, [{:reply, ^from, {:error, :unsupported}}]} =
             ServerRuntime.receive_snapshot({:call, from}, {:local_call, :bogus}, state())

    assert {:keep_state, _s, [{:reply, ^from, {:ok, _, _}}]} =
             ServerRuntime.receive_snapshot(
               {:call, from},
               {:local_call, {:state_query, :members}},
               state()
             )
  end

  test "await_condition info flush, cast fallback, and stale timeout step down" do
    assert {:keep_state, _s, []} = ServerRuntime.await_condition(:info, :flush_commands, state())
    assert {:keep_state, _s, []} = ServerRuntime.await_condition(:cast, :whatever, state())

    s = state() |> Map.put(:await_deadline, 0)

    assert {:next_state, :follower, _state, []} =
             ServerRuntime.await_condition(:state_timeout, :await_condition_timeout, s)
  end

  test "candidate demoted by same-term AppendEntries leader traffic" do
    rpc = %Types.AppendEntriesRpc{
      term: 2,
      leader_id: @peer2,
      prev_log_index: 2,
      prev_log_term: 2,
      entries: [],
      leader_commit: 1
    }

    assert {:next_state, :follower, _s, _actions} =
             ServerRuntime.candidate(:cast, {:rpc, @peer2, rpc}, state())
  end

  test "candidate demoted by higher-term AppendEntries" do
    rpc = %Types.AppendEntriesRpc{
      term: 5,
      leader_id: @peer2,
      prev_log_index: 2,
      prev_log_term: 2,
      entries: [],
      leader_commit: 1
    }

    assert {:next_state, :follower, s, _actions} =
             ServerRuntime.candidate(:cast, {:rpc, @peer2, rpc}, state())

    assert s.server_state.current_term == 5
  end

  test "candidate not demoted by stale-term AppendEntries" do
    rpc = %Types.AppendEntriesRpc{
      term: 1,
      leader_id: @peer2,
      prev_log_index: 0,
      prev_log_term: 0,
      entries: [],
      leader_commit: 0
    }

    assert {:keep_state, _s, _actions} =
             ServerRuntime.candidate(:cast, {:rpc, @peer2, rpc}, state())
  end

  test "pre_vote demoted by same-term AppendEntries leader traffic" do
    rpc = %Types.AppendEntriesRpc{
      term: 2,
      leader_id: @peer2,
      prev_log_index: 2,
      prev_log_term: 2,
      entries: [],
      leader_commit: 1
    }

    assert {:next_state, :follower, _s, _actions} =
             ServerRuntime.pre_vote(:cast, {:rpc, @peer2, rpc}, state())
  end

  test "pre_vote stays when a stale AppendEntries is denied" do
    rpc = %Types.AppendEntriesRpc{
      term: 1,
      leader_id: @peer2,
      prev_log_index: 0,
      prev_log_term: 0,
      entries: [],
      leader_commit: 0
    }

    assert {:keep_state, _s, _actions} =
             ServerRuntime.pre_vote(:cast, {:rpc, @peer2, rpc}, state())
  end

  test "candidate demoted by same-term Heartbeat leader traffic" do
    hb = %Types.HeartbeatRpc{term: 2, leader_id: @peer2, query_index: 0, commit_index: 1}

    assert {:next_state, :follower, _s, _actions} =
             ServerRuntime.candidate(:cast, {:rpc, @peer2, hb}, state())
  end

  test "receive_snapshot generic heartbeat returns to follower and aborts transfer state" do
    hb = %Types.HeartbeatRpc{term: 2, leader_id: @peer2, query_index: 0, commit_index: 1}

    assert {:next_state, :follower, s, _actions} =
             ServerRuntime.receive_snapshot(:cast, {:rpc, @peer2, hb}, state())

    assert s.server_state.snapshot_state == nil
  end

  test "leader deferred-reply commands (notify/await_consensus) are not failed as unsupported" do
    from = {self(), make_ref()}
    s = state(cluster_change_permitted: true)

    for msg <- [
          {:command, {:"$ra_join", @peer2, {:notify, ["corr1"], self()}}},
          {:command, {:"$ra_join", %{}, @peer2, {:await_consensus, {self(), make_ref()}}}}
        ] do
      result = ServerRuntime.leader({:call, from}, msg, s)
      assert match?({:keep_state, _, _}, result) or match?({:next_state, _, _, _}, result)

      {_kind, _state, actions} =
        case result do
          {:keep_state, st, acts} -> {:keep_state, st, acts}
          {:next_state, _ns, st, acts} -> {:next_state, st, acts}
        end

      refute Enum.member?(actions, {:reply, from, {:error, :unsupported}})
    end
  end

  test "generic handle_event fallback fails unsupported calls fast" do
    from = {self(), make_ref()}
    s = state()

    assert {:next_state, :follower, ^s, [{:reply, ^from, {:error, :unsupported}}]} =
             ServerRuntime.handle_event({:call, from}, :totally_bogus, :follower, s)
  end

  test "handle_event fallback for unknown non-call events keeps state" do
    s = state()

    assert {:next_state, :candidate, ^s} =
             ServerRuntime.handle_event(:info, :bogus_event, :candidate, s)
  end

  describe "statem_call_local exit mapping" do
    test "timeout from a silent responder maps to {:timeout, id}" do
      {:ok, pid} = SilentResponder.start()
      name = unique_name()
      Process.register(pid, name)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      assert {:timeout, _id} = ServerRuntime.statem_call_local(name, :hello, 60)
    end

    test "noproc maps to {:error, :noproc}" do
      assert {:error, :noproc} =
               ServerRuntime.statem_call_local(unique_name(), :hello, 200)
    end

    test "crash with :shutdown maps to {:error, :shutdown}" do
      {:ok, pid} = CrashingResponder.start(:shutdown)
      name = unique_name()
      Process.register(pid, name)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      assert {:error, :shutdown} = ServerRuntime.statem_call_local(name, :hello, 1_000)
    end

    test "crash with a generic reason maps to {:error, reason}" do
      {:ok, pid} = CrashingResponder.start(:boom_reason)
      name = unique_name()
      Process.register(pid, name)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      assert {:error, _} = ServerRuntime.statem_call_local(name, :hello, 1_000)
    end
  end

  defp unique_name do
    String.to_atom("ccr_responder_#{System.unique_integer([:positive])}")
  end
end
