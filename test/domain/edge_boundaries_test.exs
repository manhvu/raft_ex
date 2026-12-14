defmodule RaftEx.Domain.EdgeBoundariesTest do
  @moduledoc """
  Edge/boundary decision tables (tasks 6.2, 6.3 unit part, 6.4 unit part):
  term x RPC-type adoption/rejection, index boundaries, WaitUntil invalid
  timeout handling (defect D1), empty-range Seq operations, and pipeline
  plugs invoked in the wrong form.
  """
  use ExUnit.Case, async: false

  alias RaftEx.App.WaitUntil
  alias RaftEx.Domain.Conn
  alias RaftEx.Domain.Pipeline
  alias RaftEx.Domain.Seq
  alias RaftEx.Domain.Server.{Config, Election, RpcHandler}
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Persistence.LogWal

  @self_id {:server1, node()}
  @leader {:leader, node()}
  @peer2 {:server2, node()}

  setup do
    data_dir = RaftEx.TestSupport.tmp_dir("edge_boundaries_test")
    wal_name = :"eb_wal_#{System.unique_integer([:positive])}"
    start_supervised!({LogWal, %{names: %{wal: wal_name}, data_dir: data_dir}})

    if :ets.whereis(:eb_test_meta) == :undefined do
      :ets.new(:eb_test_meta, [:named_table, :public, :set])
    end

    Process.put(:eb_data_dir, data_dir)
    Process.put(:eb_wal_name, wal_name)
    :ok
  end

  defp config do
    struct!(Config,
      id: @self_id,
      uid: "eb-test-uid",
      log_id: "log",
      metrics_key: :eb_metrics,
      machine: {:machine, RaftEx.Domain.Machine.Simple, %{}},
      machine_version: 0,
      effective_machine_version: 0,
      effective_machine_module: RaftEx.Domain.Machine.Simple,
      system_config: %{
        data_dir: Process.get(:eb_data_dir),
        names: %{wal: Process.get(:eb_wal_name), log_meta: :eb_test_meta}
      }
    )
  end

  defp log(entries \\ []) do
    entries_map = Map.new(entries, fn {idx, term, cmd} -> {idx, {idx, term, cmd}} end)
    indexes = Enum.map(entries, &elem(&1, 0))

    {range, last_term} =
      case indexes do
        [] -> {nil, 0}
        _ -> {{Enum.min(indexes), Enum.max(indexes)}, entries |> List.last() |> elem(1)}
      end

    %RaftEx.Infra.Persistence.Log{
      entries: entries_map,
      range: range,
      last_term: last_term,
      next_index: if(indexes == [], do: 0, else: Enum.max(indexes) + 1),
      wal_name: Process.get(:eb_wal_name)
    }
  end

  defp state(opts \\ []) do
    %{
      cfg: config(),
      current_term: Keyword.get(opts, :term, 2),
      log: Keyword.get(opts, :log, log()),
      cluster: %{
        @self_id => %{match_index: 0, next_index: 1, voter_status: %{membership: :voter}},
        @peer2 => %{match_index: 0, next_index: 1, voter_status: %{membership: :voter}}
      },
      commit_index: Keyword.get(opts, :commit_index, 0),
      leader_id: nil,
      rpc_from: @peer2,
      voted_for: nil,
      snapshot_state: nil
    }
  end

  defp ae(opts) do
    %Types.AppendEntriesRpc{
      term: Keyword.get(opts, :term, 2),
      leader_id: @leader,
      prev_log_index: Keyword.get(opts, :prev_index, 0),
      prev_log_term: Keyword.get(opts, :prev_term, 0),
      entries: Keyword.get(opts, :entries, []),
      leader_commit: Keyword.get(opts, :leader_commit, 0)
    }
  end

  describe "future-term adoption per RPC type (task 6.2)" do
    test "AppendEntries with future term adopts term and leader" do
      {_next, state1, effects} =
        RpcHandler.handle_append_entries_rpc(ae(term: 5, entries: [{1, 5, :x}]), state(term: 2))

      assert state1.current_term == 5
      assert state1.leader_id == @leader
      assert state1.log.entries == %{1 => {1, 5, :x}}

      assert Enum.any?(
               effects,
               &match?(
                 {:send_rpc, @leader, %Types.AppendEntriesReply{success: true, term: 5}},
                 &1
               )
             )
    end

    test "Heartbeat with future term adopts term/leader and advances commit to leader commit" do
      current = state(term: 2, log: log([{1, 2, :a}]), commit_index: 0)
      hb = %Types.HeartbeatRpc{term: 4, leader_id: @leader, query_index: 1, commit_index: 1}
      {state1, effects} = RpcHandler.handle_heartbeat_rpc(hb, current)

      assert state1.current_term == 4
      assert state1.leader_id == @leader
      assert state1.commit_index == 1
      assert Enum.member?(effects, {:apply_committed, 1})
    end

    test "PreVote with future term and up-to-date log is granted" do
      rpc = %Types.PreVoteRpc{term: 3, candidate_id: @peer2, last_log_index: 0, last_log_term: 0}
      assert {true, []} = Election.handle_pre_vote_request(rpc, state(term: 2))
    end

    test "RequestVote with future term, up-to-date log, adopts and grants" do
      rpc = %Types.RequestVoteRpc{
        term: 3,
        candidate_id: @peer2,
        last_log_index: 0,
        last_log_term: 0
      }

      assert {true, state1, _effects} = Election.handle_vote_request(rpc, state(term: 2))
      assert state1.current_term == 3
      assert state1.voted_for == @peer2
    end
  end

  describe "index boundaries (task 6.2)" do
    test "prev_log_index exactly at last index accepts the next entry" do
      current = state(log: log([{1, 2, :a}, {2, 2, :b}]))
      rpc = ae(prev_index: 2, prev_term: 2, entries: [{3, 2, :c}], leader_commit: 3)
      {_n, state1, _e} = RpcHandler.handle_append_entries_rpc(rpc, current)

      assert state1.log.entries[3] == {3, 2, :c}
      assert state1.commit_index == 3
    end

    test "prev_log_index one past last index is rejected with no state change" do
      current = state(log: log([{1, 2, :a}]))
      rpc = ae(prev_index: 2, prev_term: 2, entries: [{3, 2, :c}])
      {_n, state1, effects} = RpcHandler.handle_append_entries_rpc(rpc, current)

      assert state1.log.entries == current.log.entries
      assert [{:send_rpc, @leader, %Types.AppendEntriesReply{success: false}}] = effects
    end

    test "leader_commit beyond last index clamps commit to last index" do
      current = state(log: log([{1, 2, :a}, {2, 2, :b}]))
      rpc = ae(prev_index: 2, prev_term: 2, entries: [], leader_commit: 99)
      {_n, state1, effects} = RpcHandler.handle_append_entries_rpc(rpc, current)

      assert state1.commit_index == 2
      assert Enum.member?(effects, {:apply_committed, 2})
    end

    test "empty-log boundary: first entry at index 1 commits" do
      rpc = ae(entries: [{1, 2, :only}], leader_commit: 1)
      {_n, state1, _e} = RpcHandler.handle_append_entries_rpc(rpc, state())

      assert state1.log.entries == %{1 => {1, 2, :only}}
      assert state1.commit_index == 1
    end
  end

  describe "WaitUntil invalid timeouts (task 6.3, defect D1)" do
    test "negative timeout returns a staged error instead of raising" do
      assert {:error, {:cluster_wait, {:invalid_timeout, -1}}} =
               WaitUntil.wait_until(-1, 10, fn -> {:ok, :x} end)
    end

    test "non-positive poll interval returns a staged error" do
      assert {:error, {:cluster_wait, {:invalid_poll_interval, 0}}} =
               WaitUntil.wait_until(100, 0, fn -> {:ok, :x} end)
    end

    test "negative attempts returns a staged error" do
      assert {:error, {:cluster_wait, {:invalid_attempts, -3}}} =
               WaitUntil.wait_attempts(-3, 10, fn -> {:ok, :x} end)
    end

    test "zero timeout with immediate success still succeeds" do
      assert {:ok, :now} = WaitUntil.wait_until(0, 10, fn -> {:ok, :now} end)
    end

    test "zero timeout with retry returns the staged timeout promptly" do
      started = System.monotonic_time(:millisecond)

      assert {:error, {:cluster_wait, {:timeout, :pending}}} =
               WaitUntil.wait_until(0, 10, fn -> {:retry, :pending} end)

      assert System.monotonic_time(:millisecond) - started < 1_000
    end

    test "oversized timeout with immediate success returns promptly" do
      started = System.monotonic_time(:millisecond)
      assert {:ok, 1} = WaitUntil.wait_until(999_999_999, 10, fn -> {:ok, 1} end)
      assert System.monotonic_time(:millisecond) - started < 1_000
    end

    test "delay with zero/negative ms is an immediate no-op" do
      assert :ok = WaitUntil.delay(0)
      assert :ok = WaitUntil.delay(-50)
    end
  end

  describe "empty-range Seq operations (task 6.4)" do
    test "empty sequence boundaries are structured nils/false/empty" do
      assert Seq.first([]) == nil
      assert Seq.last([]) == nil
      assert Seq.range([]) == nil
      assert Seq.length([]) == 0
      assert Seq.expand([]) == []
      assert Seq.in?(1, []) == false
      assert Seq.in_range({1, 5}, []) == []
      assert Seq.in_range(nil, [1, 2]) == []
      assert Seq.has_overlap?({1, 5}, []) == false
      assert Seq.has_overlap?(nil, [1, 2]) == false
      assert Seq.next_iter([]) == :end_of_seq
      assert Seq.fold(fn e, acc -> [e | acc] end, :acc0, []) == :acc0
      assert Seq.add([], [3, 4]) == [3, 4]
      assert Seq.add([3, 4], []) == [3, 4]
    end
  end

  describe "pipeline plugs in wrong form (task 6.4)" do
    test "bare module without call/2 raises UndefinedFunctionError" do
      assert_raise UndefinedFunctionError, fn ->
        Pipeline.run(%Conn{}, [String])
      end
    end

    test "{module, opts} plug without call/2 raises UndefinedFunctionError" do
      assert_raise UndefinedFunctionError, fn ->
        Pipeline.run(%Conn{}, [{String, :opts}])
      end
    end

    test "non-plug term raises instead of silently passing" do
      assert_raise UndefinedFunctionError, fn ->
        Pipeline.run(%Conn{}, [:not_a_plug])
      end
    end
  end
end
