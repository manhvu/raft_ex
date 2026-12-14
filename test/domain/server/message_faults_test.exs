defmodule RaftEx.Domain.Server.MessageFaultsTest do
  @moduledoc """
  Level-A message-fault scenarios (task 4.1): duplicated, reordered,
  delayed (gate-held), and stale-term RPCs delivered at the domain
  boundary, asserting exactly-once in-order application and no incorrect
  commit advance. Builders follow `RpcHandlerTest`.
  """
  use ExUnit.Case, async: false

  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.{Config, Election, RpcHandler}
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Persistence.LogWal
  alias RaftEx.TestSupport.RpcInterceptor

  @self_id {:server1, node()}
  @leader {:leader, node()}
  @peer2 {:server2, node()}
  @peer3 {:server3, node()}

  setup do
    data_dir = RaftEx.TestSupport.tmp_dir("message_faults_test")
    wal_name = :"mf_wal_#{System.unique_integer([:positive])}"
    start_supervised!({LogWal, %{names: %{wal: wal_name}, data_dir: data_dir}})

    # Vote persistence uses the ETS-fallback meta path (as in ElectionTest).
    if :ets.whereis(:mf_test_meta) == :undefined do
      :ets.new(:mf_test_meta, [:named_table, :public, :set])
    end

    Process.put(:mf_data_dir, data_dir)
    Process.put(:mf_wal_name, wal_name)
    :ok
  end

  defp config do
    struct!(Config,
      id: @self_id,
      uid: "mf-test-uid",
      log_id: "log",
      metrics_key: :mf_metrics,
      machine: {:machine, RaftEx.Domain.Machine.Simple, %{}},
      machine_version: 0,
      effective_machine_version: 0,
      effective_machine_module: RaftEx.Domain.Machine.Simple,
      system_config: %{
        data_dir: Process.get(:mf_data_dir),
        names: %{wal: Process.get(:mf_wal_name), log_meta: :mf_test_meta}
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
      wal_name: Process.get(:mf_wal_name)
    }
  end

  defp cluster do
    peer = fn match ->
      %{
        match_index: match,
        next_index: match + 1,
        query_index: 0,
        commit_index_sent: 0,
        status: :normal,
        voter_status: %{membership: :voter}
      }
    end

    %{@self_id => peer.(0), @peer2 => peer.(0), @peer3 => peer.(0)}
  end

  defp state(opts \\ []) do
    %{
      cfg: config(),
      current_term: Keyword.get(opts, :term, 2),
      log: Keyword.get(opts, :log, log()),
      cluster: Keyword.get(opts, :cluster, cluster()),
      commit_index: Keyword.get(opts, :commit_index, 0),
      leader_id: Keyword.get(opts, :leader_id, nil),
      rpc_from: @peer2,
      voted_for: Keyword.get(opts, :voted_for, nil),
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

  defp deliver_ae(rpc, state) do
    RpcHandler.handle_append_entries_rpc(rpc, state)
  end

  describe "duplicated AppendEntries" do
    test "second delivery does not duplicate entries or rewrite the WAL" do
      rpc = ae(entries: [{1, 2, :a}, {2, 2, :b}], leader_commit: 2)

      [_dup1, _dup2] = deliveries = RpcInterceptor.duplicate(rpc)
      assert deliveries == [rpc, rpc]

      {_next1, state1, effects1} = deliver_ae(rpc, state())
      assert state1.log.entries == %{1 => {1, 2, :a}, 2 => {2, 2, :b}}
      assert Enum.any?(effects1, &match?({:ra_log_event, {:written, _}}, &1))

      {_next2, state2, effects2} = deliver_ae(rpc, state1)
      assert state2.log.entries == state1.log.entries
      assert state2.commit_index == state1.commit_index
      refute Enum.any?(effects2, &match?({:ra_log_event, _}, &1))
    end
  end

  describe "reordered AppendEntries batches" do
    test "out-of-order batch is rejected, then accepted once its predecessor lands" do
      batch_a = ae(entries: [{1, 2, :a}], leader_commit: 0)
      batch_b = ae(prev_index: 1, prev_term: 2, entries: [{2, 2, :b}], leader_commit: 2)

      [first, second] = RpcInterceptor.permute([batch_a, batch_b], [1, 0])
      assert {first, second} == {batch_b, batch_a}

      {_n, state1, effects1} = deliver_ae(first, state())
      assert [%Types.AppendEntriesReply{success: false}] = reply_effects(effects1)
      assert state1.log.entries == %{}

      {_n, state2, _effects2} = deliver_ae(second, state1)
      assert state2.log.entries == %{1 => {1, 2, :a}}

      {_n, state3, effects3} = deliver_ae(batch_b, state2)
      assert state3.log.entries == %{1 => {1, 2, :a}, 2 => {2, 2, :b}}
      assert state3.commit_index == 2
      assert Enum.member?(effects3, {:apply_committed, 2})
    end
  end

  describe "delayed AppendEntries (gate)" do
    test "held message does not apply until released" do
      gate = RpcInterceptor.start_gate()
      rpc = ae(entries: [{1, 2, :a}], leader_commit: 1)

      :ok = RpcInterceptor.hold(gate, rpc)
      state0 = state()
      assert state0.log.entries == %{}
      assert [^rpc] = RpcInterceptor.held(gate)

      [released] = RpcInterceptor.release(gate)
      assert released == rpc
      {_n, state1, _effects} = deliver_ae(released, state0)
      assert state1.log.entries == %{1 => {1, 2, :a}}
      assert state1.commit_index == 1
    end

    test "drop delivers nothing and state is untouched" do
      assert [] = RpcInterceptor.drop(ae(entries: [{1, 2, :a}]))
      assert state().log.entries == %{}
    end
  end

  describe "stale-term messages per RPC type" do
    test "AppendEntries with stale term is rejected, term/leader unchanged" do
      stale = RpcInterceptor.with_term(ae(entries: [{1, 1, :a}]), 1)
      {_next, state1, effects} = deliver_ae(stale, state(term: 2))

      assert [%Types.AppendEntriesReply{success: false, term: 2}] = reply_effects(effects)
      assert state1.current_term == 2
      assert state1.log.entries == %{}
    end

    test "Heartbeat with stale term replies with current term and does not adopt leader" do
      hb = %Types.HeartbeatRpc{term: 1, leader_id: @leader, query_index: 7, commit_index: 3}
      {state1, effects} = RpcHandler.handle_heartbeat_rpc(hb, state(term: 2))

      assert state1.current_term == 2
      assert state1.leader_id == nil
      assert [{:send_rpc, @leader, %Types.HeartbeatReply{term: 2, query_index: 0}}] = effects
    end

    test "InstallSnapshot with stale term fails with zeroed reply" do
      rpc = %Types.InstallSnapshotRpc{
        term: 1,
        leader_id: @leader,
        meta: %{index: 3, term: 1},
        chunk_state: :full,
        data: <<>>
      }

      {_next, state1, effects} = RpcHandler.handle_install_snapshot_rpc(rpc, state(term: 2))

      assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{term: 2, last_index: 0}}] =
               effects

      assert state1.snapshot_state == nil
    end

    test "RequestVote with stale term is denied without adopting the term" do
      rpc = %Types.RequestVoteRpc{
        term: 1,
        candidate_id: @peer2,
        last_log_index: 0,
        last_log_term: 0
      }

      assert {false, state1, _effects} = Election.handle_vote_request(rpc, state(term: 2))
      assert state1.current_term == 2
      assert state1.voted_for == nil
    end

    test "PreVote with stale term is denied" do
      rpc = %Types.PreVoteRpc{
        term: 1,
        candidate_id: @peer2,
        last_log_index: 0,
        last_log_term: 0
      }

      assert {false, []} = Election.handle_pre_vote_request(rpc, state(term: 2))
    end

    test "TimeoutNow with stale term is ignored by the leader" do
      rpc = %Types.TimeoutNowRpc{term: 1, leader_id: @leader}
      assert {:leader, state1, []} = Server.handle_leader(rpc, state(term: 2))
      assert state1.current_term == 2
    end
  end

  describe "duplicated votes and replies" do
    test "duplicated RequestVote grants once per term to the same candidate" do
      rpc = %Types.RequestVoteRpc{
        term: 2,
        candidate_id: @peer2,
        last_log_index: 0,
        last_log_term: 0
      }

      {granted1, state1, _} = Election.handle_vote_request(rpc, state(term: 2))
      assert granted1
      assert state1.voted_for == @peer2

      {granted2, state2, _} = Election.handle_vote_request(rpc, state1)
      assert granted2
      assert state2.voted_for == @peer2
      assert state2.current_term == 2
    end

    test "duplicated AppendEntries reply does not regress commit or match index" do
      reply = %Types.AppendEntriesReply{term: 2, success: true, next_index: 3, last_index: 2}
      current = state(log: log([{1, 2, :a}, {2, 2, :b}]))

      {state1, _effects1} = RpcHandler.handle_append_entries_reply(reply, current)
      assert state1.commit_index == 2
      assert state1.cluster[@peer2].match_index == 2

      {state2, _effects2} = RpcHandler.handle_append_entries_reply(reply, state1)
      assert state2.commit_index == 2
      assert state2.cluster[@peer2].match_index == 2
      assert state2.log.entries == %{1 => {1, 2, :a}, 2 => {2, 2, :b}}
    end
  end

  test "build_append_entries_reply/3 defaults last_index/last_term from the log" do
    reply =
      RpcHandler.build_append_entries_reply(
        2,
        true,
        state(log: log([{1, 2, :a}, {2, 2, :b}]))
      )

    assert reply.last_index == 2
    assert reply.last_term == 2
    assert reply.next_index == 3
  end

  defp reply_effects(effects) do
    for {:send_rpc, _to, %_{} = reply} <- effects, do: reply
  end
end
