defmodule RaftEx.Domain.Server.CharacterizationRefactorTest do
  @moduledoc """
  Characterization tests pinning `Domain.Server` behaviour before the
  refactor splits (task 2.1). These assert current externally observable
  behaviour and must keep passing through behaviour-preserving moves.
  """
  use ExUnit.Case, async: true

  alias RaftEx.Domain.Machine
  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.Config
  alias RaftEx.Infra.Persistence.{Log, LogMeta}

  @self_id {:server1, node()}
  @peer2 {:server2, node()}

  setup do
    dir = RaftEx.TestSupport.tmp_dir("char_domain_test")
    meta_name = :"char_domain_meta_#{System.unique_integer([:positive])}"

    start_supervised!(
      {LogMeta, %{name: :char_domain, names: %{log_meta: meta_name}, data_dir: dir}}
    )

    Process.put(:char_domain_meta_name, meta_name)
    :ok
  end

  defp config do
    struct!(Config,
      id: @self_id,
      uid: "char-domain-uid",
      log_id: "char-domain-log",
      metrics_key: :char_domain_metrics,
      machine: {:machine, Machine.Simple, %{}},
      machine_version: 0,
      effective_machine_version: 0,
      effective_machine_module: Machine.Simple,
      command_plugs: [],
      rpc_plugs: [],
      machine_versions: [{0, 0}],
      system_config: %{names: %{log_meta: Process.get(:char_domain_meta_name)}}
    )
  end

  defp log(entries) do
    entries_map = Map.new(entries, fn {idx, term, cmd} -> {idx, {idx, term, cmd}} end)
    last_index = entries |> Enum.map(&elem(&1, 0)) |> Enum.max(fn -> 0 end)

    %Log{
      entries: entries_map,
      range: if(last_index == 0, do: nil, else: {1, last_index}),
      last_term: entries |> List.last() |> elem(1),
      next_index: last_index + 1,
      last_written_index_term: {last_index, 2},
      wal_name: nil,
      meta_name: Process.get(:char_domain_meta_name),
      cfg: %{uid: "char-domain-uid"}
    }
  end

  defp peer(membership) do
    %{
      voter_status: %{membership: membership},
      next_index: 1,
      match_index: 0,
      query_index: 0,
      commit_index_sent: 0,
      status: :normal
    }
  end

  defp state(opts \\ []) do
    %{
      cfg: config(),
      current_term: Keyword.get(opts, :current_term, 2),
      commit_index: Keyword.get(opts, :commit_index, 0),
      last_applied: Keyword.get(opts, :last_applied, 0),
      persisted_last_applied: 0,
      leader_id: Keyword.get(opts, :leader_id, nil),
      voted_for: nil,
      membership: :voter,
      cluster_change_permitted: false,
      cluster_index_term: {0, 0},
      commit_latency: 0,
      transfer_leadership: nil,
      became_leader_at: System.monotonic_time(:millisecond),
      pending_consistent_queries: [],
      query_index: 0,
      queries_waiting_heartbeats: :queue.new(),
      cluster:
        Keyword.get(opts, :cluster, %{
          @self_id => peer(:voter),
          @peer2 => peer(:voter)
        }),
      log: log(Keyword.get(opts, :entries, [{1, 2, :a}, {2, 2, :b}])),
      machine_state: {:simple, fn _cmd, s -> {s, :ok} end, 0},
      aux_state: nil
    }
  end

  describe "dispatch of unknown messages" do
    test "leader ignores unknown messages unchanged" do
      s = state()
      assert {:leader, ^s, []} = Server.handle_leader(:totally_unknown, s)
    end

    test "follower ignores unknown messages unchanged" do
      s = state()
      assert {:follower, ^s, []} = Server.handle_follower(:totally_unknown, s)
    end
  end

  describe "state_query accessors" do
    test "leader, last_applied and members come from state" do
      s = state(leader_id: @peer2, last_applied: 2)

      assert Server.state_query(:leader, s) == @peer2
      assert Server.state_query(:last_applied, s) == 2
      assert Server.state_query(:members, s) |> Enum.sort() == [@peer2, @self_id] |> Enum.sort()
    end

    test "overview takes the documented keys" do
      overview = Server.state_query(:overview, state())
      assert overview.current_term == 2
      assert Map.has_key?(overview, :cluster)
      refute Map.has_key?(overview, :cfg)
    end
  end

  describe "advance_commit_index" do
    test "current-term entry advances the commit index" do
      assert {true, s} = Server.advance_commit_index(state(commit_index: 0), 2)
      assert s.commit_index == 2
    end

    test "prior-term entry never commits by count alone" do
      s = state(commit_index: 0, entries: [{1, 1, :a}, {2, 1, :b}])
      assert {false, s} = Server.advance_commit_index(s, 2)
      assert s.commit_index == 0
    end

    test "commit index never moves backwards" do
      assert {false, s} = Server.advance_commit_index(state(commit_index: 2), 1)
      assert s.commit_index == 2
    end
  end

  describe "follower election timeout" do
    test "non-voter stays follower with no effects" do
      s =
        state(
          cluster: %{
            @self_id => peer(:non_voter),
            @peer2 => peer(:voter)
          }
        )

      assert {:follower, ^s, []} = Server.handle_follower(:election_timeout, s)
    end

    test "voter starts a pre-vote round" do
      assert {:pre_vote, _s, effects} = Server.handle_follower(:election_timeout, state())
      assert Enum.any?(effects, &match?({:send_vote_requests, _}, &1))
    end
  end

  describe "membership accessors" do
    test "get_membership reflects cluster entry, peers excludes self" do
      s = state()
      assert Server.get_membership(s) == :voter
      assert Map.keys(Server.peers(s)) == [@peer2]
    end
  end
end
