defmodule RaftEx.Domain.Server.CoverageClosureDomainTest do
  use ExUnit.Case, async: false

  alias RaftEx.Domain.{Conn, Invariant, Machine, Types}
  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.{Commit, Config, Election, RpcHandler}
  alias RaftEx.Domain.Server.RpcHandler.TermAdoption
  alias RaftEx.Infra.Observability.Metrics
  alias RaftEx.Infra.Persistence.{Log, LogMeta, LogSnapshot, LogWal}

  @self_id {:cov_self, node()}
  @leader {:cov_leader, node()}
  @peer2 {:cov_peer2, node()}
  @peer3 {:cov_peer3, node()}
  @ghost {:cov_ghost, node()}

  # WAL fake whose :append / :replace_from behaviour is selected by the
  # mode kept in its state. `:crash` raises inside handle_call so the
  # caller's GenServer.call exits (converted by LogWal.append/3).
  defmodule VariantWal do
    use GenServer

    def start_link(mode, name), do: GenServer.start_link(__MODULE__, mode, name: name)
    def init(mode), do: {:ok, mode}

    def handle_call({:append, _uid, _entries}, _from, :crash), do: raise("wal crash")
    def handle_call({:append, _uid, _entries}, _from, mode), do: {:reply, reply(mode), mode}

    def handle_call({:replace_from, _uid, _idx, _entries}, _from, :crash),
      do: raise("wal crash")

    def handle_call({:replace_from, _uid, _idx, _entries}, _from, mode),
      do: {:reply, reply(mode), mode}

    def handle_call(_msg, _from, mode), do: {:reply, :ok, mode}

    defp reply(:wal_down), do: {:error, :wal_down}
    defp reply(:wal_full), do: {:error, :wal_full}
    defp reply(:garbage), do: :garbage
  end

  # Meta-store fake: store_sync/3 talks to it by registered name. The
  # captured fun decides the reply per key.
  defmodule FakeMeta do
    use GenServer

    def start_link(fun, name), do: GenServer.start_link(__MODULE__, fun, name: name)
    def init(fun), do: {:ok, fun}

    def handle_call({:store, _uid, key, _value}, _from, fun),
      do: {:reply, fun.(key), fun}

    def handle_call(_msg, _from, fun), do: {:reply, :ok, fun}
  end

  defmodule HaltPlug do
    def init(opts), do: opts
    def call(conn, _opts), do: Conn.halt(conn)
  end

  defmodule ConditionalHaltPlug do
    def init(opts), do: opts

    def call(conn, _opts) do
      case conn.request do
        %{command: {_, _, :halt_me, _}} ->
          conn |> Conn.put_resp({:error, :plug_resp}) |> Conn.halt()

        _ ->
          conn
      end
    end
  end

  setup do
    data_dir = RaftEx.TestSupport.tmp_dir("coverage_closure_domain")
    wal_name = :"cov_closure_wal_#{System.unique_integer([:positive])}"
    meta_name = :"cov_closure_meta_#{System.unique_integer([:positive])}"

    start_supervised!({LogWal, %{names: %{wal: wal_name}, data_dir: data_dir}})

    start_supervised!(
      {LogMeta, %{name: :cov_closure, names: %{log_meta: meta_name}, data_dir: data_dir}}
    )

    Process.put(:cov_closure_dir, data_dir)
    Process.put(:cov_closure_wal, wal_name)
    Process.put(:cov_closure_meta, meta_name)
    :ok
  end

  defp config(opts) do
    struct!(Config,
      id: @self_id,
      uid: "cov-closure-uid",
      log_id: "cov-closure-log",
      metrics_key: :cov_closure_metrics,
      machine: Keyword.get(opts, :machine, {:machine, Machine.Simple, %{}}),
      machine_version: Keyword.get(opts, :machine_version, 0),
      effective_machine_version: Keyword.get(opts, :eff_version, 0),
      effective_machine_module: Keyword.get(opts, :mac_mod, Machine.Simple),
      effective_handle_aux_fun: Keyword.get(opts, :aux_fun, nil),
      command_plugs: Keyword.get(opts, :command_plugs, []),
      rpc_plugs: Keyword.get(opts, :rpc_plugs, []),
      machine_versions: Keyword.get(opts, :machine_versions, [{0, 0}]),
      compaction_entry_threshold: Keyword.get(opts, :compaction_entry_threshold, 8192),
      compaction_wal_bytes: Keyword.get(opts, :compaction_wal_bytes, 134_217_728),
      compaction_interval_ms: Keyword.get(opts, :compaction_interval_ms, 120_000),
      system_config:
        Keyword.get(opts, :system_config, %{
          data_dir: Process.get(:cov_closure_dir),
          names: %{wal: Process.get(:cov_closure_wal), log_meta: Process.get(:cov_closure_meta)}
        })
    )
  end

  defp log(entries \\ [], opts \\ []) do
    entries_map = Map.new(entries, fn {idx, term, cmd} -> {idx, {idx, term, cmd}} end)
    indexes = Enum.map(entries, &elem(&1, 0))

    last_term =
      case entries do
        [] -> 0
        _ -> entries |> List.last() |> elem(1)
      end

    last_index = if indexes == [], do: 0, else: Enum.max(indexes)

    %Log{
      entries: entries_map,
      range:
        Keyword.get(
          opts,
          :range,
          if(indexes == [], do: nil, else: {Enum.min(indexes), last_index})
        ),
      last_term: last_term,
      next_index: Keyword.get(opts, :next_index, last_index + 1),
      last_written_index_term: Keyword.get(opts, :last_written, {last_index, last_term}),
      current_snapshot: Keyword.get(opts, :current_snapshot, nil),
      snapshot_state: Keyword.get(opts, :snapshot_state, nil),
      data_dir: Keyword.get(opts, :data_dir, nil),
      wal_name: Keyword.get(opts, :wal_name, nil),
      meta_name: Process.get(:cov_closure_meta),
      cfg: %{uid: "cov-closure-uid"}
    }
  end

  defp peer_map(overrides \\ %{}) do
    Map.merge(
      %{
        match_index: 0,
        next_index: 1,
        query_index: 0,
        commit_index_sent: 0,
        status: :normal,
        voter_status: %{membership: :voter, uid: nil},
        in_flight: [],
        acked_in_flight: MapSet.new()
      },
      overrides
    )
  end

  defp default_cluster do
    %{@self_id => peer_map(), @leader => peer_map(), @peer2 => peer_map(), @peer3 => peer_map()}
  end

  defp state(opts \\ []) do
    %{
      cfg: Keyword.get(opts, :cfg, config(opts)),
      current_term: Keyword.get(opts, :term, 2),
      log: Keyword.get(opts, :log, log([{1, 2, :cmd}, {2, 2, :cmd}])),
      cluster: Keyword.get(opts, :cluster, default_cluster()),
      commit_index: Keyword.get(opts, :commit_index, 0),
      last_applied: Keyword.get(opts, :last_applied, 0),
      persisted_last_applied: Keyword.get(opts, :persisted_last_applied, 0),
      leader_id: Keyword.get(opts, :leader_id, nil),
      voted_for: Keyword.get(opts, :voted_for, nil),
      membership: Keyword.get(opts, :membership, :voter),
      cluster_change_permitted: Keyword.get(opts, :permitted, false),
      cluster_index_term: Keyword.get(opts, :cluster_index_term, {0, 0}),
      pending_consistent_queries: [],
      query_index: 0,
      queries_waiting_heartbeats: :queue.new(),
      rpc_from: Keyword.get(opts, :rpc_from, @peer2),
      machine_state: Keyword.get(opts, :machine_state, {:simple, fn _cmd, st -> st end, :ms}),
      aux_state: nil,
      snapshot_state: Keyword.get(opts, :snapshot_state, nil),
      snapshot_meta: Keyword.get(opts, :snapshot_meta, nil)
    }
  end

  defp start_variant_wal(mode) do
    name = :"cov_variant_wal_#{System.unique_integer([:positive])}"
    {:ok, pid} = VariantWal.start_link(mode, name)
    Process.unlink(pid)
    on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)
    name
  end

  defp start_fake_meta(fun) do
    name = :"cov_fake_meta_#{System.unique_integer([:positive])}"
    {:ok, pid} = FakeMeta.start_link(fun, name)
    on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)
    name
  end

  defp snapshot_chunk(meta) do
    meta_bin = :erlang.term_to_binary(meta)
    mac_bin = :erlang.term_to_binary(:mac_state)
    data = <<byte_size(meta_bin)::32-integer, meta_bin::binary, mac_bin::binary>>
    crc = :erlang.crc32(data)
    <<"RASN", 1, crc::32-integer, data::binary>>
  end

  defp send_effects(effects, target) do
    Enum.filter(effects, &match?({:send_rpc, ^target, _}, &1))
  end

  # ==========================================================================
  # RpcHandler facade delegates + TermAdoption
  # ==========================================================================

  describe "RpcHandler facade" do
    test "observe_term/2 returns state untouched (same-term traffic)" do
      s = state(voted_for: @peer2, leader_id: @leader)

      assert RpcHandler.observe_term(s, 2) == s
      assert RpcHandler.observe_term(s, 99).voted_for == @peer2
    end

    test "adopt_term/2 via the facade adopts and clears vote/leader" do
      missing = :"cov_missing_meta_#{System.unique_integer([:positive])}"

      cfg =
        config(
          system_config: %{data_dir: Process.get(:cov_closure_dir), names: %{log_meta: missing}}
        )

      s =
        state(cfg: cfg, voted_for: @peer2, leader_id: @leader)
        |> Map.put(:transfer_leadership, @peer2)

      adopted = RpcHandler.adopt_term(s, 7)

      assert adopted.current_term == 7
      assert adopted.voted_for == nil
      assert adopted.leader_id == nil
      assert adopted.transfer_leadership == nil
    end

    test "build_append_entries_reply/3..6 defaults fall back to the log tail" do
      s = state()

      # 3-arity: last_index/last_term/next_index all default.
      r3 = RpcHandler.build_append_entries_reply(2, true, s)
      assert {r3.last_index, r3.last_term, r3.next_index} == {2, 2, 3}
      assert r3.success

      # 4-arity: explicit last_index but defaulted last_term -> log tail wins.
      r4 = RpcHandler.build_append_entries_reply(2, false, s, 9)
      assert {r4.last_index, r4.last_term} == {2, 2}

      # 5-arity: both explicit.
      r5 = RpcHandler.build_append_entries_reply(2, true, s, 9, 4)
      assert {r5.last_index, r5.last_term, r5.next_index} == {9, 4, 10}

      # 6-arity: explicit next_index hint wins.
      r6 = RpcHandler.build_append_entries_reply(2, false, s, 9, 4, 42)
      assert {r6.last_index, r6.next_index} == {9, 42}
      refute r6.success
    end
  end

  describe "TermAdoption.adopt_term/2 fallback without a server id" do
    test "a cfg lacking :id still adopts the term (covers the gauge fallback)" do
      missing = :"cov_missing_meta2_#{System.unique_integer([:positive])}"

      st = %{
        cfg: %{uid: "uid-x", names: %{log_meta: missing}},
        current_term: 2,
        voted_for: @peer2,
        leader_id: @leader,
        transfer_leadership: @peer2
      }

      adopted = TermAdoption.adopt_term(st, 5)

      assert adopted.current_term == 5
      assert adopted.voted_for == nil
      assert adopted.leader_id == nil
      assert adopted.transfer_leadership == nil
    end

    test "Server.adopt_term/3 without cfg.id returns store effects and raises no gauge" do
      {st, effects} =
        Server.adopt_term(5, %{current_term: 2, leader_id: @leader, voted_for: @peer2})

      assert st.current_term == 5
      assert st.voted_for == nil
      assert st.leader_id == nil

      assert effects == [
               {:store_meta, :current_term, 5},
               {:store_meta, :voted_for, nil}
             ]

      # Same-term adoption is a no-op in the Server variant.
      assert {^st, []} = Server.adopt_term(5, st)
    end
  end

  # ==========================================================================
  # AppendEntries reply edge branches
  # ==========================================================================

  describe "AppendEntries reply handling" do
    test "success reply with no next_index hint uses match_index + 1 (else branch)" do
      reply = %Types.AppendEntriesReply{term: 2, success: true, next_index: nil, last_index: 2}

      {st, _effects} = RpcHandler.handle_append_entries_reply(reply, state())

      assert st.cluster[@peer2].match_index == 2
      assert st.cluster[@peer2].next_index == 3
      assert st.cluster[@peer2].status == :normal
    end

    test "success reply on a state without :log crashes after defaulting lag (dead defensive branches)" do
      # append_entries.ex:186 defaults lag to 0 and :209 defaults leader_next
      # for a missing :log, but maybe_advance_commit_index/1 (:399) then
      # requires :log unconditionally and raises FunctionClauseError. The
      # defensive branches are therefore unreachable on a successful path.
      Metrics.reset()
      s = Map.delete(state(), :log)
      reply = %Types.AppendEntriesReply{term: 2, success: true, next_index: 3, last_index: 2}

      assert_raise FunctionClauseError, fn ->
        RpcHandler.handle_append_entries_reply(reply, s)
      end

      assert Metrics.get({:replication_lag, @peer2}) == 0
    end

    test "WAL replace failure on AppendEntries RPC rejects and keeps the old log" do
      wal = start_variant_wal(:wal_down)
      current = state(log: %{log([{1, 1, :old}]) | wal_name: wal})

      rpc = %Types.AppendEntriesRpc{
        term: 2,
        leader_id: @leader,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: [{1, 2, :new}],
        leader_commit: 0
      }

      {next, st, effects} = RpcHandler.handle_append_entries_rpc(rpc, current)

      assert next == :follower
      assert st.log.entries == %{1 => {1, 1, :old}}
      assert [{:send_rpc, @leader, %Types.AppendEntriesReply{success: false}}] = effects
    end
  end

  # ==========================================================================
  # Snapshot handler edge branches
  # ==========================================================================

  describe "InstallSnapshot RPC" do
    test "middle chunk arriving with a higher term and no transfer in progress fails" do
      rpc = %Types.InstallSnapshotRpc{
        term: 3,
        leader_id: @leader,
        meta: %{index: 3, term: 2},
        chunk_state: :middle,
        data: <<>>
      }

      {next, st, effects} = RpcHandler.handle_install_snapshot_rpc(rpc, state())

      assert next == :follower
      assert st.current_term == 3
      assert st.leader_id == @leader
      assert is_nil(st.snapshot_state)

      assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{term: 3, last_index: 0}}] =
               effects
    end

    test "last chunk arriving with a higher term and no transfer in progress fails" do
      rpc = %Types.InstallSnapshotRpc{
        term: 3,
        leader_id: @leader,
        meta: %{index: 3, term: 2},
        chunk_state: :last,
        data: <<>>
      }

      {next, st, effects} = RpcHandler.handle_install_snapshot_rpc(rpc, state())

      assert next == :follower
      assert st.current_term == 3
      assert is_nil(st.snapshot_state)

      assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{term: 3, last_index: 0}}] =
               effects
    end

    test "framing garbage is only rejected when the transfer completes" do
      # accept_chunk/2 buffers raw bytes without validating the RASN header;
      # the corruption surfaces in recover/1 on the last chunk.
      meta = %{index: 3, term: 2}

      first = %Types.InstallSnapshotRpc{
        term: 2,
        leader_id: @leader,
        meta: meta,
        chunk_state: :first,
        data: <<"XXXX-not-a-snapshot-chunk">>
      }

      {next1, st1, []} = RpcHandler.handle_install_snapshot_rpc(first, state())
      assert next1 == :receive_snapshot

      last = %{first | chunk_state: :last, data: <<0::32>>}

      {next, st, effects} = RpcHandler.handle_install_snapshot_rpc(last, st1)

      assert next == :follower
      assert is_nil(st.snapshot_state)
      assert is_nil(st.snapshot_meta)

      assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{last_index: 0}}] = effects
    end

    test "full snapshot adopts snapshot cluster membership, including malformed peer rows" do
      meta = %{
        index: 4,
        term: 2,
        cluster: %{
          @peer2 => %{},
          @peer3 => %{voter_status: %{membership: :non_voter, uid: "u3"}}
        }
      }

      rpc = %Types.InstallSnapshotRpc{
        term: 2,
        leader_id: @leader,
        meta: meta,
        chunk_state: :full,
        data: :snap_mac
      }

      {next, st, effects} = RpcHandler.handle_install_snapshot_rpc(rpc, state())

      assert next == :follower
      assert st.machine_state == :snap_mac
      assert st.last_applied == 4
      assert Map.has_key?(st.cluster, @self_id)
      assert st.cluster[@self_id].voter_status.membership == :voter
      # Peer without voter_status defaults to voter with nil uid.
      assert st.cluster[@peer2].voter_status == %{membership: :voter, uid: nil}
      assert st.cluster[@peer3].voter_status == %{membership: :non_voter, uid: "u3"}

      assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{last_index: 4}}] = effects
    end

    test "full snapshot with a cfg lacking :id does not add self to the snapshot cluster" do
      dir = Process.get(:cov_closure_dir)

      cfg = %{effective_machine_module: nil, system_config: %{data_dir: dir}}

      meta = %{
        index: 4,
        term: 2,
        cluster: %{@peer2 => %{voter_status: %{membership: :non_voter, uid: "u2"}}}
      }

      rpc = %Types.InstallSnapshotRpc{
        term: 2,
        leader_id: @leader,
        meta: meta,
        chunk_state: :full,
        data: :snap_mac2
      }

      st0 = %{
        cfg: cfg,
        current_term: 2,
        log: log(),
        machine_state: :old_mac,
        last_applied: 0,
        commit_index: 0,
        leader_id: nil,
        cluster: %{}
      }

      {next, st, _effects} = RpcHandler.handle_install_snapshot_rpc(rpc, st0)

      assert next == :follower
      assert st.machine_state == :snap_mac2
      assert Map.keys(st.cluster) == [@peer2]
      assert st.cluster[@peer2].voter_status == %{membership: :non_voter, uid: "u2"}
    end

    test "snapshot_dir falls back to the tmp dir when no data dir is configured" do
      cfg = %{effective_machine_module: nil, system_config: %{names: %{}}}

      st0 = %{
        cfg: cfg,
        current_term: 2,
        log: log(),
        machine_state: :old_mac,
        last_applied: 0,
        commit_index: 0,
        leader_id: nil,
        cluster: %{}
      }

      meta = %{index: 3, term: 2}

      rpc = %Types.InstallSnapshotRpc{
        term: 2,
        leader_id: @leader,
        meta: meta,
        chunk_state: :first,
        data: snapshot_chunk(meta)
      }

      {next, st, effects} = RpcHandler.handle_install_snapshot_rpc(rpc, st0)

      assert next == :receive_snapshot
      assert effects == []
      assert is_tuple(st.snapshot_state)
      assert st.snapshot_meta == meta

      on_exit(fn -> LogSnapshot.abort(st.snapshot_state) end)
    end
  end

  # ==========================================================================
  # Election persistence failures and stale replies
  # ==========================================================================

  describe "Election vote persistence" do
    defp vote_rpc(term) do
      %Types.RequestVoteRpc{
        term: term,
        candidate_id: @peer2,
        last_log_index: 2,
        last_log_term: 2
      }
    end

    test "same-term vote is denied when persisting the current term fails" do
      meta = start_fake_meta(fn _key -> {:error, :boom} end)

      cfg =
        config(
          system_config: %{
            data_dir: Process.get(:cov_closure_dir),
            names: %{log_meta: meta}
          }
        )

      s = state(cfg: cfg, log: log([{2, 2, :cmd}]))

      {granted, new_state, effects} = Election.handle_vote_request(vote_rpc(2), s)

      refute granted
      assert new_state == s
      assert effects == []
    end

    test "higher-term vote is denied when persisting voted_for fails" do
      meta =
        start_fake_meta(fn
          :current_term -> :ok
          :voted_for -> {:error, :boom}
        end)

      cfg =
        config(
          system_config: %{
            data_dir: Process.get(:cov_closure_dir),
            names: %{log_meta: meta}
          }
        )

      s = state(cfg: cfg, log: log([{2, 2, :cmd}]))

      {granted, new_state, effects} = Election.handle_vote_request(vote_rpc(3), s)

      refute granted
      assert new_state.current_term == 2
      assert new_state.voted_for == nil
      assert effects == []
    end

    test "vote is denied without side effects when no meta store is configured" do
      s =
        state(
          cfg: config(system_config: %{names: %{}}),
          log: log([{2, 2, :cmd}])
        )

      {granted, new_state, effects} = Election.handle_vote_request(vote_rpc(3), s)

      refute granted
      assert new_state == s
      assert effects == []
    end

    test "ETS fallback with a malformed row denies the vote instead of crashing" do
      meta = :"cov_ets_meta_#{System.unique_integer([:positive])}"
      :ets.new(meta, [:named_table, :public])
      # One-element row: the fallback's put_elem(row, 1, term) raises
      # ArgumentError, which it rescues into :no_fallback.
      :ets.insert(meta, {"cov-closure-uid"})

      cfg =
        config(
          system_config: %{
            data_dir: Process.get(:cov_closure_dir),
            names: %{log_meta: meta}
          }
        )

      s = state(cfg: cfg, log: log([{2, 2, :cmd}]))

      {granted, new_state, effects} = Election.handle_vote_request(vote_rpc(3), s)

      refute granted
      assert new_state.current_term == 2
      assert effects == []
    end
  end

  describe "Election stale replies and self-voter detection" do
    test "a stale granted vote reply is ignored by the catch-all clause" do
      context = %{
        state: :candidate,
        term: 3,
        votes_received: MapSet.new([@self_id]),
        votes_rejected: MapSet.new(),
        total_voters: 3
      }

      reply = %Types.RequestVoteResult{term: 2, vote_granted: true}

      assert {:ongoing, ^context, []} =
               Election.handle_vote_reply(reply, context, %{}, @peer2)
    end

    test "a pre-vote denial carrying a stale token does not pollute the context" do
      context = %{
        state: :pre_vote,
        term: 2,
        token: "fresh-token",
        votes_received: MapSet.new([@self_id]),
        votes_rejected: MapSet.new(),
        total_voters: 3
      }

      reply = %Types.PreVoteResult{term: 2, token: "stale-token", vote_granted: false}

      assert {false, ^context, []} =
               Election.handle_pre_vote_reply(reply, context, %{}, @peer2)
    end

    test "a stale granted pre-vote reply hits the catch-all clause" do
      context = %{
        state: :pre_vote,
        term: 2,
        token: "tok",
        votes_received: MapSet.new([@self_id]),
        votes_rejected: MapSet.new(),
        total_voters: 3
      }

      reply = %Types.PreVoteResult{term: 1, token: "tok", vote_granted: true}

      assert {false, ^context, []} =
               Election.handle_pre_vote_reply(reply, context, %{}, @peer2)
    end

    test "evaluate_election_result reports :lost when rejections make a win impossible" do
      context = %{
        state: :candidate,
        term: 3,
        votes_received: MapSet.new([@self_id]),
        votes_rejected: MapSet.new([@peer2, @peer3]),
        total_voters: 3
      }

      assert Election.evaluate_election_result(context) == :lost
    end

    test "a promotable self does not count its own pre-vote" do
      cluster = %{@self_id => peer_map(), @peer2 => peer_map()}
      s = state(cluster: cluster, membership: :promotable)

      {context, effects} = Election.start_election(:pre_vote, s)

      assert context.votes_received == MapSet.new()
      assert context.total_voters == 2
      assert [{:send_rpc, @peer2, %Types.PreVoteRpc{}}] = effects
    end

    test "an unmarked self whose cluster row is non-voter does not self-vote" do
      cluster = %{
        @self_id => peer_map(%{voter_status: %{membership: :non_voter, uid: nil}}),
        @peer2 => peer_map()
      }

      s = state(cluster: cluster) |> Map.delete(:membership)

      {context, _effects} = Election.start_election(:pre_vote, s)

      assert context.votes_received == MapSet.new()
      assert context.total_voters == 1
    end
  end

  # ==========================================================================
  # Commit helpers
  # ==========================================================================

  describe "Commit" do
    test "advance_commit_index tolerates a cfg without :id (gauge fallback)" do
      s = %{
        cfg: %{},
        current_term: 2,
        commit_index: 0,
        log: log([{1, 2, :a}, {2, 2, :b}])
      }

      assert {true, advanced} = Commit.advance_commit_index(s, 2)
      assert advanced.commit_index == 2
    end

    test "maybe_auto_compact fires when neither snapshot tracking key exists" do
      cfg = config(compaction_entry_threshold: 1, compaction_interval_ms: nil)
      now = System.monotonic_time(:millisecond)

      s =
        %{cfg: cfg, entries_since_compact: 3}
        |> Map.put(:last_auto_compact_ms, now)

      {st, effects} = Commit.maybe_auto_compact(s, now)

      assert st.entries_since_compact == 0
      assert st.last_auto_compact_ms == now
      assert effects == [{:next_event, :info, {:ra_log_event, :major_compaction}}]
    end

    test "wal_bytes tolerates a broken wal symlink while counting real files" do
      dir =
        Path.join(Process.get(:cov_closure_dir), "walstat-#{System.unique_integer([:positive])}")

      File.mkdir_p!(dir)
      File.write!(Path.join(dir, "wal-good"), "x")
      File.ln_s!(Path.join(dir, "missing-target"), Path.join(dir, "wal-broken"))
      on_exit(fn -> File.rm_rf!(dir) end)

      cfg =
        config(
          compaction_entry_threshold: nil,
          compaction_wal_bytes: 1,
          compaction_interval_ms: nil
        )

      now = System.monotonic_time(:millisecond)

      s = %{
        cfg: cfg,
        log: %Log{data_dir: dir},
        snapshot_state: nil,
        cluster: %{},
        entries_since_compact: 0,
        last_auto_compact_ms: now
      }

      {st, effects} = Commit.maybe_auto_compact(s, now)

      assert effects == [{:next_event, :info, {:ra_log_event, :major_compaction}}]
      assert st.last_auto_compact_ms == now
    end

    test "wal_bytes is 0 when the data dir cannot be listed" do
      dir =
        Path.join(
          Process.get(:cov_closure_dir),
          "wal-missing-#{System.unique_integer([:positive])}"
        )

      cfg =
        config(
          compaction_entry_threshold: nil,
          compaction_wal_bytes: 1,
          compaction_interval_ms: nil
        )

      now = System.monotonic_time(:millisecond)

      s = %{
        cfg: cfg,
        log: %Log{data_dir: dir},
        snapshot_state: nil,
        cluster: %{},
        entries_since_compact: 0,
        last_auto_compact_ms: now
      }

      assert {^s, []} = Commit.maybe_auto_compact(s, now)
    end
  end

  # ==========================================================================
  # Apply: unknown machine-version noop suppresses later entries in batch
  # ==========================================================================

  describe "Apply machine-version guard" do
    test "entries after an unknown-version noop are skipped within the batch" do
      entries = [
        {1, 2, {:noop, %{}, 5}},
        {2, 2, {:"$usr", %{}, :cmd2, :noreply}}
      ]

      s =
        state(log: log(entries), commit_index: 2, last_applied: 0)
        |> Map.put(:machine_state, {:simple, fn _cmd, st -> st end, :ms})

      {new_state, _effects} = Server.apply_committed(2, s)

      # The noop raised the effective version to the unknown 5; the
      # mv < em guard then skipped the user command in the same fold.
      assert new_state.cfg.effective_machine_version == 5
      assert new_state.last_applied == 0
      assert {:simple, _fun, :ms} = new_state.machine_state
    end
  end

  # ==========================================================================
  # Invariant helpers
  # ==========================================================================

  describe "Invariant" do
    test "check_recovery/1 rejects a snapshot index ahead of the WAL" do
      indices = %{
        snapshot_index: 5,
        wal_persisted_index: 2,
        log_last_index: 9,
        commit_index: 9,
        last_applied: 9
      }

      assert Invariant.check_recovery(indices) ==
               {:error, {:snapshot_after_wal, 5, 2}}
    end

    test "check!/1 is a no-op while checks are off, and from/1 builds the map" do
      prev = Application.get_env(:raft_ex, :invariant_checks)
      Application.put_env(:raft_ex, :invariant_checks, :off)

      on_exit(fn ->
        if prev,
          do: Application.put_env(:raft_ex, :invariant_checks, prev),
          else: Application.delete_env(:raft_ex, :invariant_checks)
      end)

      assert Invariant.mode() == :off
      assert Invariant.check!(%{snapshot_index: 9, wal_persisted_index: 0}) == :ok

      assert Invariant.from(snapshot_index: 1, commit_index: 2) ==
               %{snapshot_index: 1, commit_index: 2}
    end

    test "check!/1 raises when checks are enabled in test mode" do
      prev = Application.get_env(:raft_ex, :invariant_checks)
      Application.put_env(:raft_ex, :invariant_checks, :test)

      on_exit(fn ->
        if prev,
          do: Application.put_env(:raft_ex, :invariant_checks, prev),
          else: Application.delete_env(:raft_ex, :invariant_checks)
      end)

      assert_raise Invariant.Violation, ~r/snapshot_after_wal/, fn ->
        Invariant.check!(%{snapshot_index: 9, wal_persisted_index: 0, log_last_index: 9})
      end
    end
  end

  # ==========================================================================
  # Server: batch command handling
  # ==========================================================================

  describe "Server.handle_leader/2 command batches" do
    test "a 3-tuple cast in a batch is normalised and appended" do
      cmds = [{:"$usr", :cast_cmd, :noreply}]

      assert {:leader, st, _effects} = Server.handle_leader({:commands, cmds}, state())

      assert st.log.entries[3] == {3, 2, {:"$usr", %{}, :cast_cmd, :noreply}}
    end

    test "halted batch commands reply when they have a caller and are skipped otherwise" do
      cfg = config(command_plugs: [{ConditionalHaltPlug, []}])

      cmds = [
        {:"$usr", %{from: self()}, :halt_me, :await_consensus},
        {:"$usr", %{}, :ready_cmd, :noreply},
        {:"$usr", %{}, :halt_me, :noreply}
      ]

      assert {:leader, st, effects} =
               Server.handle_leader({:commands, cmds}, state(cfg: cfg))

      from = self()

      assert {:reply, ^from, {:wrap_reply, {:error, :plug_resp}}} =
               Enum.find(effects, &match?({:reply, _, {:wrap_reply, {:error, :plug_resp}}}, &1))

      assert st.log.entries[3] == {3, 2, {:"$usr", %{}, :ready_cmd, :noreply}}
      refute Map.has_key?(st.log.entries, 4)
    end

    test "a fully halted batch returns only the halted replies" do
      cfg = config(command_plugs: [{HaltPlug, []}])
      cmds = [{:"$usr", %{from: self()}, :cmd, :await_consensus}, {:"$usr", %{}, :cmd2, :noreply}]

      assert {:leader, st, effects} = Server.handle_leader({:commands, cmds}, state(cfg: cfg))

      assert effects == [{:reply, self(), {:wrap_reply, {:error, :halted}}}]
      assert st.log.entries == state().log.entries
    end

    test "WAL-down batch awaits the wal_down condition with per-command error replies" do
      wal = start_variant_wal(:wal_down)
      l = %{log([{1, 2, :cmd}]) | wal_name: wal}
      cmds = [{:"$usr", %{from: self()}, :a, :await_consensus}, {:"$usr", %{}, :b, :noreply}]

      assert {:await_condition, st, effects} =
               Server.handle_leader({:commands, cmds}, state(log: l))

      assert st.condition.transition_to == :leader

      assert Enum.any?(
               effects,
               &match?({:reply, _, {:error, {:wal_append, :wal_down}}}, &1)
             )

      assert st.log.entries == l.entries
    end

    test "WAL-down single command awaits with the staged wal_down reason" do
      wal = start_variant_wal(:wal_down)
      l = %{log([{1, 2, :cmd}]) | wal_name: wal}
      cmd = {:"$usr", %{from: self()}, :cmd, :await_consensus}

      assert {:await_condition, st, effects} =
               Server.handle_leader({:command, cmd}, state(log: l))

      assert st.condition.transition_to == :leader

      assert Enum.any?(
               effects,
               &match?({:reply, _, {:error, {:wal_append, :wal_down}}}, &1)
             )
    end

    test "a crashing WAL awaits with the exit reason in batch and single paths" do
      wal = start_variant_wal(:crash)
      l = %{log([{1, 2, :cmd}]) | wal_name: wal}

      cmds = [{:"$usr", %{from: self()}, :a, :await_consensus}]

      assert {:await_condition, _st, batch_effects} =
               Server.handle_leader({:commands, cmds}, state(log: l))

      assert Enum.any?(
               batch_effects,
               &match?({:reply, _, {:error, {:wal_append, {:exit, _}}}}, &1)
             )

      cmd = {:"$usr", %{from: self()}, :cmd, :await_consensus}

      assert {:await_condition, single_st, single_effects} =
               Server.handle_leader({:command, cmd}, state(log: l))

      assert single_st.condition.transition_to == :leader

      assert Enum.any?(
               single_effects,
               &match?({:reply, _, {:error, {:wal_append, {:exit, _}}}}, &1)
             )
    end

    test "a garbage WAL reply raises inside Log.write and is rescued as wal_down" do
      wal = start_variant_wal(:garbage)
      l = %{log([{1, 2, :cmd}]) | wal_name: wal}
      cmds = [{:"$usr", %{from: self()}, :a, :await_consensus}]

      assert {:await_condition, _st, effects} =
               Server.handle_leader({:commands, cmds}, state(log: l))

      assert Enum.any?(
               effects,
               &match?({:reply, _, {:error, {:wal_append, %CaseClauseError{}}}}, &1)
             )
    end

    test "a plain WAL error in a batch is reported without awaiting" do
      wal = start_variant_wal(:wal_full)
      l = %{log([{1, 2, :cmd}]) | wal_name: wal}
      cmds = [{:"$usr", %{from: self()}, :a, :await_consensus}]

      assert {:leader, _st, effects} =
               Server.handle_leader({:commands, cmds}, state(log: l))

      assert Enum.any?(
               effects,
               &match?({:reply, _, {:error, {:wal_append, :wal_full}}}, &1)
             )
    end

    test "a mixed batch with a WAL failure finishes in await_condition" do
      wal = start_variant_wal(:garbage)
      l = %{log([{1, 2, :cmd}]) | wal_name: wal}

      cmds = [
        {:"$usr", %{from: self()}, :usr_cmd, :await_consensus},
        {:"$ra_join", %{from: self()}, {:cov_new_member, node()}, :await_consensus}
      ]

      assert {:await_condition, st, effects} =
               Server.handle_leader({:commands, cmds}, state(log: l, permitted: true))

      assert st.condition.transition_to == :leader
      refute Map.has_key?(st, :__batch_await__)

      assert Enum.count(
               effects,
               &match?({:reply, _, {:error, {:wal_append, %CaseClauseError{}}}}, &1)
             ) == 2
    end

    test "a mixed batch appends user and cluster-change commands sequentially" do
      cmds = [
        {:"$usr", %{}, :usr_cmd, :noreply},
        {:"$ra_join", %{}, :cov_mixed_member, :noreply}
      ]

      assert {:leader, st, _effects} =
               Server.handle_leader({:commands, cmds}, state(permitted: true))

      assert st.log.entries[3] == {3, 2, {:"$usr", %{}, :usr_cmd, :noreply}}

      assert {4, 2, {:"$ra_cluster_change", _, new_cluster, _}} = st.log.entries[4]
      assert new_cluster[:cov_mixed_member].voter_status.membership == :voter
      refute st.cluster_change_permitted
    end
  end

  # ==========================================================================
  # Server: leader handling of RPCs/replies from unknown or stale peers
  # ==========================================================================

  describe "Server.handle_leader/2 RPC edge branches" do
    test "AppendEntriesReply from an unknown peer with a higher term steps down" do
      reply = %Types.AppendEntriesReply{term: 3, success: true, next_index: 2}

      assert {:follower, st, effects} =
               Server.handle_leader(reply, state(rpc_from: @ghost))

      assert st.current_term == 3
      assert {:store_meta, :current_term, 3} in effects
      assert {:store_meta, :voted_for, nil} in effects
      refute Map.has_key?(st.cluster, @ghost)

      assert {:leader, _st2, []} =
               Server.handle_leader(
                 %Types.AppendEntriesReply{term: 2, success: true, next_index: 2},
                 state(rpc_from: @ghost)
               )
    end

    test "HeartbeatReply from an unknown peer with a higher term steps down" do
      reply = %Types.HeartbeatReply{term: 4, query_index: 1}

      assert {:follower, st, effects} =
               Server.handle_leader(reply, state(rpc_from: @ghost))

      assert st.current_term == 4
      assert {:store_meta, :current_term, 4} in effects
    end

    test "PreVoteRpc to a leader: higher term is adopted and delegated, lower is denied" do
      token = make_ref()

      high = %Types.PreVoteRpc{
        term: 3,
        token: token,
        candidate_id: @peer2,
        last_log_index: 2,
        last_log_term: 2
      }

      assert {:follower, st, effects} = Server.handle_leader(high, state())
      assert st.current_term == 3

      assert [{:send_rpc, @peer2, %Types.PreVoteResult{vote_granted: true, token: ^token}}] =
               send_effects(effects, @peer2)

      low = %{high | term: 1}

      assert {:leader, _st2, effects2} = Server.handle_leader(low, state())

      assert [
               {:send_rpc, @peer2,
                %Types.PreVoteResult{term: 2, vote_granted: false, token: ^token}}
             ] = effects2
    end

    test "AppendEntriesRpc to a leader at the same term is rejected" do
      rpc = %Types.AppendEntriesRpc{term: 2, leader_id: @peer2}

      assert {:leader, _st, effects} = Server.handle_leader(rpc, state())

      assert [
               {:send_rpc, @peer2,
                %Types.AppendEntriesReply{term: 2, success: false, next_index: 0}}
             ] = effects
    end

    test "HeartbeatRpc to a leader at or below the current term gets no reply" do
      for term <- [2, 1] do
        rpc = %Types.HeartbeatRpc{term: term, leader_id: @peer2, query_index: 1}
        assert {:leader, _st, []} = Server.handle_leader(rpc, state())
      end
    end

    test "InstallSnapshotRpc to a leader at or below the current term gets no reply" do
      for term <- [2, 1] do
        rpc = %Types.InstallSnapshotRpc{term: term, leader_id: @peer2}
        assert {:leader, _st, []} = Server.handle_leader(rpc, state())
      end
    end

    test "TimeoutNowRpc to a leader: higher term adopts then ignores, equal term is dropped" do
      high = %Types.TimeoutNowRpc{term: 3, leader_id: @peer2}

      assert {:follower, st, effects} = Server.handle_leader(high, state(leader_id: @peer2))
      assert st.current_term == 3
      assert {:store_meta, :current_term, 3} in effects

      equal = %Types.TimeoutNowRpc{term: 2, leader_id: @peer2}
      assert {:leader, _st2, []} = Server.handle_leader(equal, state(leader_id: @peer2))
    end

    test "a halted TimeoutNowRpc to a follower is dropped silently" do
      s = state(rpc_plugs: [{HaltPlug, []}])
      rpc = %Types.TimeoutNowRpc{term: 2, leader_id: @leader}

      assert {:follower, ^s, []} = Server.handle_follower(rpc, s)
    end

    test "election timeout with an unusable membership lookup fails closed" do
      s = state() |> Map.delete(:cluster)

      assert {:follower, ^s, []} = Server.handle_follower(:election_timeout, s)
    end
  end

  # ==========================================================================
  # Server: recovery snapshot index, checkpoint fallback, quorum, replication
  # ==========================================================================

  describe "Server recovery / checkpoint / quorum" do
    test "recover/1 uses the snapshot index when a snapshot is present" do
      l = log([{1, 2, :cmd}, {2, 2, :cmd}], current_snapshot: {1, 2})
      s = state(log: l, commit_index: 1, last_applied: 1)

      recovered = Server.recover(s)

      assert recovered.commit_index == 1
      assert recovered.last_applied == 1
    end

    test "major compaction with nothing applied falls back to a no-op checkpoint" do
      assert {:leader, _s, []} =
               Server.handle_leader({:ra_log_event, :major_compaction}, state(last_applied: 0))

      assert {:follower, _s2, []} =
               Server.handle_follower(
                 {:ra_log_event, :major_compaction},
                 state(last_applied: 0)
               )
    end

    test "check_quorum counts a fresh peer when self is a non-voter" do
      now = 10_000

      cluster = %{
        @self_id => peer_map(%{voter_status: %{membership: :non_voter, uid: nil}}),
        @peer2 => peer_map(%{last_ack: now})
      }

      s =
        state(cluster: cluster)
        |> Map.put(:became_leader_at, 0)

      assert {:leader, ^s, []} = Server.check_quorum(s, now, 1_000)
    end

    test "check_quorum defaults a missing self row to voter and keeps leadership" do
      now = 10_000
      cluster = %{@peer2 => peer_map(%{last_ack: 0})}

      s =
        state(cluster: cluster)
        |> Map.put(:became_leader_at, 0)

      assert {:leader, ^s, []} = Server.check_quorum(s, now, 1_000)
    end

    test "check_quorum steps down when neither self nor peers are fresh voters" do
      now = 10_000

      cluster = %{
        @self_id => peer_map(%{voter_status: %{membership: :non_voter, uid: nil}}),
        @peer2 => peer_map(%{last_ack: 0})
      }

      s =
        state(cluster: cluster)
        |> Map.put(:became_leader_at, 0)

      assert {:follower, stepped, []} = Server.check_quorum(s, now, 1_000)
      refute Map.has_key?(stepped, :became_leader_at)
      assert stepped.leader_id == nil
    end
  end

  describe "Server replication construction" do
    test "a peer under backpressure is skipped and its counter decremented" do
      cluster = %{
        @self_id => peer_map(%{next_index: 3, match_index: 2}),
        @peer2 => peer_map(%{next_index: 1, match_index: 0, backpressure_count: 2})
      }

      {st, effects} = Server.make_rpcs(state(cluster: cluster))

      assert effects == []
      assert st.cluster[@peer2].backpressure_count == 1
      assert st.cluster[@peer2].next_index == 1
    end

    test "a gap in the shared replication window falls back to the per-peer path" do
      l = log([{5, 2, :a}, {7, 2, :b}], range: {5, 7}, next_index: 8)

      cluster = %{
        @self_id => peer_map(),
        @peer2 => peer_map(%{next_index: 5, match_index: 0}),
        @peer3 => peer_map(%{next_index: 8, match_index: 0, commit_index_sent: 0})
      }

      s = state(log: l, cluster: cluster, commit_index: 7)

      {_st, effects} = Server.make_rpcs(s)

      assert Enum.any?(
               effects,
               &match?(
                 {:send_rpc, @peer3,
                  %Types.AppendEntriesRpc{prev_log_index: 7, prev_log_term: 2, entries: []}},
                 &1
               )
             )
    end
  end

  # ==========================================================================
  # Server.init/1 from an on-disk snapshot
  # ==========================================================================

  describe "Server.init/1 snapshot recovery" do
    defp init_with_snapshot(meta, mac_state) do
      uniq = System.unique_integer([:positive])
      uid = "covinit#{uniq}"
      data_dir = Path.join(Process.get(:cov_closure_dir), "init-#{uniq}")
      snap_dir = Path.join([data_dir, uid, "snapshot"])
      File.mkdir_p!(snap_dir)
      on_exit(fn -> File.rm_rf!(data_dir) end)
      {:ok, _bytes} = LogSnapshot.write(snap_dir, meta, mac_state, true)

      default_names = RaftEx.App.System.default_names()

      names =
        Map.merge(default_names, %{
          wal: :"cov_init_wal_#{uniq}",
          log_meta: Process.get(:cov_closure_meta),
          open_mem_tbls: :"cov_init_tbls_#{uniq}",
          segment_writer: :"cov_init_seg_#{uniq}"
        })

      sys = %{RaftEx.App.System.default_config() | data_dir: data_dir, names: names}

      Server.init(%{
        id: @self_id,
        uid: uid,
        cluster_name: :cov_init,
        initial_members: [@self_id, @peer2],
        log_init_args: %{uid: uid},
        machine: {:simple, fn _cmd, st -> st end, :initial},
        system_config: sys
      })
    end

    test "snapshot cluster membership is restored and self is preserved" do
      meta = %{
        index: 4,
        term: 3,
        cluster: %{
          @self_id => %{voter_status: %{membership: :non_voter, uid: "u-self"}},
          @peer2 => %{voter_status: %{membership: :voter, uid: nil}}
        }
      }

      s = init_with_snapshot(meta, :snap_mac)

      assert s.machine_state == :snap_mac
      assert s.cluster_index_term == {4, 3}
      assert s.commit_index == 4
      assert s.cluster[@self_id].voter_status.membership == :non_voter
      assert s.cluster[@peer2].voter_status.membership == :voter
      # Progress fields are reset on restore.
      assert s.cluster[@self_id].next_index == 1
    end

    test "self is added when the snapshot cluster does not contain it" do
      meta = %{
        index: 2,
        term: 2,
        cluster: %{@peer2 => %{voter_status: %{membership: :voter, uid: "u2"}}}
      }

      s = init_with_snapshot(meta, :snap_mac2)

      assert s.machine_state == :snap_mac2
      assert s.cluster_index_term == {2, 2}
      assert s.cluster[@self_id].voter_status.membership == :voter
      assert s.cluster[@peer2].voter_status == %{membership: :voter, uid: "u2"}
    end

    test "a snapshot without a cluster falls back to the initial members, index 0 tolerated" do
      # index 0 => Log.current_snapshot is nil even though snapshot_state is
      # present, exercising the {0, 0} fallback in init_from_snapshot.
      meta = %{index: 0, term: 0}

      s = init_with_snapshot(meta, :zero_mac)

      assert s.machine_state == :zero_mac
      assert s.cluster_index_term == {0, 0}
      assert Map.has_key?(s.cluster, @self_id)
      assert Map.has_key?(s.cluster, @peer2)
    end
  end
end
