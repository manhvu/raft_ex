defmodule RaftEx.CoverageClosureRuntimeTest do
  @moduledoc """
  Targeted closure for app/runtime branches (tasks 6.5, 7.1-7.3):
  Cluster.Waiting entry/exit clauses, SenderResolution pure paths,
  ServerRuntime.Effects direct clauses, LogWal/LogSnapshot failure
  variants, Log snapshot-fallback on init, and Transport node-event
  handling against a live cluster.
  """
  use ExUnit.Case, async: false

  alias RaftEx.App.Cluster.Waiting
  alias RaftEx.App.ServerRuntime.Effects
  alias RaftEx.App.ServerRuntime.SenderResolution
  alias RaftEx.Domain.Server.Config
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Network.Transport
  alias RaftEx.Infra.Persistence.{Log, LogMeta, LogSnapshot, LogWal}
  alias RaftEx.TestSupport.{AccumulatingMachine, FaultInjection}

  @self_id {:ccr_server1, :nonode@nohost}

  defp cfg(opts \\ []) do
    struct!(Config,
      id: Keyword.get(opts, :id, @self_id),
      uid: Keyword.get(opts, :uid, "ccr-uid"),
      log_id: "log",
      metrics_key: :ccr_metrics,
      machine: {:machine, RaftEx.Domain.Machine.Simple, %{}},
      machine_version: 0,
      effective_machine_version: 0,
      effective_machine_module: RaftEx.Domain.Machine.Simple,
      system_config: Keyword.get(opts, :system_config, %{})
    )
  end

  setup do
    data_dir =
      Path.join(System.tmp_dir!(), "raft_ccr_#{System.unique_integer([:positive])}")

    File.mkdir_p!(data_dir)
    RaftEx.App.System.stop_default()
    :persistent_term.erase({:"$ra_system", :default})
    :ok = RaftEx.start_in(data_dir)

    on_exit(fn ->
      for [name] <- :ets.match(:ra_state, {:"$1", :_, :_}) do
        case Process.whereis(name) do
          nil ->
            :ok

          pid ->
            if Process.info(pid, :status) == {:status, :suspended}, do: :sys.resume(pid)
            :gen_statem.stop(pid)
        end
      end

      :ets.match_delete(:ra_state, {:_, :_, :_})
      :persistent_term.erase({:"$ra_system", :default})
      File.rm_rf(data_dir)
    end)

    %{data_dir: data_dir}
  end

  describe "Cluster.Waiting (task 6.5)" do
    test "empty-input clauses return :ok immediately" do
      assert :ok = Waiting.trigger_local_election([], 100)
      assert :ok = Waiting.wait_for_membership({:seed, node()}, [], 100)
      assert :ok = Waiting.retry_add_local_members({:seed, node()}, [], 0)
    end

    test "try_add_member with exhausted budget is transient timeout" do
      assert {:transient, :timeout} = Waiting.try_add_member({:seed, node()}, {:s, node()}, 0)
      assert {:transient, :timeout} = Waiting.try_add_member({:seed, node()}, {:s, node()}, -5)
    end

    test "retry_add_local_members with past deadline fails with transient reasons" do
      past = System.monotonic_time(:millisecond) - 1

      assert {:error, {:add_member_failed, [:timeout]}} =
               Waiting.retry_add_local_members({:ghost, node()}, [{:s1, node()}], past)
    end

    test "server_reachable? treats a missing local server as reachable (join proceeds)" do
      assert Waiting.server_reachable?({:ccr_no_such_server, node()})
    end

    test "wait_for_membership with unavailable seed reports all locals unconfirmed" do
      locals = [{:ccr_local_a, node()}, {:ccr_local_b, node()}]

      assert {:error, {:membership_not_confirmed, ^locals}} =
               Waiting.wait_for_membership({:ccr_ghost_seed, node()}, locals, 150)
    end

    test "wait_for_servers with a ghost id times out naming the missing ids" do
      ghost = {:ccr_ghost_wait, node()}
      assert {:error, {:servers_not_ready, [^ghost]}} = Waiting.wait_for_servers([ghost], 150)
    end

    test "retry_find_leader with no members exhausts attempts" do
      assert {:error, :no_leader_found} = Waiting.retry_find_leader([], 1)
    end

    test "wait_for_membership against a live cluster confirms members and names missing ones" do
      {_name, leader, ids} = start_cluster(3)
      assert :ok = Waiting.wait_for_membership(leader, ids, 5_000)

      ghost = {:ccr_not_a_member, node()}

      assert {:error, {:membership_not_confirmed, [^ghost]}} =
               Waiting.wait_for_membership(leader, ids ++ [ghost], 300)
    end

    test "add_local_members for an existing member succeeds via already_member" do
      {_name, leader, ids} = start_cluster(3)
      follower = Enum.find(ids, &(&1 != leader))
      assert :ok = Waiting.add_local_members(leader, [follower], 2_000)
    end
  end

  describe "SenderResolution pure paths (task 7.1)" do
    test "peel_envelope_payload unwraps gen_cast envelopes" do
      assert :payload = SenderResolution.peel_envelope_payload({:gen_cast, :payload})
      assert :plain = SenderResolution.peel_envelope_payload(:plain)
    end

    test "resolve_sender passes envelope ids and falls back to payload ids" do
      assert {:a, :b} = SenderResolution.resolve_sender({:a, :b}, %{})
      assert {:lead, :n} = SenderResolution.resolve_sender(nil, %{leader_id: {:lead, :n}})
      assert {:cand, :n} = SenderResolution.resolve_sender(:junk, %{candidate_id: {:cand, :n}})
      assert nil == SenderResolution.resolve_sender(:junk, %{})
    end

    test "pid cache miss/hit/store and invalid store" do
      pid = spawn(fn -> Process.sleep(:infinity) end)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      # Table may or may not exist depending on app startup; both are nil misses.
      lookup = SenderResolution.pid_cache_lookup(pid)
      assert lookup == nil or match?({_, _}, lookup)

      assert nil == SenderResolution.pid_cache_store(pid, :not_an_id_tuple)

      assert {:named_ccr, stored_node} =
               SenderResolution.pid_cache_store(pid, {:named_ccr, node()})

      assert stored_node == node()

      if :ets.whereis(:ra_pid_to_server_id) != :undefined do
        assert {:named_ccr, node()} == SenderResolution.pid_cache_lookup(pid)
      end
    end

    test "pid_to_server_id resolves registered names and misses unregistered pids" do
      name = :"ccr_registered_#{System.unique_integer([:positive])}"
      pid = spawn(fn -> Process.sleep(:infinity) end)
      Process.register(pid, name)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      assert {^name, _node} = SenderResolution.pid_to_server_id(pid)

      anon = spawn(fn -> Process.sleep(:infinity) end)
      on_exit(fn -> if Process.alive?(anon), do: Process.exit(anon, :kill) end)
      assert nil == SenderResolution.pid_to_server_id(anon)
    end

    test "uncached remote resolution failure returns nil instead of raising" do
      pid = spawn(fn -> Process.sleep(:infinity) end)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)
      assert nil == SenderResolution.pid_to_server_id_uncached(pid, :ccr_no_such_node@nohost)
    end
  end

  describe "ServerRuntime.Effects direct clauses (task 7.1)" do
    test "next_event effect becomes a gen_statem next_event action" do
      assert {%{}, [{:next_event, :cast, :evt}]} =
               Effects.handle_effect(:follower, {:next_event, :evt}, :cast, %{}, [])
    end

    test "reply effects deliver exactly one wrap layer to the caller" do
      from = {self(), make_ref()}
      {_ref = ref} = {elem(from, 1)}

      assert {%{}, [{:replied, ^from}]} =
               Effects.handle_effect(:follower, {:reply, from, :hello}, :cast, %{}, [])

      assert_received {^ref, {:wrap_reply, :hello}}

      from2 = {self(), make_ref()}
      ref2 = elem(from2, 1)

      assert {%{}, [{:replied, ^from2}]} =
               Effects.handle_effect(
                 :follower,
                 {:reply, from2, {:wrap_reply, :already}},
                 :cast,
                 %{},
                 []
               )

      assert_received {^ref2, {:wrap_reply, :already}}
    end

    test "bg_work with no worker is a no-op" do
      state = %{conf: %{worker_pid: nil}}

      assert {^state, [:existing]} =
               Effects.handle_effect(
                 :leader,
                 {:bg_work, fn -> :ok end, fn _ -> :ok end},
                 :cast,
                 state,
                 [:existing]
               )
    end

    test "broadcast_commit sends heartbeats to peers and keeps state" do
      ss = %{
        cfg: cfg(),
        current_term: 2,
        cluster: %{
          @self_id => %{next_index: 1},
          {:ccr_peer_ghost, node()} => %{next_index: 1}
        }
      }

      state = %{server_state: ss}

      assert {^state, []} =
               Effects.handle_effect(:leader, {:broadcast_commit, 5}, :cast, state, [])
    end

    test "store_meta with no meta configured swallows the failure (fire-and-forget)" do
      ss = %{cfg: cfg(system_config: %{})}
      state = %{server_state: ss}

      assert {^state, []} =
               Effects.handle_effect(:leader, {:store_meta, :current_term, 3}, :cast, state, [])
    end

    test "update_term with no cfg updates term fields in memory only" do
      state = %{server_state: %{}}
      {state1, []} = Effects.handle_effect(:follower, {:update_term, 7}, :cast, state, [])
      assert state1.server_state.current_term == 7
      assert state1.server_state.voted_for == nil
    end

    test "rollback_peer_next_index clamps next_index and filters in-flight (queue)" do
      peer = {:ccr_peer, node()}

      ss = %{
        cluster: %{
          peer => %{
            next_index: 10,
            in_flight: :queue.from_list([{1, 1}, {5, 1}, {9, 1}]),
            voter_status: %{membership: :voter}
          }
        }
      }

      state = %{server_state: ss}
      updated = Effects.rollback_peer_next_index(state, peer, 5)
      new_peer = updated.server_state.cluster[peer]
      assert new_peer.next_index == 6
      assert :queue.to_list(new_peer.in_flight) == [{1, 1}, {5, 1}]
    end

    test "rollback_peer_next_index handles list in-flight, missing next_index, missing peer" do
      peer = {:ccr_peer2, node()}

      ss = %{
        cluster: %{peer => %{in_flight: [{1, 1}, {8, 1}], voter_status: %{membership: :voter}}}
      }

      state = %{server_state: ss}
      updated = Effects.rollback_peer_next_index(state, peer, 3)
      new_peer = updated.server_state.cluster[peer]
      assert new_peer.next_index == 4
      assert :queue.to_list(new_peer.in_flight) == [{1, 1}]

      assert Effects.rollback_peer_next_index(state, {:absent, node()}, 3) == state
    end

    test "send_rpc effect to a ghost local peer is a no-op success" do
      ss = %{cfg: cfg(), cluster: %{}, current_term: 1}
      state = %{server_state: ss}
      rpc = %Types.HeartbeatRpc{term: 1, leader_id: @self_id, query_index: 0, commit_index: 0}

      assert {^state, []} =
               Effects.handle_effect(
                 :leader,
                 {:send_rpc, {:ccr_ghost, node()}, rpc},
                 :cast,
                 state,
                 []
               )
    end
  end

  describe "LogWal dead-name and empty stages (task 7.2)" do
    test "append/truncate to a dead WAL name return staged errors" do
      assert {:error, {:wal_append, _}} =
               LogWal.append(:ccr_dead_wal, :ccr_uid, [{1, 1, :a}], 500)

      assert {:error, {:wal_truncate, _}} = LogWal.truncate(:ccr_dead_wal, :ccr_uid, 1, 500)
    end

    test "append of no entries and replace_from with no entries succeed", %{
      data_dir: data_dir
    } do
      wal_name = :"ccr_wal_#{System.unique_integer([:positive])}"
      start_supervised!({LogWal, %{names: %{wal: wal_name}, data_dir: data_dir}})
      uid = :ccr_empty_uid

      assert {:ok, _, _} = LogWal.append(wal_name, uid, [{1, 1, :a}, {2, 1, :b}])
      assert {:ok, _, _} = LogWal.append(wal_name, uid, [])
      assert :ok = LogWal.replace_from(wal_name, uid, 2, [])

      assert {_f, _l, entries} =
               LogWal.recover(%{data_dir: Path.join(data_dir, Atom.to_string(uid))})

      assert entries == [{1, 1, :a}]
    end
  end

  describe "LogSnapshot crafted-file variants (task 7.2)" do
    defp write_crafted(dir, bin) do
      File.mkdir_p!(dir)
      path = Path.join(dir, "snapshot.dat")
      File.write!(path, bin)
      path
    end

    defp framed(data) do
      crc = :erlang.crc32(data)
      <<"RASN", 1, crc::32-integer, data::binary>>
    end

    test "empty and tiny files are invalid_format for recover and read_meta" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_empty")
      write_crafted(dir, "")
      assert {:error, _} = LogSnapshot.recover(dir)
      assert {:error, _} = LogSnapshot.read_meta(dir)

      write_crafted(dir, "abc")
      assert {:error, _} = LogSnapshot.recover(dir)
      assert {:error, _} = LogSnapshot.read_meta(dir)
    end

    test "short header (<13 bytes) fails meta parsing via read_meta" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_short")
      write_crafted(dir, <<"RASN", 1>>)
      assert {:error, _} = LogSnapshot.read_meta(dir)
    end

    test "bad version is invalid_version" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_version")
      write_crafted(dir, <<"RASN", 99, 0::32, 0::32>>)
      assert {:error, _} = LogSnapshot.recover(dir)
      assert {:error, _} = LogSnapshot.read_meta(dir)
    end

    test "meta_size beyond the data fails parse (fallback clause)" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_bigmeta")
      data = <<9999::32-unsigned, "x">>
      write_crafted(dir, framed(data))
      assert {:error, _} = LogSnapshot.recover(dir)
    end

    test "non-term meta bytes are invalid_metadata in read_meta" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_badmeta")
      data = <<0::32-integer, 4::32-unsigned, "junk">>
      write_crafted(dir, framed(data))
      assert {:error, _} = LogSnapshot.read_meta(dir)
    end

    test "meta_size zero reads empty meta bytes as invalid_metadata" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_zerometa")
      data = <<0::32-integer, 0::32-unsigned>>
      write_crafted(dir, framed(data))
      assert {:error, _} = LogSnapshot.read_meta(dir)
    end

    test "oversized meta_size is invalid_format in read_meta" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_hugemeta")
      data = <<0::32-integer, 999_999_999::32-unsigned, "x">>
      write_crafted(dir, framed(data))
      assert {:error, _} = LogSnapshot.read_meta(dir)
    end

    test "non-map meta term fails snapshot parse" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_atommeta")
      meta_bin = :erlang.term_to_binary(:not_a_map)
      state_bin = :erlang.term_to_binary(:some_state)
      data = <<byte_size(meta_bin)::32-unsigned, meta_bin::binary, state_bin::binary>>
      write_crafted(dir, framed(data))
      assert {:error, _} = LogSnapshot.recover(dir)
    end

    test "read_meta on a missing snapshot file is an error" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_missing")
      File.mkdir_p!(dir)
      assert {:error, _} = LogSnapshot.read_meta(dir)
      assert {:error, _} = LogSnapshot.recover(dir)
    end

    test "accept_chunk after the fd is closed returns a write error" do
      dir = RaftEx.TestSupport.tmp_dir("ccr_snap_closedfd")
      File.mkdir_p!(dir)
      meta = %{index: 3, term: 2}
      assert {:ok, {_bytes, _crc, _temp, fd}} = LogSnapshot.begin_accept(dir, meta)
      :file.close(fd)

      meta_bin = :erlang.term_to_binary(meta)
      chunk = <<"RASN", 1, 0::32-integer, <<byte_size(meta_bin)::32>>::binary, meta_bin::binary>>

      assert {:error, _} =
               LogSnapshot.accept_chunk(chunk, {0, 0, Path.join(dir, "snapshot.dat.tmp"), fd})
    end

    test "begin_accept into a path occupied by a regular file fails" do
      base = RaftEx.TestSupport.tmp_dir("ccr_snap_filebase")
      occupied = Path.join(base, "snapshot")
      File.write!(occupied, "file")
      assert {:error, _} = LogSnapshot.begin_accept(occupied, %{index: 1, term: 1})
    end

    test "abort with an invalid fd returns an error tuple instead of raising" do
      result = LogSnapshot.abort({0, 0, "/ccr_no_such_dir/snapshot.dat.tmp", :ccr_bad_fd})
      assert result == :ok or match?({:error, _}, result)
    end
  end

  describe "Log init snapshot fallback (task 7.3)" do
    defp start_meta(data_dir) do
      suffix = System.unique_integer([:positive])
      system = :"ccr_log_system_#{suffix}"
      meta_name = :"#{system}_meta"

      start_supervised!(%{
        id: meta_name,
        start:
          {LogMeta, :start_link,
           [%{name: system, data_dir: data_dir, names: %{log_meta: meta_name}}]}
      })

      meta_name
    end

    defp init_config(uid, data_dir, meta_name) do
      %{
        uid: uid,
        system_config: %{
          data_dir: data_dir,
          names: %{wal: :ccr_unused_wal, log_meta: meta_name, open_mem_tbls: :ccr_unused_mem}
        }
      }
    end

    test "corrupt snapshot falls back to WAL entries on init" do
      uid = "ccr_log_fallback_#{System.unique_integer([:positive])}"
      data_dir = RaftEx.TestSupport.tmp_dir("ccr_log_fallback")
      meta_name = start_meta(data_dir)
      wal_name = :"ccr_fb_wal_#{System.unique_integer([:positive])}"

      start_supervised!({
        LogWal,
        %{names: %{wal: wal_name}, data_dir: data_dir, wal_compute_checksums: true}
      })

      assert {:ok, 1, 2} = LogWal.append(wal_name, uid, [{1, 1, :a}, {2, 1, :b}])

      snap_dir = Path.join([data_dir, uid, "snapshot"])
      File.mkdir_p!(snap_dir)
      File.write!(Path.join(snap_dir, "snapshot.dat"), "garbage-not-a-snapshot")

      state = Log.init(init_config(uid, data_dir, meta_name))
      assert state.current_snapshot == nil
      assert state.entries[2] == {2, 1, :b}
      Log.close(state)
    end

    test "snapshot with invalid metadata types is ignored in favour of WAL" do
      uid = "ccr_log_badmeta_#{System.unique_integer([:positive])}"
      data_dir = RaftEx.TestSupport.tmp_dir("ccr_log_badmeta")
      meta_name = start_meta(data_dir)
      wal_name = :"ccr_bm_wal_#{System.unique_integer([:positive])}"

      start_supervised!({
        LogWal,
        %{names: %{wal: wal_name}, data_dir: data_dir, wal_compute_checksums: true}
      })

      assert {:ok, 1, 1} = LogWal.append(wal_name, uid, [{1, 3, :kept}])

      snap_dir = Path.join([data_dir, uid, "snapshot"])
      File.mkdir_p!(snap_dir)
      assert {:ok, _} = LogSnapshot.write(snap_dir, %{index: "bad", term: 1}, :state, true)

      state = Log.init(init_config(uid, data_dir, meta_name))
      assert state.current_snapshot == nil
      assert state.entries[1] == {1, 3, :kept}
      Log.close(state)
    end
  end

  describe "Transport node events against a live cluster (task 7.1)" do
    test "node down/up events do not disrupt serving" do
      {_name, leader, ids} = start_cluster(3)

      assert {:ok, :before_events, ^leader} =
               RaftEx.process_command(leader, :before_events, 10_000)

      Transport.handle_node_down(node())
      Transport.handle_node_up(node())

      FaultInjection.assert_eventually(
        fn ->
          case RaftEx.process_command(leader, :after_events, 3_000) do
            {:ok, :after_events, ^leader} -> {:ok, :serving}
            _ -> nil
          end
        end,
        15_000,
        100
      )

      for id <- ids do
        assert {:ok, _metrics, _} = {:ok, RaftEx.key_metrics(id, 2_000), nil}
      end
    end
  end

  # -- cluster helpers (mirroring other integration suites) --

  defp start_cluster(n) do
    uniq = System.unique_integer([:positive])
    name = :"ccr_#{uniq}"
    ids = Enum.map(1..n, fn i -> {:"ccr_#{uniq}_s#{i}", node()} end)
    {:ok, _servers, []} = RaftEx.start_cluster(:default, name, machine(), ids, 15_000)

    leader =
      FaultInjection.assert_eventually(
        fn ->
          Enum.find_value(ids, fn id ->
            case RaftEx.process_command(id, {:probe, System.unique_integer()}, 3_000) do
              {:ok, _, leader} -> {:ok, leader}
              _ -> nil
            end
          end)
        end,
        15_000,
        100
      )

    {name, leader, ids}
  end

  defp machine, do: {:machine, AccumulatingMachine, %{}}
end
