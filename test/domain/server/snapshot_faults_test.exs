defmodule RaftEx.Domain.Server.SnapshotFaultsTest do
  @moduledoc """
  Snapshot transfer fault scenarios (tasks 5.2, 6.4): chunks arriving with
  no transfer in progress, malformed/short chunks mid-transfer, unwritable
  snapshot directory, and chunk counts 0/1/n+1. Builders follow
  `RpcHandlerTest`; every failure row asserts the failure reply (zeroed
  last_index) and cleared in-progress state.
  """
  use ExUnit.Case, async: false

  alias RaftEx.Domain.Server.{Config, RpcHandler}
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Persistence.LogWal

  @self_id {:server1, node()}
  @leader {:leader, node()}
  @peer2 {:server2, node()}

  setup do
    data_dir = RaftEx.TestSupport.tmp_dir("snapshot_faults_test")
    wal_name = :"sf_wal_#{System.unique_integer([:positive])}"
    start_supervised!({LogWal, %{names: %{wal: wal_name}, data_dir: data_dir}})
    Process.put(:sf_data_dir, data_dir)
    Process.put(:sf_wal_name, wal_name)
    %{data_dir: data_dir}
  end

  defp config do
    struct!(Config,
      id: @self_id,
      uid: "sf-test-uid",
      log_id: "log",
      metrics_key: :sf_metrics,
      machine: {:machine, RaftEx.Domain.Machine.Simple, %{}},
      machine_version: 0,
      effective_machine_version: 0,
      effective_machine_module: RaftEx.Domain.Machine.Simple,
      system_config: %{
        data_dir: Process.get(:sf_data_dir),
        names: %{wal: Process.get(:sf_wal_name)}
      }
    )
  end

  defp state do
    %{
      cfg: config(),
      current_term: 2,
      log: %RaftEx.Infra.Persistence.Log{
        entries: %{},
        range: nil,
        last_term: 0,
        next_index: 0,
        wal_name: Process.get(:sf_wal_name)
      },
      cluster: %{
        @self_id => %{match_index: 0, next_index: 1, voter_status: %{membership: :voter}}
      },
      commit_index: 0,
      leader_id: nil,
      rpc_from: @peer2,
      voted_for: nil,
      snapshot_state: nil
    }
  end

  defp framed_snapshot(meta, mac_state \\ :mac_state) do
    meta_bin = :erlang.term_to_binary(meta)
    mac_bin = :erlang.term_to_binary(mac_state)
    data = <<byte_size(meta_bin)::32-integer, meta_bin::binary, mac_bin::binary>>
    crc = :erlang.crc32(data)
    <<"RASN", 1, crc::32-integer, data::binary>>
  end

  defp rpc(chunk_state, data, meta \\ %{index: 3, term: 2}) do
    %Types.InstallSnapshotRpc{
      term: 2,
      leader_id: @leader,
      meta: meta,
      chunk_state: chunk_state,
      data: data
    }
  end

  defp assert_failure({next, state, effects}) do
    assert next == :follower

    assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{term: 2, last_index: 0}}] =
             effects

    assert state.snapshot_state == nil
    assert Map.get(state, :snapshot_meta) == nil
  end

  test "middle chunk with no transfer in progress fails closed (0 chunks)" do
    assert_failure(RpcHandler.handle_install_snapshot_rpc(rpc(:middle, <<0::32, "x">>), state()))
  end

  test "last chunk with no transfer in progress fails closed (0 chunks)" do
    assert_failure(RpcHandler.handle_install_snapshot_rpc(rpc(:last, <<0::32>>), state()))
  end

  test "first chunk with malformed too-short data fails and leaves no partial state" do
    assert_failure(RpcHandler.handle_install_snapshot_rpc(rpc(:first, <<1, 2>>), state()))
  end

  test "malformed middle chunk aborts the in-flight transfer" do
    meta = %{index: 3, term: 2}

    assert {:receive_snapshot, state1, []} =
             RpcHandler.handle_install_snapshot_rpc(
               rpc(:first, framed_snapshot(meta), meta),
               state()
             )

    assert is_tuple(state1.snapshot_state)
    assert_failure(RpcHandler.handle_install_snapshot_rpc(rpc(:middle, <<1, 2>>, meta), state1))
  end

  test "malformed last chunk aborts the in-flight transfer" do
    meta = %{index: 3, term: 2}

    assert {:receive_snapshot, state1, []} =
             RpcHandler.handle_install_snapshot_rpc(
               rpc(:first, framed_snapshot(meta), meta),
               state()
             )

    assert_failure(RpcHandler.handle_install_snapshot_rpc(rpc(:last, <<1, 2>>, meta), state1))
  end

  test "full snapshot into an unwritable snapshot path fails with a reply, not a crash", %{
    data_dir: data_dir
  } do
    # Occupy the snapshot directory path with a regular file. Setting
    # log.data_dir selects the clause that appends "/snapshot".
    File.write!(Path.join(data_dir, "snapshot"), "occupied")
    state = %{state() | log: %{state().log | data_dir: data_dir}}

    assert_failure(
      RpcHandler.handle_install_snapshot_rpc(
        rpc(:full, framed_snapshot(%{index: 3, term: 2})),
        state
      )
    )
  end

  test "valid full snapshot (exactly 1 chunk) installs" do
    meta = %{index: 3, term: 2}

    {next, state1, effects} =
      RpcHandler.handle_install_snapshot_rpc(rpc(:full, framed_snapshot(meta), meta), state())

    assert next == :follower

    assert [
             {:send_rpc, @leader,
              %Types.InstallSnapshotResult{term: 2, last_index: 3, last_term: 2}}
           ] =
             effects

    assert state1.snapshot_state == nil
    assert state1.commit_index == 3
  end

  test "first + middles + last (n+1 chunks) completes the transfer" do
    meta = %{index: 3, term: 2}

    assert {:receive_snapshot, s1, []} =
             RpcHandler.handle_install_snapshot_rpc(
               rpc(:first, framed_snapshot(meta), meta),
               state()
             )

    # An empty-payload middle chunk (frame header only) appends no bytes,
    # so the file CRC from the first chunk stays valid at completion.
    assert {:receive_snapshot, s2, []} =
             RpcHandler.handle_install_snapshot_rpc(
               rpc(:middle, <<:erlang.crc32(<<>>)::32-integer, <<>>::binary>>, meta),
               s1
             )

    {next, s3, effects} =
      RpcHandler.handle_install_snapshot_rpc(rpc(:last, <<0::32>>, meta), s2)

    assert next == :follower
    assert [{:send_rpc, @leader, %Types.InstallSnapshotResult{last_index: 3}}] = effects
    assert s3.snapshot_state == nil
  end
end
