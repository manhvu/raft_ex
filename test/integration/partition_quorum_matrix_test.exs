defmodule RaftEx.Integration.PartitionQuorumMatrixTest do
  @moduledoc """
  Partition/quorum and cluster-size matrices (tasks 3.1, 3.2, 6.1).

  Partitions are simulated in-BEAM by suspending processes
  (`FaultInjection.partition/1`): a suspended member is *unresponsive*
  (timers frozen too), which is the honest label for these rows. Majority
  rows assert commits continue; minority rows assert a write submitted to
  the live minority side is rejected (never ok) and never applied there;
  every row ends with heal + convergence to identical applied state.
  """
  use ExUnit.Case, async: false

  alias RaftEx.TestSupport.AccumulatingMachine
  alias RaftEx.TestSupport.ClusterHarness
  alias RaftEx.TestSupport.FaultInjection

  setup do
    data_dir =
      Path.join(System.tmp_dir!(), "raft_pqmt_#{System.unique_integer([:positive])}")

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

  defp machine, do: {:machine, AccumulatingMachine, %{}}

  defp start_cluster(n), do: elem(ClusterHarness.start_cluster("pqmt", n), 1)

  defp find_leader(ids), do: ClusterHarness.find_leader(ids)

  defp write!(leader, cmd) do
    assert {:ok, ^cmd, ^leader} = RaftEx.process_command(leader, cmd, 10_000)
  end

  defp attempt_write(server_id, cmd, timeout) do
    case RaftEx.process_command(server_id, cmd, timeout) do
      {:ok, _, _} = ok -> {:committed, ok}
      other -> {:rejected, other}
    end
  end

  defp applied(server_id) do
    {:ok, acc, _leader} = RaftEx.local_query(server_id, fn s -> s end, 3_000)
    acc
  end

  defp assert_converged(ids) do
    FaultInjection.assert_eventually(
      fn ->
        accs = Enum.map(ids, &applied/1)
        if accs |> Enum.uniq() |> length() == 1, do: {:ok, hd(accs)}
      end,
      15_000,
      100
    )
  end

  defp name({name, _node}), do: name

  test "3-node: majority commits while a follower is partitioned; heal converges" do
    ids = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)
    follower = Enum.find(ids, &(&1 != leader))

    FaultInjection.partition(name(follower))
    on_exit(fn -> FaultInjection.heal(name(follower)) end)

    write!(leader, :during_partition)

    FaultInjection.heal(name(follower))
    acc = assert_converged(ids)
    assert :during_partition in acc
    assert :before in acc
  end

  test "3-node: live minority side cannot commit while leader+follower are partitioned" do
    ids = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)
    [f1, f2] = Enum.reject(ids, &(&1 == leader))

    FaultInjection.partition_all([name(leader), name(f1)])
    on_exit(fn -> FaultInjection.heal_all([name(leader), name(f1)]) end)

    assert {:rejected, _} = attempt_write(f2, :minority_cmd, 2_000)
    refute :minority_cmd in applied(f2)

    FaultInjection.heal_all([name(leader), name(f1)])
    new_leader = find_leader(ids)
    write!(new_leader, :after_heal)
    acc = assert_converged(ids)
    assert :after_heal in acc
  end

  @tag :faults
  test "5-node: majority of three commits while two followers are partitioned" do
    ids = start_cluster(5)
    leader = find_leader(ids)
    write!(leader, :before)
    followers = Enum.reject(ids, &(&1 == leader)) |> Enum.take(2)

    FaultInjection.partition_all(Enum.map(followers, &name/1))
    on_exit(fn -> FaultInjection.heal_all(Enum.map(followers, &name/1)) end)

    write!(leader, :five_during)

    FaultInjection.heal_all(Enum.map(followers, &name/1))
    acc = assert_converged(ids)
    assert :five_during in acc
  end

  test "4-node: two live members cannot commit (quorum is three); heal restores" do
    ids = start_cluster(4)
    leader = find_leader(ids)
    write!(leader, :before)
    followers = Enum.reject(ids, &(&1 == leader))
    [f1, f2, _f3] = followers

    FaultInjection.partition_all([name(f1), name(f2)])
    on_exit(fn -> FaultInjection.heal_all([name(f1), name(f2)]) end)

    assert {:rejected, _} = attempt_write(leader, :four_no_quorum, 2_000)
    refute :four_no_quorum in applied(leader)

    FaultInjection.heal_all([name(f1), name(f2)])
    write!(find_leader(ids), :four_restored)
    acc = assert_converged(ids)
    assert :four_restored in acc
  end

  @tag :faults
  test "6-node: four live commit, three live cannot (quorum is four)" do
    ids = start_cluster(6)
    leader = find_leader(ids)
    write!(leader, :before)
    followers = Enum.reject(ids, &(&1 == leader))
    [f1, f2, f3 | _rest] = followers

    FaultInjection.partition_all([name(f1), name(f2)])
    on_exit(fn -> FaultInjection.heal_all([name(f1), name(f2), name(f3)]) end)

    write!(leader, :six_with_four)

    FaultInjection.partition(name(f3))
    assert {:rejected, _} = attempt_write(leader, :six_no_quorum, 2_000)
    refute :six_no_quorum in applied(leader)

    FaultInjection.heal_all([name(f1), name(f2), name(f3)])
    write!(find_leader(ids), :six_restored)
    acc = assert_converged(ids)
    assert :six_restored in acc
    assert :six_with_four in acc
  end

  test "1-node cluster commits alone; 2-node cluster needs both members" do
    ids1 = start_cluster(1)
    leader1 = find_leader(ids1)
    write!(leader1, :solo)
    assert :solo in applied(hd(ids1))

    ids2 = start_cluster(2)
    leader2 = find_leader(ids2)
    write!(leader2, :pair_before)
    follower2 = Enum.find(ids2, &(&1 != leader2))

    FaultInjection.partition(name(follower2))
    on_exit(fn -> FaultInjection.heal(name(follower2)) end)

    assert {:rejected, _} = attempt_write(leader2, :pair_no_quorum, 2_000)
    refute :pair_no_quorum in applied(leader2)

    FaultInjection.heal(name(follower2))
    write!(find_leader(ids2), :pair_restored)
    acc = assert_converged(ids2)
    assert :pair_restored in acc
  end
end
