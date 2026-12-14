defmodule RaftEx.Integration.MembershipRacesTest do
  @moduledoc """
  Membership/leadership race scenarios (task 4.3) and node rejoin
  (task 4.4 in-BEAM form): add/remove racing elections, removal of a
  lagging member, leader loss mid-membership-change, and promotion gated
  on catch-up. Tagged `:faults`. Assertions are on membership-view
  convergence and committed-state outcomes.
  """
  use ExUnit.Case, async: false

  @moduletag :faults

  alias RaftEx.Domain.Utils
  alias RaftEx.TestSupport.AccumulatingMachine
  alias RaftEx.TestSupport.ClusterHarness
  alias RaftEx.TestSupport.FaultInjection

  setup do
    data_dir =
      Path.join(System.tmp_dir!(), "raft_mrt_#{System.unique_integer([:positive])}")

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

    %{}
  end

  defp machine, do: {:machine, AccumulatingMachine, %{}}

  defp start_cluster(n), do: ClusterHarness.start_cluster("mrt", n)

  defp find_leader(ids), do: ClusterHarness.find_leader(ids)

  defp write!(leader, cmd) do
    assert {:ok, ^cmd, ^leader} = RaftEx.process_command(leader, cmd, 10_000)
    cmd
  end

  defp applied(server_id) do
    case RaftEx.local_query(server_id, fn s -> s end, 3_000) do
      {:ok, acc, _} when is_list(acc) -> {:ok, acc}
      _ -> :error
    end
  end

  defp member_set(server_id) do
    case RaftEx.members(server_id, 3_000) do
      {:ok, members, _} when is_list(members) -> {:ok, MapSet.new(members)}
      _ -> :error
    end
  end

  defp membership_of(leader, server_id) do
    case RaftEx.members_info(leader, 3_000) do
      {:ok, info, _} when is_map(info) ->
        case info[server_id] do
          %{voter_status: %{membership: membership}} -> membership
          _ -> nil
        end

      _ ->
        nil
    end
  end

  defp start_extra_server(cluster_name, server_id, initial_members) do
    uid = RaftEx.new_uid(Utils.to_binary(cluster_name))

    config = %{
      id: server_id,
      uid: uid,
      cluster_name: cluster_name,
      log_init_args: %{uid: uid},
      initial_members: initial_members,
      machine: machine()
    }

    assert :ok = RaftEx.start_server(:default, config)
    server_id
  end

  defp assert_views_converge(ids) do
    FaultInjection.assert_eventually(
      fn ->
        views =
          ids
          |> Enum.map(&member_set/1)
          |> Enum.filter(&match?({:ok, _}, &1))
          |> Enum.map(&elem(&1, 1))

        if views != [] and views |> Enum.uniq() |> length() == 1,
          do: {:ok, hd(views)}
      end,
      20_000,
      100
    )
  end

  defp assert_accs_converged(ids) do
    FaultInjection.assert_eventually(
      fn ->
        accs =
          ids
          |> Enum.map(&applied/1)
          |> Enum.filter(&match?({:ok, _}, &1))
          |> Enum.map(&elem(&1, 1))

        if accs != [] and accs |> Enum.uniq() |> length() == 1, do: {:ok, hd(accs)}
      end,
      20_000,
      100
    )
  end

  test "add_member racing an election converges on one membership view" do
    {name, ids} = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)
    followers = Enum.reject(ids, &(&1 == leader))

    FaultInjection.partition(elem(leader, 0))
    on_exit(fn -> FaultInjection.heal(elem(leader, 0)) end)
    new_leader = find_leader(followers)

    new_id = {:"mrt_extra_#{System.unique_integer([:positive])}", node()}
    start_extra_server(name, new_id, ids)

    task =
      Task.async(fn ->
        _ = RaftEx.trigger_election(hd(followers), 5_000)
        RaftEx.add_member(new_leader, new_id, :non_voter, 15_000)
      end)

    _result = Task.await(task, 30_000)
    FaultInjection.heal(elem(leader, 0))

    view = assert_views_converge(ids ++ [new_id])
    # One durable outcome on every member (view is a single agreed set);
    # the original members are never lost by the race.
    assert MapSet.subset?(MapSet.new(ids), view)
    write!(find_leader(ids ++ [new_id]), :after_race)
    assert_accs_converged(ids)
  end

  test "removing a lagging partitioned member succeeds and the rest converge" do
    {_name, ids} = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)
    [lagging, other] = Enum.reject(ids, &(&1 == leader))

    FaultInjection.partition(elem(lagging, 0))
    on_exit(fn -> FaultInjection.heal(elem(lagging, 0)) end)
    cmds = for i <- 1..5, do: write!(leader, {:lag, i})

    FaultInjection.assert_eventually(
      fn ->
        case RaftEx.remove_member(leader, lagging, 3_000) do
          {:ok, _, _} -> {:ok, :removed}
          _ -> nil
        end
      end,
      20_000,
      500
    )

    FaultInjection.assert_eventually(
      fn ->
        case member_set(leader) do
          {:ok, set} -> if not MapSet.member?(set, lagging), do: {:ok, set}
          :error -> nil
        end
      end,
      15_000,
      100
    )

    FaultInjection.heal(elem(lagging, 0))
    write!(leader, :after_remove)
    acc = assert_accs_converged([leader, other])
    assert Enum.all?(cmds, &(&1 in acc))
    assert :after_remove in acc
  end

  test "leader loss mid-membership-change converges to a single membership view" do
    {name, ids} = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)

    new_id = {:"mrt_extra_#{System.unique_integer([:positive])}", node()}
    start_extra_server(name, new_id, ids)

    task = Task.async(fn -> RaftEx.add_member(leader, new_id, :non_voter, 15_000) end)
    Process.sleep(30)
    FaultInjection.crash(elem(leader, 0))
    _restart = RaftEx.restart_server(:default, leader)
    _result = Task.await(task, 30_000)

    view = assert_views_converge(ids ++ [new_id])
    survivors = Enum.reject(ids, &(&1 == leader))
    assert MapSet.subset?(MapSet.new(survivors), view)
    new_leader = find_leader(ids ++ [new_id])
    write!(new_leader, :after_mid_change)
    assert_accs_converged(Enum.reject(ids, &(&1 == leader)) ++ [leader])
  end

  test "promotion is gated on catch-up: lagging member is not made voter early" do
    {name, ids} = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)

    new_id = {:"mrt_extra_#{System.unique_integer([:positive])}", node()}
    start_extra_server(name, new_id, ids)

    FaultInjection.assert_eventually(
      fn ->
        case RaftEx.add_member(leader, new_id, :non_voter, 3_000) do
          {:ok, _, _} -> {:ok, :added}
          _ -> nil
        end
      end,
      20_000,
      500
    )

    FaultInjection.partition(elem(new_id, 0))
    on_exit(fn -> FaultInjection.heal(elem(new_id, 0)) end)
    cmds = for i <- 1..6, do: write!(leader, {:promo_lag, i})

    _early = RaftEx.promote_member(leader, new_id, 1_500)
    refute membership_of(leader, new_id) == :voter

    FaultInjection.heal(elem(new_id, 0))

    FaultInjection.assert_eventually(
      fn ->
        case applied(new_id) do
          {:ok, acc} -> if Enum.all?(cmds, &(&1 in acc)), do: {:ok, acc}
          :error -> nil
        end
      end,
      20_000,
      100
    )

    FaultInjection.assert_eventually(
      fn ->
        case RaftEx.promote_member(leader, new_id, 3_000) do
          {:ok, _, _} -> {:ok, :promoted}
          _ -> nil
        end
      end,
      20_000,
      500
    )

    FaultInjection.assert_eventually(
      fn -> if membership_of(leader, new_id) == :voter, do: {:ok, :voter} end,
      20_000,
      100
    )
  end

  test "restarted member rejoins and catches up (in-BEAM nodedown/rejoin form, task 4.4)" do
    {_name, ids} = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)
    follower = Enum.find(ids, &(&1 != leader))

    :gen_statem.stop(Process.whereis(elem(follower, 0)))
    cmds = for i <- 1..4, do: write!(leader, {:rejoin, i})

    assert :ok = RaftEx.restart_server(:default, follower)

    FaultInjection.assert_eventually(
      fn ->
        case applied(follower) do
          {:ok, acc} -> if Enum.all?(cmds, &(&1 in acc)), do: {:ok, acc}
          :error -> nil
        end
      end,
      20_000,
      100
    )

    write!(find_leader(ids), :after_rejoin)
    assert_accs_converged(ids)
  end
end
