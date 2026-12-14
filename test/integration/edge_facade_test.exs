defmodule RaftEx.Integration.EdgeFacadeTest do
  @moduledoc """
  Facade-level edge cases (tasks 6.3, 6.4, 6.5): unknown servers/members,
  duplicate start/delete, empty and oversized commands, and bounded
  behaviour under zero/tiny timeouts. Every case asserts a structured
  outcome within a bounded time — never a hang or a crash of the caller.
  """
  use ExUnit.Case, async: false

  alias RaftEx.TestSupport.AccumulatingMachine
  alias RaftEx.TestSupport.ClusterHarness
  alias RaftEx.TestSupport.FaultInjection

  setup do
    data_dir =
      Path.join(System.tmp_dir!(), "raft_eft_#{System.unique_integer([:positive])}")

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

  defp start_cluster(n), do: ClusterHarness.start_cluster("eft", n)

  defp find_leader(ids), do: ClusterHarness.find_leader(ids)

  defp applied(server_id) do
    {:ok, acc, _} = RaftEx.local_query(server_id, fn s -> s end, 5_000)
    acc
  end

  defp bounded(fun, budget_ms \\ 5_000) do
    started = System.monotonic_time(:millisecond)
    result = fun.()
    elapsed = System.monotonic_time(:millisecond) - started
    assert elapsed < budget_ms
    result
  end

  test "unknown server operations fail with structured errors, promptly" do
    ghost = {:eft_ghost_missing, node()}

    assert {:error, _} = bounded(fn -> RaftEx.process_command(ghost, :x, 800) end)
    assert {:error, _} = bounded(fn -> RaftEx.local_query(ghost, fn s -> s end, 800) end)
    assert {:error, _} = bounded(fn -> RaftEx.members(ghost, 800) end)
  end

  test "command to a suspended leader fails bounded and never hangs" do
    {_name, ids} = start_cluster(1)
    leader = find_leader(ids)
    FaultInjection.partition(elem(leader, 0))
    on_exit(fn -> FaultInjection.heal(elem(leader, 0)) end)

    result = bounded(fn -> RaftEx.process_command(leader, :while_suspended, 800) end)
    refute match?({:ok, _, _}, result)

    FaultInjection.heal(elem(leader, 0))
    assert {:ok, :resumed, ^leader} = RaftEx.process_command(leader, :resumed, 10_000)
  end

  test "zero timeout on a live leader returns promptly (ok or structured timeout)" do
    {_name, ids} = start_cluster(1)
    leader = find_leader(ids)

    result = bounded(fn -> RaftEx.process_command(leader, :zero_timeout, 0) end)

    assert match?({:ok, _, _}, result) or match?({:error, _}, result) or
             match?({:timeout, _}, result)
  end

  test "duplicate start_cluster with same name/ids does not crash and cluster keeps serving" do
    {name, ids} = start_cluster(1)
    leader = find_leader(ids)
    assert {:ok, :before_dup, ^leader} = RaftEx.process_command(leader, :before_dup, 10_000)

    second =
      bounded(fn -> RaftEx.start_cluster(:default, name, machine(), ids, 5_000) end, 15_000)

    assert match?({:ok, _, _}, second) or match?({:error, _}, second)

    assert {:ok, :after_dup, ^leader} = RaftEx.process_command(leader, :after_dup, 10_000)
    assert applied(leader) |> Enum.member?(:after_dup)
  end

  test "delete_cluster followed by a second delete is bounded and structured" do
    {_name, ids} = start_cluster(1)
    leader = find_leader(ids)
    assert {:ok, :before_del, ^leader} = RaftEx.process_command(leader, :before_del, 10_000)

    first = bounded(fn -> RaftEx.delete_cluster(ids, 5_000) end, 15_000)
    assert match?({:ok, _}, first) or match?({:error, _}, first)

    second = bounded(fn -> RaftEx.delete_cluster(ids, 2_000) end, 15_000)
    assert match?({:ok, _}, second) or match?({:error, _}, second)
  end

  test "empty command round-trips on a 1-node cluster" do
    {_name, ids} = start_cluster(1)
    leader = find_leader(ids)

    assert {:ok, "", ^leader} = RaftEx.process_command(leader, "", 10_000)
    assert Enum.member?(applied(leader), "")
  end

  test "oversized command round-trips and replicates to followers" do
    {_name, ids} = start_cluster(3)
    leader = find_leader(ids)
    big = :binary.copy("raft-ex-edge-", 20_000)
    assert byte_size(big) > 200_000

    assert {:ok, ^big, ^leader} = RaftEx.process_command(leader, big, 15_000)

    FaultInjection.assert_eventually(
      fn ->
        if Enum.all?(ids, fn id -> Enum.member?(applied(id), big) end),
          do: {:ok, :replicated}
      end,
      20_000,
      100
    )
  end

  test "remove_member of an unknown member is a bounded structured error" do
    {_name, ids} = start_cluster(3)
    leader = find_leader(ids)
    ghost = {:eft_ghost_member, node()}

    result = bounded(fn -> RaftEx.remove_member(leader, ghost, 2_000) end)
    assert match?({:error, _}, result) or match?({:timeout, _}, result)

    # Cluster unaffected.
    assert {:ok, :still_alive, ^leader} = RaftEx.process_command(leader, :still_alive, 10_000)
  end

  test "add_member of an existing member is bounded and does not disrupt the cluster" do
    {_name, ids} = start_cluster(3)
    leader = find_leader(ids)
    follower = Enum.find(ids, &(&1 != leader))

    result = bounded(fn -> RaftEx.add_member(leader, follower, :voter, 2_000) end)
    assert result != nil

    assert {:ok, :still_serving, ^leader} =
             RaftEx.process_command(leader, :still_serving, 10_000)
  end

  test "ping to a nonexistent remote node returns a bounded structured error" do
    ghost = {:eft_ghost_remote, :"eft_no_such_node@127.0.0.1"}
    assert {:error, _} = bounded(fn -> RaftEx.ping(ghost, 500) end)
  end

  test "start_server with an invalid uid is rejected structurally" do
    config = %{
      id: {:eft_bad_uid, node()},
      uid: "not valid base64 uri!!",
      cluster_name: :eft_bad,
      log_init_args: %{uid: "x"},
      initial_members: [],
      machine: machine()
    }

    assert {:error, _} = bounded(fn -> RaftEx.start_server(:default, config) end)
  end
end
