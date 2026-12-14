defmodule RaftEx.Integration.CrashRestartMatrixTest do
  @moduledoc """
  Crash-point matrix (tasks 3.3, 3.4): leader hard-killed during command
  batching, follower killed during catch-up, repeated crash-restart
  cycles, and leader killed after compaction with a lagging follower.
  Tagged `:faults` (opt-in tier); assertions are on committed state
  outcomes via eventually-style bounded waits, never on timing.
  """
  use ExUnit.Case, async: false

  @moduletag :faults

  alias RaftEx.TestSupport.AccumulatingMachine
  alias RaftEx.TestSupport.ClusterHarness
  alias RaftEx.TestSupport.FaultInjection

  setup do
    data_dir =
      Path.join(System.tmp_dir!(), "raft_crmt_#{System.unique_integer([:positive])}")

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

  defp start_cluster(n), do: elem(ClusterHarness.start_cluster("crmt", n), 1)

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

  defp assert_contains_all(ids, cmds) do
    FaultInjection.assert_eventually(
      fn -> if all_present?(ids, cmds), do: {:ok, :all_present} end,
      60_000,
      100
    )
  end

  defp all_present?(ids, cmds) do
    accs = Enum.map(ids, &applied/1)

    Enum.all?(accs, &match?({:ok, _acc}, &1)) and
      Enum.all?(cmds, fn cmd -> Enum.all?(accs, &(cmd in elem(&1, 1))) end)
  end

  defp kill(server_id) do
    FaultInjection.crash(elem(server_id, 0))
  end

  defp restart(server_id) do
    # Supervisor may already have restarted the process; either outcome is
    # fine as long as the server answers queries again (asserted by callers).
    _ = RaftEx.restart_server(:default, server_id)
    :ok
  end

  test "leader hard-killed during batching: committed writes survive, service continues" do
    ids = start_cluster(3)
    leader = find_leader(ids)
    for i <- 0..4, do: write!(leader, {:before, i})

    parent = self()

    writer =
      Task.async(fn ->
        results =
          for i <- 1..30 do
            case RaftEx.process_command(leader, {:batch, i}, 1_500) do
              {:ok, _, _} -> {:ok, {:batch, i}}
              _ -> :rejected
            end
          end

        send(parent, {:writer_done, results})
        results
      end)

    Process.sleep(60)
    kill(leader)
    results = Task.await(writer, 30_000)
    committed = for {:ok, cmd} <- results, do: cmd

    survivors = Enum.reject(ids, &(&1 == leader))
    new_leader = find_leader(ids)
    assert new_leader in ids
    _ = survivors
    write!(new_leader, :after_crash_batch)

    expected = Enum.map(0..4, &{:before, &1}) ++ committed ++ [:after_crash_batch]
    assert_contains_all(ids, expected)
  end

  test "follower killed during catch-up recovers fully after restart" do
    ids = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before)
    follower = Enum.find(ids, &(&1 != leader))

    FaultInjection.partition(elem(follower, 0))
    cmds = for i <- 1..8, do: write!(leader, {:catchup, i})

    kill(follower)
    restart(follower)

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
  end

  test "repeated crash-restart cycles preserve every committed entry" do
    ids = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, {:cycle, 0})
    followers = Enum.reject(ids, &(&1 == leader))

    all_cmds =
      Enum.reduce(1..3, [{:cycle, 0}], fn i, acc ->
        victim = Enum.at(followers, rem(i, length(followers)))
        kill(victim)
        restart(victim)
        current_leader = find_leader(ids)
        write!(current_leader, {:cycle, i})
        acc ++ [{:cycle, i}]
      end)

    assert_contains_all(ids, all_cmds)
  end

  test "leader killed after compaction: lagging follower still catches up fully" do
    ids = start_cluster(3)
    leader = find_leader(ids)
    write!(leader, :before_snap)
    follower = Enum.find(ids, &(&1 != leader))

    FaultInjection.partition(elem(follower, 0))
    on_exit(fn -> FaultInjection.heal(elem(follower, 0)) end)

    cmds = for i <- 1..10, do: write!(leader, {:snap, i})
    assert :ok == RaftEx.trigger_compaction(leader)
    # One more applied entry so the snapshot gauge publishes the new index.
    post_compact = write!(leader, :post_compact)
    cmds = cmds ++ [post_compact]

    # Leader is killed right after the compaction request + a further
    # applied write; the lagging follower must still catch up fully
    # (via snapshot and/or log replication) under the new leader.
    kill(leader)
    FaultInjection.heal(elem(follower, 0))

    new_leader = find_leader(ids)
    write!(new_leader, :after_snap_crash)

    assert_contains_all(ids, [:before_snap] ++ cmds ++ [:after_snap_crash])
  end
end
