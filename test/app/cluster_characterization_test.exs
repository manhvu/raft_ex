defmodule RaftEx.App.ClusterCharacterizationTest do
  @moduledoc """
  Characterization/timing test for cluster formation before the
  polling-loop refactor (task 2.4). Records that a single-node cluster
  forms (and a leader is found) well within the configured timeout on
  the current fixed-sleep implementation; group 5.2 reuses this as the
  before-timing and adds the immediate-return unit proof.
  """
  use ExUnit.Case, async: false

  alias RaftEx.Domain.Machine

  setup do
    data_dir =
      Path.join(System.tmp_dir!(), "raft_char_cluster_#{System.unique_integer([:positive])}")

    File.mkdir_p!(data_dir)

    RaftEx.App.System.stop_default()
    :persistent_term.erase({:"$ra_system", :default})
    RaftEx.start_in(data_dir)

    on_exit(fn ->
      for [name] <- :ets.match(:ra_state, {:"$1", :_, :_}) do
        case Process.whereis(name) do
          nil -> :ok
          pid -> :gen_statem.stop(pid)
        end
      end

      :ets.match_delete(:ra_state, {:_, :_, :_})
      :persistent_term.erase({:"$ra_system", :default})
      File.rm_rf(data_dir)
    end)

    :ok
  end

  test "single-node cluster forms and elects a leader within timeout" do
    machine =
      {:machine, Machine.Simple,
       %{simple_fun: fn cmd, state -> {state, cmd} end, initial_state: 0}}

    name = :"char_cluster_#{System.unique_integer([:positive])}"

    {elapsed_us, result} =
      :timer.tc(fn ->
        RaftEx.form_cluster(name, machine, [node()], timeout: 5_000)
      end)

    assert {:ok, [_sid | _]} = result
    # Before-timing bound: current implementation includes a fixed
    # 200 ms settle plus 100-200 ms polls, so this must be comfortably
    # under the 5 s formation timeout on a developer machine.
    assert elapsed_us < 5_000_000
  end
end
