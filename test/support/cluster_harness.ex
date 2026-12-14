defmodule RaftEx.TestSupport.ClusterHarness do
  @moduledoc """
  Shared cluster bootstrap helpers for integration matrices: unique-named
  cluster startup and leader discovery against the accumulating machine.
  """

  alias RaftEx.TestSupport.AccumulatingMachine
  alias RaftEx.TestSupport.FaultInjection

  @doc "Start an `n`-member cluster with unique ids under `prefix`. Returns `{cluster_name, ids}`."
  def start_cluster(prefix, n) do
    uniq = System.unique_integer([:positive])
    name = :"#{prefix}_#{uniq}"
    ids = Enum.map(1..n, fn i -> {:"#{prefix}_#{uniq}_s#{i}", node()} end)
    {:ok, _servers, []} = RaftEx.start_cluster(:default, name, machine(), ids, 15_000)
    {name, ids}
  end

  @doc "Find the current leader by probing each id until one replies."
  def find_leader(ids, timeout \\ 20_000) do
    FaultInjection.assert_eventually(
      fn ->
        Enum.find_value(ids, fn id ->
          case RaftEx.process_command(id, {:probe, System.unique_integer()}, 3_000) do
            {:ok, _, leader} -> {:ok, leader}
            _ -> nil
          end
        end)
      end,
      timeout,
      100
    )
  end

  @doc "The accumulating-machine config used by the matrix suites."
  def machine, do: {:machine, AccumulatingMachine, %{}}
end
