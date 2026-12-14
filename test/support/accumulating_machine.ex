defmodule RaftEx.TestSupport.AccumulatingMachine do
  @moduledoc """
  Test state machine that appends every command to a list state and
  replies with the command itself, so tests can assert exactly-once,
  in-order application via `local_query` and convergence across members.
  """

  @behaviour RaftEx.Domain.Machine

  @impl RaftEx.Domain.Machine
  def init(_conf), do: []

  @impl RaftEx.Domain.Machine
  def apply(_meta, cmd, acc) when is_list(acc), do: {acc ++ [cmd], cmd}

  def tick(acc), do: acc

  def version(acc), do: length(acc)

  def aux(acc), do: acc
end
