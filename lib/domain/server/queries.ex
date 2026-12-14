defmodule RaftEx.Domain.Server.Queries do
  @moduledoc """
  State and machine queries extracted from Domain.Server.
  """

  alias RaftEx.Domain.Machine
  alias RaftEx.Domain.Server.Config

  # ---------------------------------------------------------------------------
  # State queries (used by ServerProc for call replies)
  # ---------------------------------------------------------------------------

  def state_query(:members, %{cluster: c}), do: Map.keys(c)
  def state_query(:members_info, %{cluster: c}), do: c
  def state_query(:leader, state), do: Map.get(state, :leader_id)
  def state_query(:machine, %{machine_state: ms}), do: ms
  def state_query(:last_applied, state), do: Map.get(state, :last_applied)

  def state_query(:initial_members, %{cluster: c} = state),
    do: Map.get(state, :initial_members, Map.keys(c))

  def state_query(:overview, state), do: overview(state)
  def state_query(_, state), do: state

  def overview(state) do
    Map.take(state, [
      :current_term,
      :commit_index,
      :last_applied,
      :cluster,
      :leader_id,
      :voted_for,
      :membership
    ])
  end

  def machine_query(query_fun, %{
        cfg: %Config{
          effective_machine_module: mac_mod,
          effective_machine_version: mac_ver
        },
        machine_state: mac_state,
        last_applied: last,
        current_term: term
      }) do
    ctx = %{index: last, term: term, machine_version: mac_ver}
    result = Machine.query(mac_mod, query_fun, mac_state, ctx)
    {{last, term}, result}
  end
end
