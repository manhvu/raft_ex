defmodule RaftEx.Domain.Server.Accessors do
  @moduledoc """
  State accessors extracted from Domain.Server.
  """

  alias RaftEx.Domain.Server.{Cluster, Config}
  alias RaftEx.Infra.Persistence.Log

  # ---------------------------------------------------------------------------
  # Public state accessors
  # ---------------------------------------------------------------------------

  def id(%{cfg: %Config{id: id}}), do: id
  def uid(%{cfg: %Config{uid: uid}}), do: uid
  def log_id(%{cfg: %Config{log_id: log_id}}), do: log_id
  def system_config(%{cfg: %Config{system_config: sc}}), do: sc
  def leader_id(state), do: Map.get(state, :leader_id)
  def clear_leader_id(state), do: Map.put(state, :leader_id, nil)
  def current_term(%{current_term: ct}), do: ct
  def machine_version(%{cfg: %Config{machine_version: mv}}), do: mv
  def machine(%{cfg: %Config{machine: m}}), do: m

  def new?(%{log: log}), do: Log.next_index(log) == 1
  def fully_persisted?(%{log: log}), do: Log.last_written(log) == Log.last_index_term(log)

  def get_membership(%{cfg: %Config{id: id, uid: uid}, cluster: cluster} = state) do
    Cluster.get_membership(cluster, id, uid, Map.get(state, :membership, :voter))
  end

  def get_membership(cluster, %{cfg: %Config{id: id, uid: uid}} = state) when is_map(cluster) do
    Cluster.get_membership(cluster, id, uid, Map.get(state, :membership, :voter))
  end

  def peers(%{cfg: %Config{id: id}, cluster: cluster}),
    do: Cluster.peers(id, cluster)

  def update_peer(peer_id, update, %{cluster: cluster} = state) when is_map(update),
    do: %{state | cluster: Cluster.update_peer(peer_id, update, cluster)}
end
