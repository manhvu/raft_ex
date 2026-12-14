defmodule RaftEx.Infra.Network.Distribution do
  @moduledoc """
  Helpers for setting up distributed Erlang for RaftEx clusters.
  """

  require Logger
  alias RaftEx.Error

  @doc false
  def set_cookie(_cookie) do
    # Changing the cookie of an already running node breaks its EPMD handshake
    # with new peers. Before distribution starts, :nonode@nohost has no cookie
    # to change either, so this compatibility hook is a no-op in both cases.
    :ok
  end

  @doc """
  Start distributed Erlang for the current node.
  """
  def start(opts \\ []) do
    cookie = Access.get(opts, :cookie, :raft_ex)
    set_cookie(cookie)

    case Node.start(hidden_node_name(), hidden: true) do
      {:ok, pid} when is_pid(pid) ->
        Logger.info("RaftEx.Infra.Network.Distribution: started hidden node #{inspect(node())}")
        pid

      {:error, :already_started} ->
        already_started()

      {:error, {:already_started, _pid}} ->
        already_started()

      {:error, reason} ->
        Logger.error(
          "RaftEx.Infra.Network.Distribution: failed to start node: #{inspect(reason)}"
        )

        {:error, reason}
    end
  end

  defp already_started do
    Logger.debug("RaftEx.Infra.Network.Distribution: node already started")
    :ok
  end

  # A hidden node still needs a name of its own; deriving one from the
  # hostname lets Node.start/2 bring distribution up as hidden. Hostnames
  # without a dot are not valid longnames (peers using @127.0.0.1 longnames
  # cannot connect to them), so fall back to the loopback longname then.
  defp hidden_node_name do
    host =
      case :inet.gethostname() do
        {:ok, name} -> to_string(name)
        _ -> "127.0.0.1"
      end

    host = if String.contains?(host, "."), do: host, else: "127.0.0.1"

    String.to_atom("raft_ex_hidden@#{host}")
  end

  @doc """
  Connect to a list of seed nodes.
  """
  @spec connect_to_seeds([node()], atom()) :: [node()]
  def connect_to_seeds(seeds, cookie \\ :raft_ex) do
    if Node.alive?() do
      _ = cookie
      Enum.filter(seeds, fn seed -> seed != node() and connect_seed(seed) end)
    else
      Logger.warning(
        "RaftEx.Infra.Network.Distribution: node not alive, skipping seed connection"
      )

      []
    end
  end

  defp connect_seed(seed) do
    case Node.connect(seed) do
      true ->
        Logger.info("RaftEx.Infra.Network.Distribution: connected to seed #{inspect(seed)}")
        true

      false ->
        Logger.warning(
          "RaftEx.Infra.Network.Distribution: failed to connect to seed #{inspect(seed)}"
        )

        false
    end
  rescue
    exception ->
      _ = Error.report(:transport_send, exception)
      false
  end

  @doc """
  Return all visible cluster nodes (including self).
  """
  @spec cluster_nodes() :: [node()]
  def cluster_nodes do
    [node() | Node.list()]
  end

  @doc """
  Build deterministic server IDs from a list of nodes.

  Nodes are sorted so every node in the cluster produces the same mapping
  regardless of the order in which they were supplied.
  """
  @spec build_server_ids([node()], atom()) :: [RaftEx.Domain.Types.server_id()]
  def build_server_ids(nodes, prefix \\ :server) do
    nodes
    |> Enum.sort()
    |> Enum.with_index(1)
    |> Enum.map(fn {n, i} -> {String.to_atom("#{prefix}#{i}"), n} end)
  end
end
