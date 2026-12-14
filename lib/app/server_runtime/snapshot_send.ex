defmodule RaftEx.App.ServerRuntime.SnapshotSend do
  @moduledoc """
  Snapshot chunk sending and peer-status timers extracted from ServerRuntime.
  """

  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.Cluster
  alias RaftEx.Infra.Network.Transport
  alias RaftEx.Infra.Observability.Metrics
  alias RaftEx.Infra.Persistence.LogSnapshot

  @doc false
  def snapshot_send_timeout(%{conf: conf}, peer_id) do
    timeout = Map.get(conf, :snapshot_send_timeout_ms, 30_000)
    {:state_timeout, timeout, {:snapshot_send_timeout, peer_id}}
  end

  @doc false
  def reset_snapshot_timer(%{conf: conf} = state, actions) do
    timeout = Map.get(conf, :snapshot_transfer_timeout_ms, 30_000)
    {state, [{:state_timeout, timeout, :snapshot_transfer_timeout} | actions]}
  end

  # Guarantees every synchronous caller gets exactly one reply. Direct
  # `:gen_statem.reply/2` sends leave a `{:replied, from}` marker in the
  # accumulator (stripped before returning to `gen_statem`); a deferred
  # consistent query or aux command legitimately answers later, so those are
  # exempt. Anything else that produced no reply would hang the caller until
  # its own timeout, so fail it fast here instead.

  @doc false
  def send_next_snapshot_chunk(peer_id, send_state, state0, actions) do
    chunk_size = Map.get(state0.conf, :snapshot_chunk_size, 65_536)
    snap_dir = snapshot_dir(state0)

    case LogSnapshot.read_chunk(
           send_state.read_state,
           chunk_size,
           snap_dir
         ) do
      {:ok, data, :last} ->
        Metrics.inc(:snapshot_chunks_sent)
        chunk_state = if send_state.offset == 0, do: :full, else: :last
        payload = if chunk_state == :full, do: send_state.snap_state, else: data

        rpc = %RaftEx.Domain.Types.InstallSnapshotRpc{
          term: send_state.term,
          leader_id: send_state.leader_id,
          meta: send_state.meta,
          chunk_state: chunk_state,
          data: payload
        }

        send_snapshot_rpc(peer_id, rpc, state0)

        sends = Map.delete(Map.get(state0, :snapshot_sends, %{}), peer_id)
        state = Map.put(state0, :snapshot_sends, sends)
        state = update_peer_status(state, peer_id, :normal)
        {state, actions}

      {:ok, data, {:next, new_read_state}} ->
        Metrics.inc(:snapshot_chunks_sent)
        chunk_state = if send_state.offset == 0, do: :first, else: :middle

        rpc = %RaftEx.Domain.Types.InstallSnapshotRpc{
          term: send_state.term,
          leader_id: send_state.leader_id,
          meta: send_state.meta,
          chunk_state: chunk_state,
          data: data
        }

        send_snapshot_rpc(peer_id, rpc, state0)

        new_read_state =
          case send_state.read_state do
            {crc, _} when is_integer(crc) -> {crc, new_read_state}
            _ -> new_read_state
          end

        new_send_state = %{
          send_state
          | read_state: new_read_state,
            offset: send_state.offset + chunk_size
        }

        sends = Map.put(Map.get(state0, :snapshot_sends, %{}), peer_id, new_send_state)
        state = Map.put(state0, :snapshot_sends, sends)
        {state, [{:next_event, :info, {:send_snapshot_chunk, peer_id}} | actions]}

      {:error, _reason} ->
        sends = Map.delete(Map.get(state0, :snapshot_sends, %{}), peer_id)
        state = Map.put(state0, :snapshot_sends, sends)
        state = update_peer_status(state, peer_id, :normal)
        {state, actions}
    end
  end

  defp send_snapshot_rpc({name, node} = _peer_id, rpc, state)
       when node == node() do
    sender = Server.id(state.server_state)

    case Process.whereis(name) do
      nil -> :ok
      pid -> :gen_statem.cast(pid, {self(), {:rpc, sender, rpc}})
    end
  end

  defp send_snapshot_rpc(peer_id, rpc, state) do
    Transport.send_rpc(peer_id, rpc, sender: Server.id(state.server_state))
  end

  @doc false
  def snapshot_dir(%{server_state: %{log: %{data_dir: dir}}}) when is_binary(dir) do
    Path.join(dir, "snapshot")
  end

  @doc false
  def snapshot_dir(_state) do
    Path.join(System.tmp_dir!(), "raft_ex_snapshot")
  end

  @doc false
  def update_peer_status(state, peer_id, status) do
    ss = state.server_state

    if is_map(ss.cluster) and Map.has_key?(ss.cluster, peer_id) do
      new_ss = %{ss | cluster: Cluster.update_peer(peer_id, %{status: status}, ss.cluster)}
      %{state | server_state: new_ss}
    else
      state
    end
  end

  # Network topology events (10.6). A node-down marks that node's peers
  # suspect so no AppendEntries/heartbeat is wasted on them and the leader
  # keeps serving reachable peers; a node-up restores them and schedules an
  # immediate reconciliation pass. Suspects also age out via the tick reap
  # below in case a node-up event is missed.
end
