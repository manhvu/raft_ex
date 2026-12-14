defmodule RaftEx.Domain.Server.RpcHandler.Snapshot do
  @moduledoc """
  InstallSnapshot RPC and reply handling (extracted from RpcHandler).
  """

  require Logger

  alias RaftEx.Domain.Machine
  alias RaftEx.Domain.Server.Cluster
  alias RaftEx.Domain.Server.RpcHandler.TermAdoption
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Filesystem
  alias RaftEx.Infra.Observability.Metrics
  alias RaftEx.Infra.Persistence.{Log, LogSnapshot}

  @doc """
  Handle an incoming InstallSnapshot RPC from the leader.

  Returns `{next_state, updated_state, effects}`.
  """
  @spec handle_install_snapshot_rpc(Types.InstallSnapshotRpc.t(), map()) ::
          {atom(), map(), [term()]}
  def handle_install_snapshot_rpc(
        %Types.InstallSnapshotRpc{
          term: leader_term,
          leader_id: leader_id,
          meta: meta,
          chunk_state: chunk_state,
          data: data
        },
        %{current_term: current_term, log: _log0} = state
      ) do
    cond do
      # Leader's term is behind - reject
      leader_term < current_term ->
        reply = build_install_snapshot_reply(current_term, state, 0, 0)

        # Never delete the last valid snapshot: only discard an in-flight
        # partial transfer, if any.
        state =
          case Map.get(state, :snapshot_state) do
            accept when is_tuple(accept) ->
              LogSnapshot.abort(accept)
              state |> Map.put(:snapshot_state, nil) |> Map.put(:snapshot_meta, nil)

            _ ->
              state
          end

        effects = [{:send_rpc, leader_id, reply}]
        {:follower, state, effects}

      # Leader's term is ahead - adopt it, then process snapshot
      leader_term > current_term ->
        state = TermAdoption.adopt_term(state, leader_term)
        state = %{state | leader_id: leader_id}

        case chunk_state do
          :first ->
            handle_first_snapshot_chunk(meta, data, leader_id, state)

          :middle ->
            handle_middle_snapshot_chunk(data, leader_id, state)

          :last ->
            handle_last_snapshot_chunk(data, leader_id, state)

          :full ->
            handle_full_snapshot(meta, data, leader_id, state)
        end

      # Same term - observe leader without touching term/vote
      leader_term == current_term ->
        state = TermAdoption.observe_term(state, leader_term)
        state = %{state | leader_id: leader_id}

        case chunk_state do
          :first ->
            handle_first_snapshot_chunk(meta, data, leader_id, state)

          :middle ->
            handle_middle_snapshot_chunk(data, leader_id, state)

          :last ->
            handle_last_snapshot_chunk(data, leader_id, state)

          :full ->
            handle_full_snapshot(meta, data, leader_id, state)
        end
    end
  end

  defp handle_first_snapshot_chunk(meta, data, leader_id, state) do
    Metrics.inc(:snapshot_chunks_received)
    snap_dir = snapshot_dir(state)

    # Close any in-flight partial transfer being superseded. Only the
    # temporary file is removed; a previously installed snapshot survives.
    case Map.get(state, :snapshot_state) do
      prev when is_tuple(prev) ->
        LogSnapshot.abort(prev)

      _ ->
        :ok
    end

    with :ok <- Filesystem.make_dir(snap_dir),
         {:ok, accept_state} <- LogSnapshot.begin_accept(snap_dir, meta),
         {:ok, new_snapshot_state} <-
           LogSnapshot.accept_chunk(data, accept_state) do
      state =
        state
        |> Map.put(:snapshot_state, new_snapshot_state)
        |> Map.put(:snapshot_meta, meta)

      {:receive_snapshot, state, []}
    else
      err -> snapshot_failure(leader_id, state, err)
    end
  end

  defp handle_middle_snapshot_chunk(data, leader_id, %{snapshot_state: accept_state} = state)
       when is_tuple(accept_state) do
    Metrics.inc(:snapshot_chunks_received)

    case LogSnapshot.accept_chunk(data, accept_state) do
      {:ok, new_snapshot_state} ->
        {:receive_snapshot, %{state | snapshot_state: new_snapshot_state}, []}

      {:error, reason} ->
        snapshot_failure(leader_id, state, reason)
    end
  end

  defp handle_middle_snapshot_chunk(_data, leader_id, state) do
    snapshot_failure(leader_id, state, :no_snapshot_in_progress)
  end

  defp handle_last_snapshot_chunk(data, leader_id, %{snapshot_state: accept_state} = state)
       when is_tuple(accept_state) do
    Metrics.inc(:snapshot_chunks_received)
    snap_dir = snapshot_dir(state)

    # Framing (`<<crc::32, payload>>`) is stripped uniformly inside
    # `complete_accept/2`; pass the wire bytes through unchanged.
    case LogSnapshot.complete_accept(data, accept_state) do
      {:ok, _bytes} ->
        case LogSnapshot.recover(snap_dir) do
          {:ok, meta, mac_state} ->
            install_snapshot(meta, mac_state, leader_id, state)

          {:error, reason} ->
            snapshot_failure(leader_id, state, reason)
        end

      {:error, reason} ->
        snapshot_failure(leader_id, state, reason)
    end
  end

  defp handle_last_snapshot_chunk(_data, leader_id, state) do
    snapshot_failure(leader_id, state, :no_snapshot_in_progress)
  end

  defp handle_full_snapshot(meta, data, leader_id, state) do
    Metrics.inc(:snapshot_chunks_received)
    snap_dir = snapshot_dir(state)

    with :ok <- Filesystem.make_dir(snap_dir),
         {:ok, _bytes} <- LogSnapshot.write(snap_dir, meta, data, true),
         {:ok, recovered_meta, mac_state} <-
           LogSnapshot.recover(snap_dir) do
      install_snapshot(recovered_meta, mac_state, leader_id, state)
    else
      err -> snapshot_failure(leader_id, state, err)
    end
  end

  defp install_snapshot(meta, mac_state, leader_id, state) do
    Metrics.inc(:snapshot_chunks_installed)
    %{index: snap_idx, term: snap_term} = meta
    old_mac_state = Map.get(state, :machine_state)
    {:ok, log, _} = Log.install_snapshot({snap_idx, snap_term}, nil, [], state.log)

    # Make the installed snapshot self-consistent: the log's term tracking
    # and snapshot state must reflect the snapshot, and the reply must
    # carry the snapshot term so the leader resumes from the right index.
    # The snapshot also becomes this server's future send source.
    log = %{
      log
      | last_term: snap_term,
        last_written_index_term: {snap_idx, snap_term},
        snapshot_state: mac_state
    }

    state =
      state
      |> Map.put(:log, log)
      |> Map.put(:machine_state, mac_state)
      |> Map.put(:snapshot_state, nil)
      |> Map.put(:snapshot_meta, nil)
      |> Map.put(:last_applied, max(Map.get(state, :last_applied, 0), snap_idx))
      |> Map.put(:commit_index, max(Map.get(state, :commit_index, 0), snap_idx))
      |> adopt_snapshot_cluster(meta)

    if is_map(state.cfg) && state.cfg.effective_machine_module do
      Machine.snapshot_installed(
        state.cfg.effective_machine_module,
        meta,
        mac_state,
        %{},
        old_mac_state
      )
    end

    {last_index, last_term} = Log.last_index_term(log)
    reply = build_install_snapshot_reply(state.current_term, state, last_index, last_term)
    {:follower, state, [{:send_rpc, leader_id, reply}]}
  end

  # Adopt the membership recorded in the snapshot when it is a well-formed
  # member map; the snapshot reflects the cluster at its index, which a
  # lagging follower has not yet replicated. Progress fields are reset to
  # defaults while membership roles (and uids) are preserved.
  defp adopt_snapshot_cluster(state, meta) do
    case Map.get(meta, :cluster) do
      cluster when is_map(cluster) and map_size(cluster) > 0 ->
        self_id =
          case state do
            %{cfg: %{id: id}} -> id
            _ -> nil
          end

        peers =
          Map.new(cluster, fn {id, peer} ->
            membership =
              case peer do
                %{voter_status: %{membership: m}} -> m
                _ -> :voter
              end

            uid =
              case peer do
                %{voter_status: %{uid: u}} -> u
                _ -> nil
              end

            {id,
             Cluster.new_peer() |> Map.put(:voter_status, %{membership: membership, uid: uid})}
          end)

        peers =
          if self_id != nil and not Map.has_key?(peers, self_id) do
            Map.put(peers, self_id, Cluster.new_peer())
          else
            peers
          end

        Map.put(state, :cluster, peers)

      _ ->
        state
    end
  end

  defp snapshot_failure(leader_id, state, reason) do
    Metrics.inc(:snapshot_chunks_failed)
    Logger.error("RaftEx.RpcHandler: snapshot transfer failed: #{inspect(reason)}")
    reply = build_install_snapshot_reply(state.current_term, state, 0, 0)

    # Discard only the partial transfer; a previously installed snapshot
    # must survive a failed replacement.
    case Map.get(state, :snapshot_state) do
      accept when is_tuple(accept) -> LogSnapshot.abort(accept)
      _ -> :ok
    end

    state = state |> Map.put(:snapshot_state, nil) |> Map.put(:snapshot_meta, nil)
    {:follower, state, [{:send_rpc, leader_id, reply}]}
  end

  defp snapshot_dir(%{log: %{data_dir: dir}}) when is_binary(dir) do
    Path.join(dir, "snapshot")
  end

  defp snapshot_dir(%{cfg: %{system_config: %{data_dir: dir}}}) when is_binary(dir), do: dir

  defp snapshot_dir(_state) do
    Path.join(System.tmp_dir!(), "raft_ex_snapshot")
  end

  @doc """
  Handle an InstallSnapshot reply from a follower.

  Returns `{updated_state, effects}`.
  """
  @spec handle_install_snapshot_reply(Types.InstallSnapshotResult.t(), map()) :: {map(), [term()]}
  def handle_install_snapshot_reply(
        %Types.InstallSnapshotResult{
          term: reply_term,
          last_index: last_index,
          last_term: _last_term
        },
        %{current_term: current_term} = state
      ) do
    cond do
      reply_term > current_term ->
        state = TermAdoption.update_term(state, reply_term)
        {state, [{:become, :follower}]}

      reply_term == current_term ->
        peer_id = state.rpc_from

        if is_nil(peer_id) or not is_map_key(state.cluster, peer_id) do
          # Stale reply from an unknown or removed peer: ignore it instead
          # of re-adding the peer to the membership.
          {state, []}
        else
          now_ms = System.monotonic_time(:millisecond)

          cluster =
            Cluster.update_peer(
              peer_id,
              %{
                match_index: last_index,
                next_index: last_index + 1,
                status: :normal,
                last_ack: now_ms
              },
              state.cluster
            )

          {%{state | cluster: cluster}, []}
        end

      reply_term < current_term ->
        {state, []}
    end
  end

  defp build_install_snapshot_reply(term, _state, last_index, last_term) do
    {li, lt} =
      if last_index && last_term do
        {last_index, last_term}
      else
        {0, 0}
      end

    %Types.InstallSnapshotResult{
      term: term,
      last_index: li,
      last_term: lt
    }
  end
end
