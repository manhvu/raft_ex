defmodule RaftEx.Infra.Persistence.Log.Snapshots do
  @moduledoc """
  Snapshot install/checkpoint lifecycle extracted from Log.
  """

  require Logger

  alias RaftEx.Error
  alias RaftEx.Infra.Filesystem
  alias RaftEx.Infra.Persistence.Log.Reads
  alias RaftEx.Infra.Persistence.LogSegmentWriter
  alias RaftEx.Infra.Persistence.{Log, LogMeta, LogSnapshot, LogWal}

  def snapshot_state(%Log{snapshot_state: ss}), do: ss

  @doc """
  Get the size of the current snapshot.
  """
  @spec snapshot_size(Log.t()) :: non_neg_integer() | nil
  def snapshot_size(%Log{} = state) do
    file = Path.join(Path.join(state.data_dir, "snapshot"), "snapshot.dat")

    case File.stat(file) do
      {:ok, stat} -> stat.size
      {:error, _} -> nil
    end
  end

  @doc """
  Set the snapshot state.
  """
  @spec set_snapshot_state(term(), Log.t()) :: Log.t()
  def set_snapshot_state(snap_state, state), do: %{state | snapshot_state: snap_state}

  @doc """
  Install a snapshot at the given index and term.

  This clears all log entries up to and including the snapshot index.
  """
  @spec install_snapshot(
          {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()},
          module(),
          [RaftEx.Domain.Types.index()],
          Log.t()
        ) :: {:ok, Log.t(), [term()]}
  def install_snapshot({snap_idx, snap_term} = idx_term, _mac_mod, live_indexes, state) do
    uid = if is_map(state.cfg), do: Map.get(state.cfg, :uid), else: nil

    if uid != nil and state.wal_name != nil do
      try do
        case LogWal.truncate(state.wal_name, uid, snap_idx) do
          :ok ->
            :ok

          {:error, _} = error ->
            # Best-effort: the installed snapshot is the durability floor,
            # so a WAL prefix-truncation failure is logged/counted here
            # rather than failing the install.
            _ = Error.report_result(:wal_truncate, error)
            :ok
        end
      catch
        kind, reason ->
          _ = Error.report(:wal_truncate, {kind, reason})
          :ok
      end
    end

    # Remove entries up to snapshot index
    new_entries =
      state.entries
      |> Enum.reject(fn {idx, _} -> idx <= snap_idx end)
      |> Enum.into(%{})

    # Clear ETS table entries up to snapshot
    if state.mem_table do
      :ets.select_delete(state.mem_table, [{{:"$1", :_, :_}, [{:"=<", :"$1", snap_idx}], [true]}])
    end

    new_range =
      if map_size(new_entries) > 0 do
        {first_idx, _} = Enum.min_by(new_entries, fn {idx, _} -> idx end)
        {last_idx, _} = Enum.max_by(new_entries, fn {idx, _} -> idx end)
        {first_idx, last_idx}
      else
        {snap_idx, snap_idx}
      end

    # The installed snapshot is the new durability floor: term tracking
    # follows the retained entries, or the snapshot itself when none remain.
    {last_idx, last_term} =
      case Enum.max_by(new_entries, fn {i, _} -> i end, fn -> nil end) do
        {i, {_, t, _}} -> {i, t}
        nil -> {snap_idx, snap_term}
      end

    new_state = %{
      state
      | current_snapshot: idx_term,
        snapshot_state: nil,
        entries: new_entries,
        range: new_range,
        last_term: last_term,
        last_written_index_term: {last_idx, last_term},
        live_indexes: live_indexes,
        next_index: max(snap_idx, last_idx) + 1
    }

    {:ok, new_state, []}
  end

  @doc """
  Recover snapshot state from disk.
  """
  @spec recover_snapshot(Log.t()) :: term() | nil
  def recover_snapshot(%Log{snapshot_state: ss}), do: ss

  @doc """
  Membership recorded in the loaded snapshot, or `nil` for legacy snapshots.
  """
  @spec snapshot_cluster(Log.t()) :: map() | nil
  def snapshot_cluster(%Log{snapshot_cluster: cluster}), do: cluster

  @doc """
  Get the current snapshot index and term.
  """
  @spec snapshot_index_term(Log.t()) ::
          {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()} | nil
  def snapshot_index_term(%Log{current_snapshot: cs}), do: cs

  # ---------------------------------------------------------------------------
  # Checkpoint and Release Cursor
  # ---------------------------------------------------------------------------

  @doc """
  Update the release cursor for snapshot management.
  """
  @spec update_release_cursor(
          RaftEx.Domain.Types.index(),
          atom(),
          {module(), term()},
          term(),
          Log.t()
        ) :: {Log.t(), [term()]}
  def update_release_cursor(idx, cluster, mac_ctx, mac_state, state) do
    checkpoint(idx, cluster, mac_ctx, mac_state, state)
  end

  @doc """
  Create a checkpoint at the given index.
  """
  @spec checkpoint(
          RaftEx.Domain.Types.index(),
          atom(),
          map(),
          term(),
          Log.t()
        ) :: {Log.t(), [term()]}
  def checkpoint(_idx, _cluster, _mac_ctx, _mac_state, %Log{cfg: cfg} = state)
      when not is_map(cfg),
      do: {state, []}

  def checkpoint(_idx, _cluster, _mac_ctx, _mac_state, %Log{data_dir: dir} = state)
      when not is_binary(dir),
      do: {state, []}

  def checkpoint(idx, cluster, {mac_ver, _mac_mod}, mac_state, %Log{} = state) do
    snap_mod = Map.get(state.cfg, :snapshot_module, LogSnapshot)
    snap_dir = Path.join(state.data_dir, "snapshot")
    :ok = Filesystem.make_dir(snap_dir)

    {term, _} = Reads.fetch_term(idx, state)
    snap_term = if is_integer(term), do: term, else: Map.get(state, :last_term, 0)

    meta = %{
      index: idx,
      term: snap_term,
      cluster: storable_cluster(cluster),
      machine_version: mac_ver
    }

    case snap_mod.write(snap_dir, meta, mac_state, true) do
      {:ok, _bytes} ->
        compact_after_snapshot(idx, snap_term, mac_state, state)

      {:error, reason} ->
        Logger.error("RaftEx.Log: checkpoint failed: #{inspect(reason)}")
        {state, []}
    end
  end

  defp compact_after_snapshot(idx, snap_term, mac_state, state) do
    # When segment storage is enabled, seal the compacted range first so
    # cold reads keep working after the in-memory window is evicted; then
    # drop fully covered segments (retention).
    state =
      case state do
        %{segment_enabled?: true} ->
          case seal_oldest(state, idx) do
            {:ok, sealed} ->
              delete_segments_up_to(sealed, idx)
              sealed

            {:error, _} ->
              state
          end

        _ ->
          state
      end

    new_entries =
      state.entries
      |> Enum.reject(fn {i, _} -> i <= idx end)
      |> Enum.into(%{})

    if state.mem_table do
      :ets.select_delete(state.mem_table, [{{:"$1", :_, :_}, [{:"=<", :"$1", idx}], [true]}])
    end

    new_range = range_from_entries_or(new_entries, {idx, idx})

    {last_idx, last_term} =
      case Enum.max_by(new_entries, fn {i, _} -> i end, fn -> nil end) do
        {i, {_, t, _}} -> {i, t}
        nil -> {idx, snap_term}
      end

    uid = Map.get(state.cfg, :uid)

    if uid != nil and state.wal_name != nil do
      safe_truncate(state.wal_name, uid, idx)
    end

    new_state = %{
      state
      | current_snapshot: {idx, snap_term},
        snapshot_state: mac_state,
        entries: new_entries,
        range: new_range,
        last_term: last_term,
        last_written_index_term: {last_idx, last_term},
        next_index: max(idx, last_idx) + 1
    }

    {new_state, []}
  end

  defp range_from_entries_or(entries, fallback) do
    if map_size(entries) == 0 do
      fallback
    else
      keys = Map.keys(entries)
      {Enum.min(keys), Enum.max(keys)}
    end
  end

  defp safe_truncate(wal_name, uid, index) do
    case LogWal.truncate(wal_name, uid, index) do
      :ok ->
        :ok

      {:error, _} = error ->
        # Best-effort after a durable snapshot/checkpoint (see
        # install_snapshot/4): logged and counted, not silent.
        _ = Error.report_result(:wal_truncate, error)
        :ok
    end
  catch
    kind, reason ->
      _ = Error.report(:wal_truncate, {kind, reason})
      :ok
  end

  @doc """
  Promote a checkpoint to be the new recovery point.
  """
  @spec promote_checkpoint(RaftEx.Domain.Types.index(), Log.t()) :: {Log.t(), [term()]}
  def promote_checkpoint(idx, state) do
    # Update metadata
    LogMeta.store_sync(state.meta_name, state.cfg.uid, :last_applied, idx)

    {state, []}
  end

  # ---------------------------------------------------------------------------
  # Tick and Maintenance
  # ---------------------------------------------------------------------------

  defp storable_cluster(cluster) when is_map(cluster) do
    Map.new(cluster, fn {id, peer} ->
      {id, %{voter_status: peer_voter_status(peer)}}
    end)
  end

  defp storable_cluster(_), do: %{}

  defp peer_voter_status(%{voter_status: %{membership: m, uid: uid}})
       when m in [:voter, :promotable, :non_voter] do
    %{membership: m, uid: uid}
  end

  defp peer_voter_status(%{voter_status: %{membership: m}})
       when m in [:voter, :promotable, :non_voter] do
    %{membership: m, uid: nil}
  end

  defp peer_voter_status(_), do: %{membership: :voter, uid: nil}

  def seal_oldest(%Log{segment_writer: nil} = _log, _through_index) do
    {:error, :no_segment_writer}
  end

  def seal_oldest(%Log{entries: entries} = log, through_index) do
    oldest =
      case Map.keys(entries) do
        [] -> nil
        keys -> Enum.min(keys)
      end

    if is_nil(oldest) or through_index < oldest do
      {:ok, log}
    else
      idxs = Enum.to_list(oldest..through_index//1)

      if Enum.all?(idxs, &Map.has_key?(entries, &1)) do
        to_seal = Enum.map(idxs, &Map.fetch!(entries, &1))

        with :ok <- LogSegmentWriter.write(log.segment_writer, to_seal) do
          {:ok, evict_range(log, oldest, through_index)}
        end
      else
        {:error, {:gap_in_range, oldest, through_index}}
      end
    end
  end

  # Evict a sealed prefix from the in-memory window and mem table.
  defp evict_range(%Log{entries: entries, mem_table: mem_table} = log, from, through) do
    kept = Map.drop(entries, Enum.to_list(from..through//1))

    if mem_table do
      try do
        Enum.each(from..through//1, &:ets.delete(mem_table, &1))
      rescue
        exception ->
          # Best-effort mem-table cleanup: entries map above stays
          # authoritative; log/count instead of swallowing silently.
          _ = Error.report(:log_read, exception)
          :ok
      end
    end

    range =
      case Map.keys(kept) do
        [] -> log.range
        keys -> {Enum.min(keys), Enum.max(keys)}
      end

    %{log | entries: kept, range: range}
  end

  @doc """
  Delete segments at or below `up_to_index`, retaining partially covered
  segments (13.5). No-op when segment storage is disabled.
  """
  @spec delete_segments_up_to(Log.t(), non_neg_integer()) :: :ok | {:error, term()}
  def delete_segments_up_to(%{segment_writer: nil}, _up_to_index), do: :ok

  def delete_segments_up_to(%{segment_writer: seg}, up_to_index) do
    try do
      case LogSegmentWriter.delete_up_to(seg, up_to_index) do
        :ok -> :ok
        {:error, _} = error -> Error.report_result(:segment_write, error)
      end
    rescue
      exception -> Error.report(:segment_write, exception)
    catch
      kind, reason -> Error.report(:segment_write, {kind, reason})
    end
  end
end
