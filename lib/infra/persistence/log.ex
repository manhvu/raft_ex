defmodule RaftEx.Infra.Persistence.Log do
  @moduledoc """
  Persistent replicated Raft log.

  This module manages the combination of WAL + segment files + mem tables.
  It provides the core log operations needed by the Raft consensus algorithm:

  - **Append**: Add new entries to the log (via WAL)
  - **Read**: Fetch entries by index range or specific indexes
  - **Snapshot**: Install and recover snapshots
  - **Checkpoint**: Create recovery checkpoints for crash recovery
  - **Configuration**: Persist and read cluster configuration

  ## Architecture

  The log consists of several layers:
  1. **WAL (Write-Ahead Log)**: Durable, sequential write buffer
  2. **Mem Table**: In-memory buffer for recent entries
  3. **Segments**: Immutable on-disk files for older entries
  4. **Snapshot**: Point-in-time state with metadata

  ## Entry Format

  Each log entry is a tuple: `{index, term, command}`

  Where `command` can be:
  - `{:"$usr", metadata, user_command, reply_mode}` - User command
  - `{:"$ra_cluster_change", metadata, new_cluster, reply_mode}` - Membership change
  - `{:noop, metadata, next_mac_ver}` - No-op entry for leadership
  - `{:"$ra_leave", from, leaving, reply_mode}` - Leave command
  - `{:"$ra_cluster", metadata, :delete, reply_type}` - Delete cluster
  """

  require Logger

  alias RaftEx.Error
  alias RaftEx.Infra.Filesystem
  alias RaftEx.Infra.Persistence.Log.Config
  alias RaftEx.Infra.Persistence.Log.Reads
  alias RaftEx.Infra.Persistence.Log.Snapshots
  alias RaftEx.Infra.Persistence.LogMeta
  alias RaftEx.Infra.Persistence.LogSnapshot
  alias RaftEx.Infra.Persistence.LogWal

  # ---------------------------------------------------------------------------
  # State
  # ---------------------------------------------------------------------------

  defstruct [
    :cfg,
    :range,
    :snapshot_state,
    :snapshot_cluster,
    :current_snapshot,
    :last_resend_time,
    :last_wal_write,
    :reader,
    :mem_table,
    :wal_name,
    :meta_name,
    :data_dir,
    :segment_writer,
    tx: false,
    pending: [],
    live_indexes: [],
    last_term: 0,
    last_written_index_term: {0, 0},
    entries: %{},
    next_index: 0,
    segment_enabled?: false,
    log_window: 8192
  ]

  @type t :: %__MODULE__{
          cfg: map(),
          range: {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.index()} | nil,
          snapshot_state: term() | nil,
          current_snapshot: {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()} | nil,
          last_resend_time: non_neg_integer(),
          last_wal_write: {pid(), reference(), RaftEx.Domain.Types.index()},
          reader: term() | nil,
          mem_table: :ets.table() | nil,
          wal_name: atom(),
          meta_name: atom(),
          data_dir: Path.t(),
          tx: boolean(),
          pending: [term()],
          live_indexes: [RaftEx.Domain.Types.index()],
          last_term: RaftEx.Domain.Types.term_num(),
          last_written_index_term: {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()},
          entries: %{
            RaftEx.Domain.Types.index() =>
              {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num(), term()}
          },
          next_index: RaftEx.Domain.Types.index()
        }

  # ---------------------------------------------------------------------------
  # Initialization
  # ---------------------------------------------------------------------------

  @doc """
  Initialize a new log instance.

  Sets up the data directory, WAL, ETS table for mem table, and recovers
  from existing state if present.
  """
  @spec init(map()) :: t()
  def init(%{uid: uid, system_config: %{data_dir: data_dir, names: names} = sys_cfg} = conf) do
    dir = server_data_dir(data_dir, uid)
    Filesystem.make_dir(dir)

    # Get process names
    wal_name = Map.fetch!(names, :wal)
    meta_name = Map.fetch!(names, :log_meta)
    _open_mem_tbls = Map.fetch!(names, :open_mem_tbls)

    # Segment-backed storage is opt-in (13.6); the in-memory log stays the
    # default until the read/recovery/compaction tests pass with it on.
    segment_enabled? =
      Map.get(conf, :segment_storage, Map.get(sys_cfg, :segment_storage, false)) == true

    segment_writer =
      if segment_enabled? do
        case Map.fetch(names, :segment_writer) do
          {:ok, name} -> name
          :error -> nil
        end
      else
        nil
      end

    log_window =
      Map.get(conf, :log_window_size, Map.get(sys_cfg, :log_window_size, 8192))

    # Create ETS table for this log's mem table
    mem_table = :ets.new(:"#{uid}_mem_table", [:set, :public, {:read_concurrency, true}])

    # Recover metadata
    _current_term = LogMeta.fetch(meta_name, uid, :current_term, 0)
    _voted_for = LogMeta.fetch(meta_name, uid, :voted_for)
    _last_applied = LogMeta.fetch(meta_name, uid, :last_applied, 0)

    # Recover from snapshot if exists
    {snapshot_index, snapshot_term, snapshot_state, snapshot_cluster} =
      recover_snapshot_state(dir)

    # Recover WAL entries
    {_wal_first, wal_last, wal_entries} = LogWal.recover(%{data_dir: dir})

    # Build entries map from WAL
    entries =
      wal_entries
      |> Enum.into(%{}, fn {idx, term, cmd} -> {idx, {idx, term, cmd}} end)

    # Determine range
    range = compute_range(snapshot_index, entries, wal_last)
    next_index = compute_next_index(snapshot_index, entries, wal_last)
    last_term = compute_last_term(snapshot_term, entries, wal_last)

    %__MODULE__{
      cfg: conf,
      range: range,
      snapshot_state: snapshot_state,
      snapshot_cluster: snapshot_cluster,
      current_snapshot: if(snapshot_index > 0, do: {snapshot_index, snapshot_term}, else: nil),
      last_resend_time: 0,
      last_wal_write: {nil, make_ref(), -1},
      reader: nil,
      mem_table: mem_table,
      wal_name: wal_name,
      meta_name: meta_name,
      data_dir: dir,
      tx: false,
      pending: [],
      live_indexes: [],
      last_term: last_term,
      last_written_index_term: {wal_last, last_term},
      entries: entries,
      next_index: next_index,
      segment_writer: segment_writer,
      segment_enabled?: segment_enabled?,
      log_window: log_window
    }
  end

  defp compute_range(snapshot_index, entries, wal_last) do
    cond do
      snapshot_index > 0 and map_size(entries) > 0 ->
        {snapshot_index + 1, wal_last}

      snapshot_index > 0 ->
        {snapshot_index, snapshot_index}

      map_size(entries) > 0 ->
        {1, wal_last}

      true ->
        nil
    end
  end

  defp compute_next_index(snapshot_index, entries, wal_last) do
    cond do
      snapshot_index > 0 and map_size(entries) > 0 -> wal_last + 1
      snapshot_index > 0 -> snapshot_index + 1
      map_size(entries) > 0 -> wal_last + 1
      true -> 1
    end
  end

  # The last WAL record holds the highest index, so its term is the log's last
  # term. Looking it up is O(1); scanning the map for the maximum index was
  # O(n) on every startup.
  defp compute_last_term(snapshot_term, entries, wal_last) do
    case Map.get(entries, wal_last) do
      {_, term, _} -> term
      nil when snapshot_term > 0 -> snapshot_term
      nil -> 0
    end
  end

  @doc """
  Close the log and clean up resources.
  """
  @spec close(t()) :: :ok
  def close(%__MODULE__{mem_table: mem_table}) do
    if mem_table, do: :ets.delete(mem_table)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Append Operations
  # ---------------------------------------------------------------------------

  @doc """
  Append a single entry to the log.

  Returns the updated state. The entry is added to the mem table and
  scheduled for WAL write.
  """
  @spec append({RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num(), term()}, t()) :: t()
  def append({idx, term, cmd} = entry, %__MODULE__{} = state) do
    # Add to entries map
    new_entries = Map.put(state.entries, idx, entry)

    # Add to ETS mem table
    if state.mem_table do
      :ets.insert(state.mem_table, {idx, term, cmd})
    end

    # Update state
    %{
      state
      | entries: new_entries,
        last_term: term,
        last_written_index_term: {idx, term},
        next_index: idx + 1,
        range: update_range(state.range, idx)
    }
  end

  @doc """
  Write multiple entries to the log.

  Appends all entries and then flushes to WAL.
  Returns `{:ok, updated_state}`.
  """
  @spec write([{RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num(), term()}], t()) ::
          {:ok, t()} | {:error, term()}
  def write(entries, %__MODULE__{} = state) do
    case entries do
      [] -> {:ok, state}
      _ -> write_entries(entries, state)
    end
  end

  defp write_entries(entries, state) do
    # Write to WAL first (true write-ahead semantics).  Each server has its
    # own WAL file, selected by its uid.  Fixtures may build a log without
    # a WAL process; in that case the append is in-memory only.
    log_uid = if is_map(state.cfg), do: Map.get(state.cfg, :uid), else: nil

    case do_wal_write(state.wal_name, log_uid, entries) do
      {:ok, _, _} ->
        # WAL write succeeded, now update in-memory state in one pass.
        {:ok, apply_entries(entries, state)}

      {:error, _reason} = error ->
        # Staged, logged and counted; in-memory state stays untouched.
        Error.report_result(:wal_append, error)
    end
  end

  # Apply an already-durable batch. One ETS insert and one map fold per batch
  # keeps the mem table and entries map in step without per-entry overhead.
  defp apply_entries(entries, state) do
    if state.mem_table do
      :ets.insert(state.mem_table, entries)
    end

    new_entries =
      Enum.reduce(entries, state.entries, fn {idx, _, _} = entry, acc ->
        Map.put(acc, idx, entry)
      end)

    {first_idx, _, _} = hd(entries)
    {last_idx, last_term, _} = List.last(entries)

    range =
      case state.range do
        nil -> {first_idx, last_idx}
        {start, _} -> {start, last_idx}
      end

    %{
      state
      | entries: new_entries,
        last_term: last_term,
        last_written_index_term: {last_idx, last_term},
        next_index: last_idx + 1,
        range: range
    }
  end

  defp do_wal_write(nil, _uid, entries) do
    last = List.last(entries)
    {:ok, elem(last, 0), elem(last, 0)}
  end

  defp do_wal_write(wal_name, uid, entries), do: LogWal.append(wal_name, uid, entries)

  # ---------------------------------------------------------------------------
  # Read Operations
  # ---------------------------------------------------------------------------

  @doc """
  Fold over entries in the range `[from, to]`.

  Applies `fun` to each entry, accumulating `acc`. Returns `{final_acc, state}`.
  """
  @spec fold(
          RaftEx.Domain.Types.index(),
          RaftEx.Domain.Types.index(),
          (term(), term() -> term()),
          term(),
          t(),
          atom()
        ) :: {term(), t()}
  @spec fold(
          RaftEx.Domain.Types.index(),
          RaftEx.Domain.Types.index(),
          (term(), term() -> term()),
          term(),
          t(),
          atom()
        ) :: {term(), t()}

  defdelegate fold(from, to, fun, acc, state, strategy \\ :error),
    to: Reads

  defdelegate sparse_read(indexes, state), to: Reads

  defdelegate partial_read(indexes, state, transform_fun),
    to: Reads

  defdelegate execute_read_plan(plan, flru, transform_fun, options),
    to: Reads

  defdelegate read_plan_info(plan), to: Reads

  @spec last_index_term(t()) :: {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()}
  def last_index_term(%__MODULE__{range: {_, last}, last_term: lt}), do: {last, lt}
  def last_index_term(%__MODULE__{current_snapshot: nil}), do: {0, 0}
  def last_index_term(%__MODULE__{current_snapshot: cs}), do: cs

  @doc """
  Get the last written index and term.
  """
  @spec last_written(t()) :: {RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()}
  def last_written(%__MODULE__{last_written_index_term: lwit}), do: lwit

  @doc """
  Set the last index (used during recovery).
  """
  @spec set_last_index(RaftEx.Domain.Types.index(), t()) :: {:ok, t()}
  def set_last_index(idx, %__MODULE__{} = state) do
    {:ok, %{state | range: update_range(state.range, idx)}}
  end

  @doc """
  Get the next index that would be assigned.
  """
  @spec next_index(t()) :: RaftEx.Domain.Types.index()
  def next_index(%__MODULE__{next_index: next}) when next > 0, do: next
  def next_index(%__MODULE__{range: {_, last}}), do: last + 1
  def next_index(%__MODULE__{current_snapshot: {snap_idx, _}}), do: snap_idx + 1
  def next_index(%__MODULE__{current_snapshot: nil}), do: 0

  defdelegate fetch_term(idx, state), to: Reads

  defdelegate snapshot_state(state), to: Snapshots
  defdelegate snapshot_size(state), to: Snapshots

  defdelegate set_snapshot_state(snap_state, state),
    to: Snapshots

  defdelegate install_snapshot(idx_term, mac_mod, live_indexes, state),
    to: Snapshots

  defdelegate recover_snapshot(state), to: Snapshots
  defdelegate snapshot_cluster(state), to: Snapshots
  defdelegate snapshot_index_term(state), to: Snapshots

  defdelegate update_release_cursor(idx, cluster, mac_ctx, mac_state, state),
    to: Snapshots

  defdelegate checkpoint(idx, cluster, mac_ctx, mac_state, state),
    to: Snapshots

  defdelegate promote_checkpoint(idx, state), to: Snapshots

  def tick(now, state), do: %{state | last_resend_time: now}

  @doc """
  Truncate the log, removing all entries starting from (and including) `from_index`.
  Used when a leader sends conflicting entries at a given index.
  Returns `{:ok, state}` or a staged `{:error, {:wal_truncate, cause}}`
  with the state unchanged when the WAL truncation fails.
  """
  @spec truncate(RaftEx.Domain.Types.index(), t()) :: {:ok, t()} | {:error, term()}
  # credo:disable-for-next-line Credo.Check.Refactor.CyclomaticComplexity
  def truncate(from_index, %__MODULE__{entries: entries, range: range} = state) do
    case truncate_wal_from(state, from_index) do
      :ok ->
        {new_entries, new_last} = truncate_entries(entries, range, from_index)

        new_range =
          case new_last do
            nil -> nil
            {idx, _, _} -> normalize_range(range, idx)
          end

        {new_last_index, new_last_term} = last_index_and_term(new_last)

        if state.mem_table do
          :ets.select_delete(state.mem_table, [
            {{:"$1", :_, :_}, [{:>=, :"$1", from_index}], [true]}
          ])
        end

        {:ok,
         %{
           state
           | entries: new_entries,
             range: new_range,
             last_term: new_last_term,
             last_written_index_term: {new_last_index, new_last_term},
             next_index: if(new_last_index > 0, do: new_last_index + 1, else: from_index)
         }}

      {:error, _} = error ->
        error
    end
  end

  defp truncate_entries(entries, range, from_index) do
    case range do
      {_start, last} when last >= from_index ->
        {Map.drop(entries, from_index..last), probe_entry(entries, from_index - 1)}

      {_start, last} ->
        {entries, Map.get(entries, last)}

      nil ->
        {entries, nil}
    end
  end

  defp last_index_and_term(nil), do: {0, 0}
  defp last_index_and_term({idx, term, _}), do: {idx, term}

  # Entries are dense in normal operation, so the new last index is usually
  # `from_index - 1`. Probe downward to tolerate sparse logs without scanning
  # the whole map.
  defp probe_entry(_entries, index) when index < 1, do: nil

  defp probe_entry(entries, index) do
    case Map.get(entries, index) do
      nil -> probe_entry(entries, index - 1)
      entry -> entry
    end
  end

  defp normalize_range({start, _last}, idx) when start <= idx, do: {start, idx}
  defp normalize_range(_range, idx), do: {idx, idx}

  defp truncate_wal_from(state, from_index) do
    uid = if is_map(state.cfg), do: Map.get(state.cfg, :uid), else: nil
    wal_name = state.wal_name

    if uid != nil and wal_name != nil do
      safe_truncate_from(wal_name, uid, from_index)
    else
      :ok
    end
  end

  defp safe_truncate_from(wal_name, uid, from_index) do
    case LogWal.truncate_from(wal_name, uid, from_index) do
      :ok -> :ok
      {:error, _} = error -> Error.report_result(:wal_truncate, error)
    end
  catch
    kind, reason -> Error.report(:wal_truncate, {kind, reason})
  end

  @doc """
  Atomically replace the log suffix starting at `from_index` with
  `new_entries`, both in memory and in the WAL.

  The WAL rewrite is temp-write/rename atomic, so a crash leaves either the
  complete old suffix or the complete new suffix. Returns `{:ok, new_state}`
  or `{:error, reason}` with the state unchanged.
  """
  @spec replace_from(RaftEx.Domain.Types.index(), list(), t()) ::
          {:ok, t()} | {:error, term()}
  def replace_from(from_index, new_entries, %__MODULE__{} = state) do
    uid = if is_map(state.cfg), do: Map.get(state.cfg, :uid), else: nil
    wal_name = state.wal_name

    wal_result =
      if wal_name != nil do
        try do
          LogWal.replace_from(wal_name, uid, from_index, new_entries)
        catch
          _, reason -> {:error, reason}
        end
      else
        :ok
      end

    case wal_result do
      :ok ->
        truncated = truncate_state(state, from_index)

        case new_entries do
          [] -> {:ok, truncated}
          _ -> {:ok, apply_entries(new_entries, truncated)}
        end

      {:error, _reason} = error ->
        Error.report_result(:wal_truncate, error)
    end
  end

  defp truncate_state(%__MODULE__{entries: entries, range: range} = state, from_index) do
    {new_entries, new_last} = truncate_entries(entries, range, from_index)

    new_range =
      case new_last do
        nil -> nil
        {idx, _, _} -> normalize_range(range, idx)
      end

    {new_last_index, new_last_term} = last_index_and_term(new_last)

    if state.mem_table do
      :ets.select_delete(state.mem_table, [
        {{:"$1", :_, :_}, [{:>=, :"$1", from_index}], [true]}
      ])
    end

    %{
      state
      | entries: new_entries,
        range: new_range,
        last_term: new_last_term,
        last_written_index_term: {new_last_index, new_last_term},
        next_index: if(new_last_index > 0, do: new_last_index + 1, else: from_index)
    }
  end

  @doc """
  Check if the log can accept writes.
  """
  @spec can_write?(t()) :: boolean()
  def can_write?(%__MODULE__{}), do: true

  @doc """
  Check if an entry exists in the log.
  """
  @spec exists({RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num()}, t()) ::
          {boolean(), t()}
  def exists({idx, term}, state) do
    case fetch_term(idx, state) do
      {^term, s} -> {true, s}
      {_, s} -> {false, s}
    end
  end

  @doc """
  Check if there are pending writes.
  """
  @spec has_pending?(t()) :: boolean()
  def has_pending?(%__MODULE__{pending: []}), do: false
  def has_pending?(%__MODULE__{}), do: true

  @doc """
  Get an overview of the log state.
  """
  @spec overview(t()) :: map()
  def overview(%__MODULE__{} = state) do
    %{
      type: RaftEx.Infra.Persistence.Log,
      range: state.range,
      current_snapshot: state.current_snapshot,
      last_term: state.last_term,
      next_index: state.next_index,
      entries_count: map_size(state.entries),
      pending_count: length(state.pending)
    }
  end

  # ---------------------------------------------------------------------------
  # Configuration Persistence
  # ---------------------------------------------------------------------------

  @doc """
  Write the server configuration to disk atomically (temp write, fsync,
  rename, directory sync) so a crash can never leave a torn config file.
  """
  @spec write_config(map(), t()) :: :ok | {:error, term()}
  defdelegate write_config(config, state), to: Config
  defdelegate write_config_to_dir(dir, config), to: Config
  defdelegate read_config(state_or_dir), to: Config

  def delete_everything(%__MODULE__{cfg: %{uid: uid}} = state) do
    close(state)
    dir = server_data_dir(state.data_dir, uid)
    Filesystem.recursive_delete(dir)
    :ok
  end

  @doc """
  Seal the oldest log range up to `through_index` into segments and evict
  it from the in-memory window.

  The entries are written to sealed segments and synced first; only then
  are they evicted from memory. A crash between the write and the eviction
  leaves the data in both places, which recovery deduplicates by index —
  so sealing is atomic in effect (13.3). Returns `{:ok, log}` or
  `{:error, reason}` (a gap in the retained range aborts without evicting).
  """
  @spec seal_oldest(t(), non_neg_integer()) :: {:ok, t()} | {:error, term()}
  defdelegate seal_oldest(log, through_index), to: Snapshots

  defdelegate delete_segments_up_to(log, up_to_index), to: Snapshots

  def release_resources(_max_open, _access_pattern, state), do: state

  @doc """
  Handle a log event (e.g., compaction notification).
  """
  @spec handle_event(term(), t()) :: {t(), [term()]}
  def handle_event(_evt, %__MODULE__{} = state), do: {state, []}

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp server_data_dir(dir, uid), do: Path.join(dir, uid)

  defp update_range(nil, idx), do: {idx, idx}
  defp update_range({start, _end}, idx), do: {start, idx}

  defp recover_snapshot_state(dir) do
    snapshot_dir = Path.join(dir, "snapshot")

    case :prim_file.read_file_info(snapshot_dir) do
      {:ok, _} ->
        case LogSnapshot.recover(snapshot_dir) do
          {:ok, meta, mac_state} when is_map(meta) ->
            snap_idx = Map.get(meta, :index, 0)
            snap_term = Map.get(meta, :term, 0)

            if is_integer(snap_idx) and is_integer(snap_term) and snap_idx >= 0 do
              {snap_idx, snap_term, mac_state, snapshot_meta_cluster(meta)}
            else
              Logger.warning(
                "RaftEx.Log: ignoring snapshot with invalid metadata, falling back to WAL"
              )

              {0, 0, nil, nil}
            end

          {:error, reason} ->
            Logger.warning(
              "RaftEx.Log: snapshot unreadable (#{inspect(reason)}), falling back to WAL"
            )

            {0, 0, nil, nil}

          _ ->
            {0, 0, nil, nil}
        end

      _ ->
        {0, 0, nil, nil}
    end
  rescue
    e ->
      Logger.warning("RaftEx.Log: snapshot recovery raised #{inspect(e)}, falling back to WAL")
      {0, 0, nil, nil}
  catch
    _, reason ->
      Logger.warning(
        "RaftEx.Log: snapshot recovery threw #{inspect(reason)}, falling back to WAL"
      )

      {0, 0, nil, nil}
  end

  defp snapshot_meta_cluster(meta) do
    case Map.get(meta, :cluster) do
      cluster when is_map(cluster) and map_size(cluster) > 0 -> cluster
      _ -> nil
    end
  end

  # Membership roles recorded in a snapshot, with voter uids preserved.
  # Anything else (legacy snapshots, malformed input) records no cluster.
end
