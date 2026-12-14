defmodule RaftEx.Domain.Server.Commit do
  @moduledoc """
  Quorum and commit advancement extracted from Domain.Server.
  """

  alias RaftEx.Domain.Server.{Cluster, Config}
  alias RaftEx.Infra.Observability.{Counters, Metrics}
  alias RaftEx.Infra.Persistence.Log

  def fetch_term(idx, %{log: log0} = state) do
    case Log.fetch_term(idx, log0) do
      {nil, log} ->
        result =
          case Log.snapshot_index_term(log) do
            {^idx, term} -> term
            _ -> nil
          end

        {result, %{state | log: log}}

      {term, log} ->
        {term, %{state | log: log}}
    end
  end

  def transform_for_partial_read(_idx, _term, {:"$usr", _, cmd, _}), do: cmd
  def transform_for_partial_read(_idx, _term, cmd), do: cmd

  @doc """
  Advance `commit_index` to `candidate` when the entry there belongs to the
  current term. The index never moves backwards: a candidate at or below the
  current index is a no-op. Returns `{advanced?, state}`.
  """
  @spec advance_commit_index(map(), non_neg_integer()) :: {boolean(), map()}
  def advance_commit_index(%{current_term: ct, commit_index: ci0} = state0, candidate)
      when is_integer(candidate) and candidate > 0 do
    if candidate <= ci0 do
      {false, state0}
    else
      case fetch_term(candidate, state0) do
        {^ct, state} ->
          Metrics.inc(:quorum_reached)
          Metrics.inc(:commit_advanced)
          Metrics.set(:commit_index, candidate)

          case state do
            %{cfg: %{id: id}} ->
              Counters.set_gauge(id, :commit_index, candidate)
              Counters.set_gauge(id, :term, ct)

            _ ->
              :ok
          end

          {true, Map.put(state, :commit_index, candidate)}

        {_, state} ->
          # Prior-term entries can never commit by replica count alone.
          {false, state}
      end
    end
  end

  def advance_commit_index(state, _candidate), do: {false, state}

  @doc false
  def increment_commit_index(%{cfg: %Config{id: id}, cluster: cluster, log: log} = state0) do
    {lwi, _} = Log.last_written(log)
    indexes = Cluster.voter_match_indexes(id, cluster, lwi)
    potential_ci = Cluster.agreed_commit(indexes)

    {_advanced?, state} = advance_commit_index(state0, potential_ci)
    state
  end

  def maybe_auto_compact(%{cfg: %Config{} = cfg} = state, now_ms) do
    entry_thr = cfg.compaction_entry_threshold
    wal_thr = cfg.compaction_wal_bytes
    interval = cfg.compaction_interval_ms

    since = Map.get(state, :entries_since_compact, 0)
    last = Map.get(state, :last_auto_compact_ms, now_ms)

    due =
      (is_integer(entry_thr) and since >= entry_thr) or
        (is_integer(wal_thr) and wal_bytes(state) >= wal_thr) or
        (is_integer(interval) and now_ms - last >= interval)

    cond do
      not due ->
        {state, []}

      transfer_in_progress?(state) ->
        {state, []}

      true ->
        state =
          Map.merge(state, %{last_auto_compact_ms: now_ms, entries_since_compact: 0})

        {state, [{:next_event, :info, {:ra_log_event, :major_compaction}}]}
    end
  end

  # A snapshot transfer is in flight when this server is receiving one or
  # any peer is being sent one.
  defp transfer_in_progress?(%{snapshot_state: accept}) when not is_nil(accept), do: true

  defp transfer_in_progress?(%{cluster: cluster}) when is_map(cluster) do
    Enum.any?(cluster, fn
      {_, %{status: {:sending_snapshot, _, _}}} -> true
      _ -> false
    end)
  end

  defp transfer_in_progress?(_), do: false

  defp wal_bytes(%{log: %Log{data_dir: dir}}) when is_binary(dir) do
    case File.ls(dir) do
      {:ok, files} ->
        files
        |> Enum.filter(&String.starts_with?(&1, "wal"))
        |> Enum.reduce(0, fn f, acc ->
          case File.stat(Path.join(dir, f)) do
            {:ok, %{size: s}} -> acc + s
            _ -> acc
          end
        end)

      _ ->
        0
    end
  end

  defp wal_bytes(_), do: 0

  # ---------------------------------------------------------------------------
  # Private — log application
  # ---------------------------------------------------------------------------
end
