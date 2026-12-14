defmodule RaftEx.Infra.Persistence.Log.Reads do
  @moduledoc """
  Range reads, fold, sparse/partial reads extracted from Log.
  """

  alias RaftEx.Domain.LruCache
  alias RaftEx.Error
  alias RaftEx.Infra.Persistence.Log
  alias RaftEx.Infra.Persistence.LogSegmentWriter

  def fold(from, to, fun, acc, state, strategy \\ :error)

  def fold(from, to, fun, acc, %Log{range: {start, _ending}} = state, :error)
      when to >= from and to >= start do
    found = entries_in_range(state.entries, from, to)
    # Cold entries evicted to sealed segments are merged back so a range
    # spanning memory and segments reads correctly (13.2).
    all =
      (found ++ backfill_from_segments(state, from, to, found))
      |> Enum.sort_by(fn {idx, _, _} -> idx end)
      |> Enum.uniq_by(fn {idx, _, _} -> idx end)

    {final_acc, _} =
      Enum.reduce(all, {acc, state}, fn entry, {acc_acc, st} ->
        {fun.(entry, acc_acc), st}
      end)

    {final_acc, state}
  end

  def fold(from, to, fun, acc, %Log{} = state, :return) do
    fold(from, to, fun, acc, state, :error)
  end

  def fold(_from, _to, _fun, acc, state, _strategy), do: {acc, state}

  # Fetch indexes missing from memory from sealed segments. Returns [] when
  # segment storage is disabled, unavailable, or fails.
  @doc false
  def backfill_from_segments(
        %{segment_enabled?: true, segment_writer: seg} = _state,
        from,
        to,
        found
      )
      when not is_nil(seg) do
    have = MapSet.new(found, fn {idx, _, _} -> idx end)
    missing = for idx <- from..to//1, not MapSet.member?(have, idx), do: idx

    case missing do
      [] ->
        []

      [first | _] ->
        last = List.last(missing)

        try do
          case LogSegmentWriter.read(seg, first, last) do
            {:ok, entries} ->
              entries

            {:error, _} = error ->
              # Observable fallback: in-memory entries remain authoritative
              # for the covered range; log/count the segment failure.
              _ = Error.report_result(:segment_read, error)
              []
          end
        rescue
          exception ->
            _ = Error.report(:segment_read, exception)
            []
        catch
          kind, reason ->
            _ = Error.report(:segment_read, {kind, reason})
            []
        end
    end
  end

  @doc false
  def backfill_from_segments(_state, _from, _to, _found), do: []

  # A short range over a large log is probed index by index, which avoids
  # scanning the whole entries map. A range wider than the map (a sparse log,
  # or a range larger than the log) falls back to filtering the map.
  @doc false
  def entries_in_range(entries, from, to) do
    span = to - from + 1

    if span <= map_size(entries) do
      for idx <- from..to, entry = Map.get(entries, idx), do: entry
    else
      entries
      |> Enum.filter(fn {idx, _} -> idx >= from and idx <= to end)
      |> Enum.sort_by(fn {idx, _} -> idx end)
      |> Enum.map(fn {_idx, entry} -> entry end)
    end
  end

  @doc """
  Read specific entries by index.

  Returns `{entries, state}` where entries is a list of `{index, term, command}` tuples.
  """
  @spec sparse_read([RaftEx.Domain.Types.index()], Log.t()) :: {[term()], Log.t()}
  def sparse_read(indexes, %Log{} = state) do
    {found, missing} =
      Enum.reduce(indexes, {[], []}, fn idx, {es, ms} ->
        case Map.get(state.entries, idx) do
          nil -> {es, [idx | ms]}
          entry -> {[entry | es], ms}
        end
      end)

    extra =
      case {missing, state} do
        {[], _} ->
          []

        {_, %{segment_enabled?: true, segment_writer: seg}} when not is_nil(seg) ->
          wanted = MapSet.new(missing)

          try do
            case LogSegmentWriter.read(seg, Enum.min(missing), Enum.max(missing)) do
              {:ok, entries} ->
                Enum.filter(entries, fn {idx, _, _} -> MapSet.member?(wanted, idx) end)

              {:error, _} = error ->
                _ = Error.report_result(:segment_read, error)
                []
            end
          rescue
            exception ->
              _ = Error.report(:segment_read, exception)
              []
          catch
            kind, reason ->
              _ = Error.report(:segment_read, {kind, reason})
              []
          end

        _ ->
          []
      end

    {Enum.sort_by(Enum.reverse(found) ++ extra, fn {idx, _, _} -> idx end), state}
  end

  @doc """
  Build a read plan for partial reads.

  Returns a map with `:dir`, `:read`, and `:plan` keys indicating
  which entries are in memory vs need to be read from disk.
  """
  @spec partial_read(
          [RaftEx.Domain.Types.index()],
          Log.t(),
          (RaftEx.Domain.Types.index(), RaftEx.Domain.Types.term_num(), term() -> term())
        ) :: %{dir: Path.t(), read: map(), plan: list()}
  def partial_read(indexes, %Log{} = state, _transform_fun) do
    {in_memory, need_disk} =
      Enum.split_with(indexes, fn idx ->
        Map.has_key?(state.entries, idx)
      end)

    read_map =
      in_memory
      |> Enum.into(%{}, fn idx ->
        {idx, Map.get(state.entries, idx)}
      end)

    plan =
      Enum.map(need_disk, fn idx ->
        {:read_from_segment, idx}
      end)

    %{
      dir: state.data_dir,
      read: read_map,
      plan: plan
    }
  end

  @doc """
  Execute a read plan, fetching entries from disk as needed.
  """
  @spec execute_read_plan(map(), term(), (term() -> term()), keyword()) ::
          {map(), term()}
  def execute_read_plan(plan, flru, transform_fun, _options) do
    # In a full implementation, this would read from segment files
    # For now, return what we have in the plan
    results =
      plan.read
      |> Map.new(fn {idx, entry} ->
        case entry do
          {^idx, term, cmd} ->
            {idx, transform_fun.(idx, term, cmd)}

          _ ->
            {idx, nil}
        end
      end)

    {results, flru || LruCache.new(1, nil)}
  end

  @doc """
  Get information about a read plan.
  """
  @spec read_plan_info(map()) :: %{
          num_read: non_neg_integer(),
          num_in_segments: non_neg_integer(),
          num_segments: non_neg_integer()
        }
  def read_plan_info(plan) do
    %{
      num_read: map_size(plan.read),
      num_in_segments: length(plan.plan),
      num_segments: 0
    }
  end

  @doc """
  Fetch the term for a specific index.
  """
  @spec fetch_term(RaftEx.Domain.Types.index(), Log.t()) ::
          {RaftEx.Domain.Types.term_num() | nil, Log.t()}
  def fetch_term(idx, %Log{} = state) do
    case Map.get(state.entries, idx) do
      {^idx, term, _} -> {term, state}
      nil -> fetch_term_from_segment(idx, state)
    end
  end

  # Cold read for entries evicted to sealed segments (13.2). When segment
  # storage is disabled this is a plain miss.
  defp fetch_term_from_segment(idx, %{segment_enabled?: true, segment_writer: seg} = state)
       when not is_nil(seg) do
    try do
      case LogSegmentWriter.read_entry(seg, idx) do
        {:ok, {^idx, term, _}} ->
          {term, state}

        {:error, _} = error ->
          _ = Error.report_result(:segment_read, error)
          {nil, state}
      end
    rescue
      exception ->
        _ = Error.report(:segment_read, exception)
        {nil, state}
    catch
      kind, reason ->
        _ = Error.report(:segment_read, {kind, reason})
        {nil, state}
    end
  end

  defp fetch_term_from_segment(_idx, state), do: {nil, state}
end
