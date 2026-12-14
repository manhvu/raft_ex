defmodule RaftEx.Infra.Persistence.CharacterizationRefactorTest do
  @moduledoc """
  Characterization tests pinning persistence behaviour before the
  refactor splits and error conversions (tasks 2.3, group 3 flips the
  tests marked CURRENT). Existing `log_test.exs` already pins the
  missing-WAL truncate outcome; this file adds the remaining silent and
  structured paths.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias RaftEx.Infra.Persistence.{Log, LogMeta, LogSnapshot}

  defp log(entries, opts \\ []) do
    entries_map = Map.new(entries, fn {idx, term, cmd} -> {idx, {idx, term, cmd}} end)
    last_index = entries |> Enum.map(&elem(&1, 0)) |> Enum.max(fn -> 0 end)

    last_term =
      entries
      |> List.last()
      |> then(fn
        nil -> 0
        {_, term, _} -> term
      end)

    %Log{
      entries: entries_map,
      range: if(last_index == 0, do: nil, else: {1, last_index}),
      last_term: last_term,
      next_index: last_index + 1,
      last_written_index_term: {last_index, 2},
      wal_name: Keyword.get(opts, :wal_name, nil),
      meta_name: Keyword.get(opts, :meta_name, :char_persist_meta_unused),
      cfg: %{uid: "char-persist-uid"},
      segment_enabled?: Keyword.get(opts, :segment_enabled?, false),
      segment_writer: Keyword.get(opts, :segment_writer, nil)
    }
  end

  describe "Log.truncate/2 with an unreachable WAL" do
    test "returns a staged wal_truncate error and leaves state unchanged" do
      state =
        log([{1, 2, :a}, {2, 2, :b}, {3, 2, :c}],
          wal_name: :"missing_wal_char_#{System.unique_integer([:positive])}"
        )

      log_output =
        capture_log(fn ->
          assert {:error, {:wal_truncate, _cause}} = Log.truncate(2, state)
        end)

      assert log_output =~ "stage=wal_truncate"
      assert Map.keys(state.entries) == [1, 2, 3]
    end

    test "truncates in memory when no WAL is configured" do
      state = log([{1, 2, :a}, {2, 2, :b}, {3, 2, :c}])

      assert {:ok, truncated} = Log.truncate(2, state)
      assert Map.keys(truncated.entries) == [1]
    end
  end

  describe "segment-backed reads with a dead segment writer" do
    setup do
      pid = spawn(fn -> :ok end)
      Process.unlink(pid)
      ref = Process.monitor(pid)
      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 1_000
      %{dead_pid: pid}
    end

    test "sparse_read omits missing entries but logs/counts the segment failure", %{dead_pid: pid} do
      state =
        log([{1, 2, :a}], segment_enabled?: true, segment_writer: pid)

      log_output =
        capture_log(fn ->
          assert {[{1, 2, :a}], ^state} = Log.sparse_read([1, 9], state)
        end)

      assert log_output =~ "stage=segment_read"
    end

    test "fetch_term misses but logs/counts on segment failure", %{dead_pid: pid} do
      state =
        log([{1, 2, :a}], segment_enabled?: true, segment_writer: pid)

      log_output =
        capture_log(fn ->
          assert {nil, ^state} = Log.fetch_term(9, state)
        end)

      assert log_output =~ "stage=segment_read"
      assert {2, ^state} = Log.fetch_term(1, state)
    end
  end

  describe "structured persistence errors (already propagated)" do
    test "LogMeta.store_sync to an unstarted server returns {:error, _}" do
      name = :"missing_meta_char_#{System.unique_integer([:positive])}"
      assert {:error, _reason} = LogMeta.store_sync(name, "uid-1", :current_term, 1)
    end

    test "LogSnapshot.read_meta on garbage returns a staged snapshot_read error" do
      dir = RaftEx.TestSupport.tmp_dir("char_snapshot")
      File.mkdir_p!(dir)
      File.write!(Path.join(dir, "snapshot.dat"), "not a snapshot at all......")

      assert {:error, {:snapshot_read, :invalid_format}} = LogSnapshot.read_meta(dir)
    end

    test "LogSnapshot.read_meta on a missing file returns an error tuple" do
      dir = RaftEx.TestSupport.tmp_dir("char_snapshot_missing")
      assert {:error, _reason} = LogSnapshot.read_meta(dir)
    end
  end
end
