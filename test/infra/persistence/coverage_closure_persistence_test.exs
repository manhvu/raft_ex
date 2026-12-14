defmodule RaftEx.Infra.Persistence.CoverageClosurePersistenceTest do
  @moduledoc """
  Targeted tests for baseline missed lines in persistence modules
  (see docs/quality-baseline.md "Missed-line inventory at baseline").
  """
  use ExUnit.Case, async: false

  alias RaftEx.Infra.Filesystem
  alias RaftEx.Infra.Persistence.Log
  alias RaftEx.Infra.Persistence.Log.Config
  alias RaftEx.Infra.Persistence.Log.Reads
  alias RaftEx.Infra.Persistence.LogMeta
  alias RaftEx.Infra.Persistence.LogSegmentWriter
  alias RaftEx.Infra.Persistence.LogSegmentWriter.Serialization
  alias RaftEx.Infra.Persistence.LogWal.Codec
  alias RaftEx.Infra.Persistence.SharedWal

  defmodule ReplyErrorServer do
    @moduledoc false
    use GenServer

    def start_link(name), do: GenServer.start_link(__MODULE__, :ok, name: name)

    @impl GenServer
    def init(:ok), do: {:ok, :ok}

    @impl GenServer
    def handle_call({:store, _uid, _key, _value}, _from, state),
      do: {:reply, {:error, :boom_store}, state}

    @impl GenServer
    def handle_call({:delete, _uid}, _from, state),
      do: {:reply, {:error, :boom_delete}, state}
  end

  # ---------------------------------------------------------------------------
  # Serialization (baseline missed: 15, 20, 26, 27, 31, 63, 77, 78, 79, 84)
  # ---------------------------------------------------------------------------

  describe "Serialization" do
    test "decode_entry and safe_command reject corrupt/non-binary terms" do
      assert Serialization.safe_command(:erlang.term_to_binary({:cmd, 1})) == {:ok, {:cmd, 1}}
      assert Serialization.safe_command("not-a-term") == :error
      assert Serialization.safe_command(123) == :error

      bad =
        <<7::64, 1::64, 3::32, "xyz">>

      assert Serialization.decode_entry(bad) == :error
      assert Serialization.decode_entry(<<1, 2, 3>>) == :error

      assert Serialization.decode_entry(Serialization.serialize_entry({4, 2, :ok_cmd})) ==
               {:ok, {4, 2, :ok_cmd}}
    end

    test "parse_entries stops at a corrupt entry and tolerates a torn tail" do
      e1 = Serialization.serialize_entry({1, 1, :a})
      bad = <<2::64, 1::64, 3::32, "xyz">>
      e3 = Serialization.serialize_entry({3, 1, :c})

      data = Serialization.build_header(1, 3, 3) <> e1 <> bad <> e3
      assert Serialization.parse_entries(data) == {:ok, [{1, 1, :a}]}

      torn = Serialization.build_header(1, 1, 1) <> e1 <> <<1, 2, 3>>
      assert Serialization.parse_entries(torn) == {:ok, [{1, 1, :a}]}

      assert Serialization.parse_entries("garbage") == {:error, :corrupt_header}
      assert Serialization.parse_header("garbage") == nil
    end
  end

  # ---------------------------------------------------------------------------
  # LogWal.Codec (baseline missed: 30, 113, 124, 139, 154, 162)
  # ---------------------------------------------------------------------------

  describe "LogWal.Codec" do
    test "do_recover_file on a missing file recovers nothing" do
      missing = Path.join(RaftEx.TestSupport.tmp_dir("codec_missing"), "wal.dat")
      assert Codec.do_recover_file(missing, true) == {0, 0, []}
    end

    test "unchecked recovery stops at an undecodable blob and reads a valid one" do
      dir = RaftEx.TestSupport.tmp_dir("codec_recover")

      write_record = fn name, blob ->
        header = <<0x5241574C::32-unsigned, 2::8, 1::32, byte_size(blob)::32>>
        crc = :erlang.crc32([header, blob])
        path = Path.join(dir, name)
        File.write!(path, <<header::binary, blob::binary, crc::32-unsigned>>)
        path
      end

      valid = write_record.("valid.wal", :erlang.term_to_binary([{1, 1, :a}]))
      assert Codec.do_recover_file(valid, false) == {1, 1, [{1, 1, :a}]}

      invalid = write_record.("invalid.wal", <<1, 2, 3>>)
      assert Codec.do_recover_file(invalid, false) == {0, 0, []}

      # Direct no-checksum decode-error branch keeps prior accumulator.
      assert Codec.recover_verified_record(:unused_fd, false, <<>>, <<1, 2, 3>>, [:sentinel]) ==
               [:sentinel]
    end

    test "read_exact handles bad fds and the zero-length accumulator clause" do
      assert Codec.read_exact(:not_a_fd, 3) == {:error, :arguments}
      assert Codec.read_exact(:not_a_fd, 0, [<<2>>, <<1>>]) == {:ok, <<1, 2>>}
      assert Codec.decode(<<1, 2, 3>>) == :error
      assert Codec.decode(:erlang.term_to_binary([{1, 1, :a}])) == {:ok, [{1, 1, :a}]}
    end
  end

  # ---------------------------------------------------------------------------
  # LogSegmentWriter (baseline missed: 339, 355, 356, 530, 543-551, 558-592,
  # 611, 637, 649, 659, 673-676, 741, 763, 784, 807, 812, 865, 892, 932, 974)
  # ---------------------------------------------------------------------------

  describe "LogSegmentWriter coverage" do
    test "a batch wider than a size-capped empty segment widens that segment (339)" do
      dir = RaftEx.TestSupport.tmp_dir("seg_widen")
      writer = start_writer(dir, max_entries: 100, max_size: 1)

      assert :ok = LogSegmentWriter.write(writer, [{1, 1, :a}, {2, 1, :b}])
      assert {:ok, [{1, 1, :a}, {2, 1, :b}]} = LogSegmentWriter.read(writer, 1, 2)
      assert {1, 2} = LogSegmentWriter.index_range(writer)
    end

    test "sidecar write failure on seal is swallowed and reads still work (892)" do
      dir = RaftEx.TestSupport.tmp_dir("seg_sidecar_fail")
      writer = start_writer(dir)
      assert :ok = LogSegmentWriter.write(writer, [{1, 1, :a}])

      idx_dir = seg_path(dir, "1-1.segment.idx")
      File.mkdir_p!(idx_dir)

      assert :ok = LogSegmentWriter.seal_active_segment(writer)
      assert {:ok, {1, 1, :a}} = LogSegmentWriter.read_entry(writer, 1)
    end

    test "sealed segment with empty index falls back to a full parse (530, 558-592)" do
      path = write_segment_file([{1, 1, :a}, {2, 1, :b}])
      seg = segment_map(path, true, :array.new(), {1, 2})
      state = %{active_segment: nil, segments: [seg]}

      assert {:reply, {:ok, [{1, 1, :a}, {2, 1, :b}]}, ^state} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, state)

      # read_entry through the same empty-index fallback (637, 673-676)
      assert {:reply, {:ok, {2, 1, :b}}, ^state} =
               LogSegmentWriter.handle_call({:read_entry, 2}, nil, state)

      # requested index inside the claimed range but absent from the file
      wide = segment_map(path, true, :array.new(), {1, 5})

      assert {:reply, {:error, :not_found}, _} =
               LogSegmentWriter.handle_call({:read_entry, 5}, nil, %{
                 active_segment: nil,
                 segments: [wide]
               })
    end

    test "full-parse sealed reads report missing entries, corrupt and missing files" do
      # Only entry 1 on disk but the segment claims 1..2: reports [2] missing.
      path = write_segment_file([{1, 1, :a}], range: {1, 2})
      seg = segment_map(path, true, :array.new(), {1, 2})
      state = %{active_segment: nil, segments: [seg]}

      assert {:reply, {:error, {:segment_corrupt, ^path, [2]}}, ^state} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, state)

      garbage = write_segment_file_raw("garbage")
      gseg = segment_map(garbage, true, :array.new(), {1, 2})

      assert {:reply, {:error, :corrupt_header}, _} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, %{
                 active_segment: nil,
                 segments: [gseg]
               })

      missing_path = Path.join(RaftEx.TestSupport.tmp_dir("seg_missing_file"), "nope.segment")
      mseg = segment_map(missing_path, true, :array.new(), {1, 2})

      assert {:reply, {:error, {:segment_missing, ^missing_path, :enoent}}, _} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, %{
                 active_segment: nil,
                 segments: [mseg]
               })
    end

    test "active-segment reads swallow full-parse/indexed errors but return entries (543-551)" do
      valid = write_segment_file([{1, 1, :a}, {2, 1, :b}])

      empty_idx = segment_map(valid, false, :array.new(), {1, 2})
      state = %{active_segment: empty_idx, segments: []}

      assert {:reply, {:ok, [{1, 1, :a}, {2, 1, :b}]}, ^state} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, state)

      garbage = write_segment_file_raw("garbage")
      bad_idx = segment_map(garbage, false, :array.new(), {1, 2})

      assert {:reply, {:ok, []}, _} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, %{
                 active_segment: bad_idx,
                 segments: []
               })

      indexed = segment_map(valid, false, index_for([{1, 1, :a}, {2, 1, :b}]), {1, 2})
      File.rm!(valid)

      assert {:reply, {:ok, []}, _} =
               LogSegmentWriter.handle_call({:read, 1, 2}, nil, %{
                 active_segment: indexed,
                 segments: []
               })
    end

    test "indexed sealed read reports a corrupt payload; read_entry falls back (611, 659)" do
      dir = RaftEx.TestSupport.tmp_dir("seg_indexed_corrupt")
      writer = start_writer(dir, max_entries: 100)
      assert :ok = LogSegmentWriter.write(writer, [{1, 1, :a}, {2, 1, {:cmd, 2}}])
      assert :ok = LogSegmentWriter.seal_active_segment(writer)

      [file] = Path.wildcard(Path.join([dir, "segments", "*.segment"]))
      entry1_len = byte_size(Serialization.serialize_entry({1, 1, :a}))
      payload_offset = 28 + entry1_len + 20
      :ok = RaftEx.TestSupport.WalFault.flip_range(file, payload_offset, 1)

      assert {:error, {:segment_corrupt, ^file, [2]}} = LogSegmentWriter.read(writer, 1, 2)
      assert {:ok, {1, 1, :a}} = LogSegmentWriter.read_entry(writer, 1)
      assert {:error, :not_found} = LogSegmentWriter.read_entry(writer, 2)
    end

    test "binary search exhaustion inside a claimed range is not_found (649, 974)" do
      path = write_segment_file([{1, 1, :a}, {2, 1, :b}])
      seg = segment_map(path, true, index_for([{1, 1, :a}, {2, 1, :b}]), {1, 5})

      assert {:reply, {:error, :not_found}, _} =
               LogSegmentWriter.handle_call({:read_entry, 4}, nil, %{
                 active_segment: nil,
                 segments: [seg]
               })
    end

    test "recovery skips a directory masquerading as a segment file (741)" do
      dir = RaftEx.TestSupport.tmp_dir("seg_dir_entry")
      segment_dir = Path.join(dir, "segments")
      File.mkdir_p!(Path.join(segment_dir, "9-9.segment"))

      assert {:ok, []} = LogSegmentWriter.recover(%{data_dir: dir})
    end

    test "recovery stops indexing at a corrupt entry and at a torn tail (807, 812)" do
      dir = RaftEx.TestSupport.tmp_dir("seg_recover_corrupt_entry")
      segment_dir = Path.join(dir, "segments")
      File.mkdir_p!(segment_dir)

      e1 = Serialization.serialize_entry({1, 1, :a})
      bad = <<2::64, 1::64, 3::32, "xyz">>

      File.write!(
        Path.join(segment_dir, "1-2.segment"),
        Serialization.build_header(1, 2, 2) <> e1 <> bad
      )

      assert {:ok, [seg]} = LogSegmentWriter.recover(%{data_dir: dir})
      assert seg.range == {1, 1}
      assert seg.entry_count == 1

      dir2 = RaftEx.TestSupport.tmp_dir("seg_recover_torn")
      segment_dir2 = Path.join(dir2, "segments")
      File.mkdir_p!(segment_dir2)

      File.write!(
        Path.join(segment_dir2, "1-1.segment"),
        Serialization.build_header(1, 9, 9) <> e1 <> <<1, 2, 3>>
      )

      assert {:ok, [seg2]} = LogSegmentWriter.recover(%{data_dir: dir2})
      assert seg2.range == {1, 1}
      assert seg2.entry_count == 1
    end
  end

  # ---------------------------------------------------------------------------
  # LogMeta (baseline missed: 55, 72, 130, 142, 163, 169, 189, 190, 203, 209,
  # 218, 224, 243, 245, 255, 257, 261, 262, 264, 266)
  # ---------------------------------------------------------------------------

  describe "LogMeta coverage" do
    test "store_sync/delete_sync surface a staged error when the server replies error (55, 72)" do
      name = unique_name("meta_err")
      start_supervised!(%{id: name, start: {ReplyErrorServer, :start_link, [name]}})

      assert LogMeta.store_sync(name, "u", :current_term, 1) ==
               {:error, {:meta_store, :boom_store}}

      assert LogMeta.delete_sync(name, "u") == {:error, {:meta_store, :boom_delete}}
    end

    test "handle_call store/delete reply errors when DETS is unavailable (130, 142, 243, 255)" do
      # ETS table is owned by the test process and vanishes with it.
      tbl = :ets.new(unique_name("meta_ets"), [:named_table, :public])
      state = %{table: tbl, ets_table: tbl, pending_sync: [], sync_scheduled?: false}

      assert {:reply, {:error, %ArgumentError{}}, ^state} =
               LogMeta.handle_call({:store, "u1", :current_term, 3}, {self(), make_ref()}, state)

      # ETS insert happened before the DETS failure.
      assert :ets.lookup_element(tbl, "u1", 2) == 3

      assert {:reply, {:error, %ArgumentError{}}, ^state} =
               LogMeta.handle_call({:delete, "u1"}, {self(), make_ref()}, state)

      assert :ets.lookup(tbl, "u1") == []
    end

    test "handle_cast store/delete log-and-drop DETS failures (209, 224)" do
      tbl = :ets.new(unique_name("meta_cast"), [:named_table, :public])
      state = %{table: tbl}

      assert {:noreply, ^state} =
               LogMeta.handle_cast({:store, "u2", :voted_for, :someone}, state)

      assert :ets.lookup_element(tbl, "u2", 3) == :someone

      assert {:noreply, ^state} = LogMeta.handle_cast({:delete, "u2"}, state)
      assert :ets.lookup(tbl, "u2") == []
    end

    test "sync_commit replies the sync error to pending callers (163, 169)" do
      tbl = :ets.new(unique_name("meta_sync"), [:named_table, :public])
      ref = make_ref()

      state = %{
        table: tbl,
        ets_table: tbl,
        pending_sync: [{{self(), ref}}],
        sync_scheduled?: true
      }

      assert {:noreply, new_state} = LogMeta.handle_info(:sync_commit, state)
      assert_receive {^ref, {:error, _reason}}
      assert new_state.pending_sync == []
      assert new_state.sync_scheduled? == false
    end

    test "terminate flushes and replies :ok to pending sync callers (189, 190)" do
      dir = RaftEx.TestSupport.tmp_dir("meta_terminate")
      tbl = unique_name("meta_term")
      {:ok, _} = :dets.open_file(tbl, file: Path.join(dir, "meta.dets") |> String.to_charlist())
      :ets.new(tbl, [:named_table, :public])
      ref = make_ref()

      assert :ok =
               LogMeta.terminate(:shutdown, %{
                 table: tbl,
                 ets_table: tbl,
                 pending_sync: [{{self(), ref}}]
               })

      assert_receive {^ref, :ok}
      assert :ets.info(tbl) == :undefined
    end
  end

  # ---------------------------------------------------------------------------
  # Log.Reads (baseline missed: 11, 65, 69, 70, 74, 129, 133, 134, 249, 250)
  # ---------------------------------------------------------------------------

  describe "Log.Reads coverage" do
    test "Reads.fold/5 default strategy reads in-memory entries (11)" do
      state = log_state(nil, [{1, 1, :a}, {2, 1, :b}], seg_enabled?: false)
      {entries, ^state} = Reads.fold(1, 2, fn e, acc -> [e | acc] end, [], state)
      assert Enum.reverse(entries) == [{1, 1, :a}, {2, 1, :b}]
    end

    test "fold/sparse_read/fetch_term fall back to memory when the segment read errors (65, 129)" do
      dir = RaftEx.TestSupport.tmp_dir("reads_seg_error")
      writer = start_writer(dir, max_entries: 100)

      assert :ok =
               LogSegmentWriter.write(writer, [{1, 1, :a}, {2, 1, :b}, {3, 1, :c}, {4, 1, :d}])

      assert :ok = LogSegmentWriter.seal_active_segment(writer)
      [file] = Path.wildcard(Path.join([dir, "segments", "*.segment"]))
      File.rm!(file)

      state = log_state(writer, [{3, 1, :c}, {4, 1, :d}])

      {folded, _} = Log.fold(1, 4, fn e, acc -> acc ++ [e] end, [], state)
      assert folded == [{3, 1, :c}, {4, 1, :d}]

      {sparse, _} = Log.sparse_read([1, 3], state)
      assert sparse == [{3, 1, :c}]

      assert {nil, ^state} = Log.fetch_term(1, state)
    end

    test "segment backfill rescues a malformed writer ref and catches a dead one (69-75)" do
      bad = log_state("not-a-pid", [], seg_enabled?: true)
      assert Reads.backfill_from_segments(bad, 1, 3, []) == []

      dead_name = unique_name("seg_dead")
      dead = log_state(dead_name, [], seg_enabled?: true)
      assert Reads.backfill_from_segments(dead, 1, 3, []) == []
    end

    test "sparse_read and fetch_term rescue/catch a broken segment writer (133-139, 249-255)" do
      bad = log_state("not-a-pid", [{1, 1, :a}], seg_enabled?: true)
      {sparse, _} = Log.sparse_read([1, 9], bad)
      assert sparse == [{1, 1, :a}]
      assert {nil, ^bad} = Log.fetch_term(9, bad)

      dead_name = unique_name("seg_dead2")
      dead = log_state(dead_name, [{1, 1, :a}], seg_enabled?: true)
      {sparse2, _} = Log.sparse_read([1, 9], dead)
      assert sparse2 == [{1, 1, :a}]
      assert {nil, ^dead} = Log.fetch_term(9, dead)
    end
  end

  # ---------------------------------------------------------------------------
  # Log.Config (30, 31, 41-43, 48, 52), SharedWal (87, 113), Filesystem (13)
  # ---------------------------------------------------------------------------

  describe "Config / SharedWal / Filesystem coverage" do
    test "write_config_to_dir reports mkdir and tmp-write failures (30)" do
      dir = RaftEx.TestSupport.tmp_dir("config_fail")
      blocker = Path.join(dir, "blocker")
      File.write!(blocker, "x")

      assert {:error, :enotdir} = Config.write_config_to_dir(Path.join(blocker, "sub"), %{a: 1})

      cfg_dir = Path.join(dir, "cfg1")
      File.mkdir_p!(Path.join(cfg_dir, "config.tmp"))

      assert {:error, :eisdir} = Config.write_config_to_dir(cfg_dir, %{a: 1})
      refute File.exists?(Path.join(cfg_dir, "config"))
    end

    test "write_config_to_dir strips volatile keys and round-trips (success path)" do
      dir = Path.join(RaftEx.TestSupport.tmp_dir("config_ok"), "cfg")

      config = %{a: 1, parent: :p, counter: 5, has_changed: true, system_config: %{x: 1}}
      assert :ok = Config.write_config_to_dir(dir, config)
      assert Config.read_config(dir) == {:ok, %{a: 1}}
    end

    test "SharedWal.migrate on a missing directory is a no-op :ok (87)" do
      missing = Path.join(RaftEx.TestSupport.tmp_dir("shared_migrate"), "nope")
      assert :ok = SharedWal.migrate(missing)
    end

    test "SharedWal init reloads the persisted shared file on restart (113)" do
      dir = RaftEx.TestSupport.tmp_dir("shared_restart")
      name = unique_name("shared_wal")
      config = %{name: name, data_dir: dir}

      {:ok, pid} = SharedWal.start_link(config)
      Process.unlink(pid)
      on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

      assert {:ok, 1, 2} = SharedWal.append(name, :uid_a, [{1, 1, :a}, {2, 1, :b}])
      assert SharedWal.read(name, :uid_a, 1, 2) == [{1, 1, :a}, {2, 1, :b}]
      GenServer.stop(pid)

      name2 = unique_name("shared_wal2")
      {:ok, pid2} = SharedWal.start_link(%{name: name2, data_dir: dir})
      Process.unlink(pid2)
      on_exit(fn -> if Process.alive?(pid2), do: GenServer.stop(pid2) end)

      assert SharedWal.read(name2, :uid_a, 2, 2) == [{2, 1, :b}]
      assert SharedWal.info(name2, :uid_a) == {1, 2, 2}
      assert SharedWal.recover(%{data_dir: dir, uid: :uid_a}) == {1, 2, [{1, 1, :a}, {2, 1, :b}]}
    end

    test "Filesystem.make_dir on an existing file is an error, on a dir is :ok (13 area)" do
      dir = RaftEx.TestSupport.tmp_dir("fs_make_dir")
      file = Path.join(dir, "plain-file")
      File.write!(file, "x")

      assert Filesystem.make_dir(dir) == :ok
      assert {:error, :enotdir} = Filesystem.make_dir(file)
      assert {:error, :enotdir} = Filesystem.make_dir(Path.join(file, "sub"))
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp unique_name(prefix),
    do: :"#{prefix}_#{System.unique_integer([:positive])}"

  defp start_writer(dir, opts \\ []) do
    name = unique_name("cov_seg_writer")

    start_supervised!(
      {LogSegmentWriter,
       %{
         name: name,
         data_dir: dir,
         segment_max_entries: Keyword.get(opts, :max_entries, 4),
         segment_max_size_bytes: Keyword.get(opts, :max_size, 1_000_000)
       }},
      id: name
    )

    name
  end

  defp seg_path(dir, file), do: Path.join([dir, "segments", file])

  defp write_segment_file(entries, opts \\ []) do
    {first, last} = Keyword.get(opts, :range, {1, length(entries)})
    path = write_segment_file_raw(Serialization.build_header(first, last, length(entries)))

    data =
      Enum.map_join(entries, &Serialization.serialize_entry/1)

    File.write!(path, Serialization.build_header(first, last, length(entries)) <> data)
    path
  end

  defp write_segment_file_raw(contents) do
    dir = RaftEx.TestSupport.tmp_dir("seg_craft")
    path = Path.join(dir, "crafted.segment")
    File.write!(path, contents)
    path
  end

  defp segment_map(path, sealed, index, range) do
    %{
      id: 1,
      path: path,
      range: range,
      entry_count: :array.size(index),
      size_bytes: 28,
      sealed: sealed,
      fd: nil,
      read_fd: nil,
      index: index
    }
  end

  defp index_for(entries) do
    {index, _offset} =
      Enum.reduce(entries, {:array.new(), 28}, fn {idx, _, _} = entry, {arr, off} ->
        bin = Serialization.serialize_entry(entry)
        {:array.set(:array.size(arr), {idx, off, byte_size(bin)}, arr), off + byte_size(bin)}
      end)

    index
  end

  defp log_state(writer, entries, opts \\ []) do
    %Log{
      entries: Map.new(entries, fn {idx, _, _} = e -> {idx, e} end),
      range: {1, 10},
      next_index: 11,
      last_term: 1,
      last_written_index_term: {10, 1},
      segment_writer: writer,
      segment_enabled?: Keyword.get(opts, :seg_enabled?, true),
      data_dir: "/tmp/coverage_closure_reads"
    }
  end
end
