defmodule RaftEx.Infra.Persistence.ReachabilityPersistenceTest do
  @moduledoc """
  Reachability tests for persistence lines that the baseline coverage run
  reported as missed. Asserts observable outcomes only; defensive catch
  clauses that no concrete trigger can reach are left to the report.
  """
  use ExUnit.Case, async: false

  alias RaftEx.Infra.Filesystem
  alias RaftEx.Infra.Persistence.Log
  alias RaftEx.Infra.Persistence.Log.Snapshots
  alias RaftEx.Infra.Persistence.LogMeta
  alias RaftEx.Infra.Persistence.LogSegmentWriter
  alias RaftEx.Infra.Persistence.LogSnapshot
  alias RaftEx.Infra.Persistence.LogWal
  alias RaftEx.Infra.Persistence.LogWal.Codec

  defmodule FailingDeleteWriter do
    @moduledoc false
    use GenServer

    def start_link(name), do: GenServer.start_link(__MODULE__, :ok, name: name)

    @impl GenServer
    def init(:ok), do: {:ok, :ok}

    @impl GenServer
    def handle_call({:delete_up_to, _index}, _from, state) do
      {:reply, {:error, :boom_seg}, state}
    end
  end

  # ---------------------------------------------------------------------------
  # LogSnapshot
  # ---------------------------------------------------------------------------

  describe "LogSnapshot chunked accept failures" do
    test "begin_accept aborts when the temp write fails after open (FIFO reader closes)" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_fifo")
      fifo = Path.join(dir, "thefifo")
      {_, 0} = System.cmd("mkfifo", [fifo])

      attempt = fn ->
        temp = Path.join(dir, "snapshot.dat.tmp")
        File.ln_s!(fifo, temp)

        task =
          Task.async(fn -> LogSnapshot.begin_accept(dir, String.duplicate("x", 80_000_000)) end)

        {:ok, reader_fd} = :file.open(fifo, [:read, :binary, :raw])
        :ok = :file.close(reader_fd)
        result = Task.await(task, 15_000)

        case result do
          {:ok, state} -> LogSnapshot.abort(state)
          other -> other
        end
      end

      # The huge meta term_to_binary opens the window between the FIFO
      # open rendezvous and the first write; retry guards scheduling jitter.
      results =
        Enum.map(1..3, fn _ ->
          if File.exists?(Path.join(dir, "snapshot.dat.tmp")),
            do: File.rm!(Path.join(dir, "snapshot.dat.tmp"))

          attempt.()
        end)

      assert {:error, :epipe} in results
      refute File.exists?(Path.join(dir, "snapshot.dat.tmp"))
      assert File.exists?(fifo)
    end

    test "accept_chunk/2 generic 4-tuple state reports a closed-fd write failure" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_chunk4")
      assert {:ok, state} = LogSnapshot.begin_accept(dir, %{index: 5, term: 3})
      {_bytes, _crc, _temp, fd} = state
      :file.close(fd)

      assert {:error, :einval} = LogSnapshot.accept_chunk(<<999::32-integer, "data">>, state)
    end

    test "accept_chunk/2 5-tuple state reports a closed-fd write failure" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_chunk5")
      assert {:ok, state} = LogSnapshot.begin_accept(dir, %{index: 5, term: 3})

      meta_bin = :erlang.term_to_binary(%{index: 5, term: 3})

      first =
        <<"RASN", 1, 0::32-integer, byte_size(meta_bin)::32-integer, meta_bin::binary>>

      assert {:ok, state5} = LogSnapshot.accept_chunk(first, state)
      {_bytes, _partial, _crc, _temp, fd} = state5
      :file.close(fd)

      assert {:error, :einval} = LogSnapshot.accept_chunk(<<999::32-integer, "data">>, state5)
    end

    test "complete_accept aborts when the rename target directory is missing" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_complete_missing")
      real = Path.join(dir, "spare.dat")
      File.write!(real, "012345678")
      {:ok, fd} = :file.open(real, [:write, :binary, :raw])

      missing_temp = Path.join([dir, "nope", "snapshot.dat.tmp"])
      state = {0, 0, 999, missing_temp, fd}

      assert {:error, :enoent} = LogSnapshot.complete_accept(<<1::32-integer, "data">>, state)
      refute File.exists?(missing_temp)
    end

    test "complete_accept keeps a temp path that does not end in .tmp (snapshot_file_of else)" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_complete_nontmp")
      path = Path.join(dir, "custom.dat")
      File.write!(path, "012345678")
      {:ok, fd} = :file.open(path, [:write, :binary, :raw])

      assert {:ok, 4} =
               LogSnapshot.complete_accept(<<1::32-integer, "data">>, {0, 0, 999, path, fd})

      assert File.exists?(path)
      assert byte_size(File.read!(path)) == 9
    end
  end

  describe "LogSnapshot crafted/truncated files" do
    test "read_meta rejects an over-large meta_size via the fallback clause" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_huge_meta")

      File.write!(
        Path.join(dir, "snapshot.dat"),
        <<"RASN", 1, 0::32-integer, 64_000_001::32-unsigned>>
      )

      assert {:error, {:snapshot_read, :invalid_format}} = LogSnapshot.read_meta(dir)
    end

    test "read_meta reports eof when the meta body is entirely absent" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_body_eof")
      File.write!(Path.join(dir, "snapshot.dat"), <<"RASN", 1, 0::32-integer, 50::32-unsigned>>)

      assert {:error, {:snapshot_read, :unexpected_eof_when_parsing_header}} =
               LogSnapshot.read_meta(dir)
    end

    test "recover rejects truncations at every boundary with a staged error" do
      cases = %{
        "empty" => "",
        "partial_magic" => "RA",
        "magic_only" => "RASN",
        "bad_magic" => "XXXXdata"
      }

      for {name, contents} <- cases do
        dir = RaftEx.TestSupport.tmp_dir("reach_snap_trunc_#{name}")
        File.write!(Path.join(dir, "snapshot.dat"), contents)
        assert {:error, {:snapshot_read, :invalid_format}} = LogSnapshot.recover(dir), name
      end

      # Correct CRC but the inner meta_size claims more than the file holds.
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_trunc_inner")
      data = <<100::32-unsigned>>
      File.write!(Path.join(dir, "snapshot.dat"), snapshot_file(data))
      assert {:error, {:snapshot_read, :invalid_format}} = LogSnapshot.recover(dir)

      # Correct CRC, meta is a valid term but not a map.
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_nonmap_meta")
      meta_bin = :erlang.term_to_binary(:not_a_map)
      state_bin = :erlang.term_to_binary(:state)
      data = <<byte_size(meta_bin)::32-unsigned, meta_bin::binary, state_bin::binary>>
      File.write!(Path.join(dir, "snapshot.dat"), snapshot_file(data))
      assert {:error, {:snapshot_read, :invalid_format}} = LogSnapshot.recover(dir)

      # Correct CRC, meta/state blobs are not external terms.
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_bad_terms")
      data = <<5::32-unsigned, "junk!", "junk!">>
      File.write!(Path.join(dir, "snapshot.dat"), snapshot_file(data))
      assert {:error, {:snapshot_read, :invalid_format}} = LogSnapshot.recover(dir)
    end
  end

  defp snapshot_file(data) do
    crc = :erlang.crc32(data)
    <<"RASN", 1, crc::32-integer, data::binary>>
  end

  # ---------------------------------------------------------------------------
  # Codec / Serialization / Filesystem / LogMeta evidence tests
  # ---------------------------------------------------------------------------

  describe "Codec.read_exact with a fake io device" do
    test "a get_chars reply of {:ok, <<>>} is treated as eof" do
      fake =
        spawn(fn ->
          loop = fn loop ->
            receive do
              {:io_request, from, ref, {:get_chars, _, _, _}} ->
                send(from, {:io_reply, ref, {:ok, <<>>}})
                loop.(loop)

              _other ->
                loop.(loop)
            end
          end

          loop.(loop)
        end)

      on_exit(fn -> if Process.alive?(fake), do: Process.exit(fake, :kill) end)

      assert Codec.read_exact(fake, 5) == :eof
      assert Codec.read_exact(fake, 5, [<<1>>]) == :eof
      assert Codec.decode(123) == :error
    end
  end

  describe "Filesystem.make_dir observable outcomes" do
    test "existing directory is :ok, existing file is an error" do
      dir = RaftEx.TestSupport.tmp_dir("reach_fs_mkdir")
      file = Path.join(dir, "plain")
      File.write!(file, "x")

      assert Filesystem.make_dir(dir) == :ok
      assert {:error, :enotdir} = Filesystem.make_dir(file)
    end
  end

  describe "LogMeta ETS-only table (DETS raises, rescued)" do
    test "handle_cast store/delete update ETS and drop the DETS failure" do
      tbl = :ets.new(unique_name("reach_meta"), [:named_table, :public])
      on_exit(fn -> if :ets.info(tbl) != :undefined, do: :ets.delete(tbl) end)
      state = %{table: tbl}

      assert {:noreply, ^state} = LogMeta.handle_cast({:store, "u1", :voted_for, :someone}, state)
      assert :ets.lookup_element(tbl, "u1", 3) == :someone

      assert {:noreply, ^state} = LogMeta.handle_cast({:delete, "u1"}, state)
      assert :ets.lookup(tbl, "u1") == []
    end
  end

  # ---------------------------------------------------------------------------
  # Log.Snapshots
  # ---------------------------------------------------------------------------

  describe "Snapshots.snapshot_size and cluster storage" do
    test "snapshot_size returns the on-disk size when a snapshot exists" do
      dir = RaftEx.TestSupport.tmp_dir("reach_snap_size")
      snap_dir = Path.join(dir, "snapshot")
      assert {:ok, _} = LogSnapshot.write(snap_dir, %{index: 2, term: 1}, :state, true)
      size = File.stat!(Path.join(snap_dir, "snapshot.dat")).size

      assert Snapshots.snapshot_size(%Log{data_dir: dir}) == size
      assert Snapshots.snapshot_size(%Log{data_dir: Path.join(dir, "missing")}) == nil
    end

    test "checkpoint stores storable_cluster for non-map, uid-less, and junk peers" do
      cases = [
        {:not_a_map, %{}},
        {%{"p1" => %{voter_status: %{membership: :promotable}}},
         %{"p1" => %{voter_status: %{membership: :promotable, uid: nil}}}},
        {%{"p2" => :junk}, %{"p2" => %{voter_status: %{membership: :voter, uid: nil}}}}
      ]

      for {cluster, expected} <- cases do
        dir = RaftEx.TestSupport.tmp_dir("reach_cluster")

        state =
          %Log{
            entries: %{1 => {1, 7, :a}},
            range: {1, 1},
            last_term: 7,
            data_dir: dir,
            cfg: %{uid: "cluster-uid"}
          }

        {_updated, []} =
          Snapshots.checkpoint(1, cluster, {0, RaftEx.Domain.Machine.Simple}, :mac, state)

        assert {:ok, meta, :mac} = LogSnapshot.recover(Path.join(dir, "snapshot"))
        assert meta.cluster == expected
      end
    end

    test "checkpoint still compacts when sealing fails (nil segment writer)" do
      dir = RaftEx.TestSupport.tmp_dir("reach_checkpoint_seal_err")

      state =
        %Log{
          entries: %{1 => {1, 3, :a}, 2 => {2, 3, :b}},
          range: {1, 2},
          last_term: 3,
          data_dir: dir,
          cfg: %{uid: "seal-err-uid"},
          segment_writer: nil,
          segment_enabled?: true
        }

      {updated, []} = Snapshots.checkpoint(2, %{}, {0, RaftEx.Domain.Machine.Simple}, :mac, state)

      assert updated.entries == %{}
      assert updated.current_snapshot == {2, 3}
    end
  end

  describe "Snapshots.seal_oldest / delete_segments_up_to" do
    test "seal_oldest with nil writer and with empty entries" do
      log = %Log{segment_writer: nil, entries: %{1 => {1, 1, :a}}}
      assert {:error, :no_segment_writer} = Snapshots.seal_oldest(log, 1)

      empty = %Log{segment_writer: :fake_writer, entries: %{}}
      assert {:ok, ^empty} = Snapshots.seal_oldest(empty, 5)
    end

    test "seal_oldest evicts sealed entries even when the mem table is bogus" do
      dir = RaftEx.TestSupport.tmp_dir("reach_seal_evict")
      writer = start_segment_writer(dir)

      log =
        %Log{
          entries: %{1 => {1, 1, :a}, 2 => {2, 1, :b}},
          range: {1, 2},
          segment_writer: writer,
          mem_table: :no_such_ets_table_xyz
        }

      assert {:ok, evicted} = Snapshots.seal_oldest(log, 2)
      assert evicted.entries == %{}
      assert {:ok, [{1, 1, :a}, {2, 1, :b}]} = LogSegmentWriter.read(writer, 1, 2)
    end

    test "delete_segments_up_to nil, error-reply, raising, and exiting writers" do
      assert :ok = Snapshots.delete_segments_up_to(%Log{segment_writer: nil}, 5)

      fake = unique_name("reach_fake_seg")
      start_supervised!(%{id: fake, start: {FailingDeleteWriter, :start_link, [fake]}})

      assert {:error, {:segment_write, :boom_seg}} =
               Snapshots.delete_segments_up_to(%Log{segment_writer: fake}, 5)

      assert {:error, {:segment_write, %FunctionClauseError{}}} =
               Snapshots.delete_segments_up_to(%Log{segment_writer: 123}, 5)

      dead = unique_name("reach_dead_seg")

      assert {:error, {:segment_write, {:exit, {:noproc, _}}}} =
               Snapshots.delete_segments_up_to(%Log{segment_writer: dead}, 5)
    end
  end

  describe "Snapshots best-effort WAL truncation with a dead WAL" do
    test "install_snapshot still installs when WAL truncate returns an error tuple" do
      state =
        %Log{
          entries: %{1 => {1, 2, :a}, 2 => {2, 2, :b}, 3 => {3, 2, :c}},
          range: {1, 3},
          cfg: %{uid: "install-dead-wal"},
          wal_name: unique_name("reach_missing_wal")
        }

      assert {:ok, updated, []} = Snapshots.install_snapshot({2, 2}, nil, [], state)
      assert Map.keys(updated.entries) == [3]
      assert updated.current_snapshot == {2, 2}
    end

    test "checkpoint still compacts when WAL truncate returns an error tuple" do
      dir = RaftEx.TestSupport.tmp_dir("reach_checkpoint_dead_wal")

      state =
        %Log{
          entries: %{1 => {1, 1, :a}, 2 => {2, 1, :b}},
          range: {1, 2},
          last_term: 1,
          data_dir: dir,
          cfg: %{uid: "checkpoint-dead-wal"},
          wal_name: unique_name("reach_missing_wal2")
        }

      {updated, []} = Snapshots.checkpoint(2, %{}, {0, RaftEx.Domain.Machine.Simple}, :mac, state)
      assert updated.entries == %{}
      assert updated.current_snapshot == {2, 1}
    end
  end

  # ---------------------------------------------------------------------------
  # Log
  # ---------------------------------------------------------------------------

  describe "Log reachability" do
    test "init with segment_storage but no :segment_writer name yields a nil writer" do
      uid = "reach_init_seg_#{System.unique_integer([:positive])}"
      data_dir = RaftEx.TestSupport.tmp_dir("reach_init_seg")
      meta_name = start_meta(data_dir)

      conf = %{
        uid: uid,
        segment_storage: true,
        system_config: %{
          data_dir: data_dir,
          names: %{wal: :unused_wal_seg, log_meta: meta_name, open_mem_tbls: :unused_mem}
        }
      }

      state = Log.init(conf)

      assert state.segment_enabled? == true
      assert state.segment_writer == nil
      Log.close(state)
    end

    test "truncate all entries clears range; sparse range start normalizes to the survivor" do
      base = log_with([{1, 1, :a}, {2, 1, :b}, {3, 1, :c}])

      assert {:ok, truncated} = Log.truncate(1, base)
      assert truncated.entries == %{}
      assert truncated.range == nil

      sparse = %Log{
        entries: %{3 => {3, 1, :c}, 5 => {5, 1, :e}},
        range: {5, 5},
        cfg: %{},
        wal_name: nil,
        mem_table: nil
      }

      assert {:ok, truncated2} = Log.truncate(4, sparse)
      assert Map.keys(truncated2.entries) == [3]
      assert truncated2.range == {3, 3}
    end

    test "truncate and replace_from succeed through a live WAL" do
      base = RaftEx.TestSupport.tmp_dir("reach_log_live_wal")
      uid = "reach-live-uid"
      {wal_name, pid} = start_wal(base, uid)

      state =
        %Log{
          entries: %{1 => {1, 1, :a}, 2 => {2, 1, :b}},
          range: {1, 2},
          last_term: 1,
          cfg: %{uid: uid},
          wal_name: wal_name,
          mem_table: nil
        }

      assert {:ok, truncated} = Log.truncate(2, state)
      assert Map.keys(truncated.entries) == [1]

      assert {:ok, replaced} = Log.replace_from(1, [{1, 9, :z}], truncated)
      assert replaced.entries == %{1 => {1, 9, :z}}

      GenServer.stop(pid)
      {_f, _l, recovered} = LogWal.recover(%{data_dir: Path.join(base, uid)})
      assert recovered == [{1, 9, :z}]
    end

    test "replace_from with no new entries and no WAL truncates in memory only" do
      state = log_with([{1, 1, :a}, {2, 1, :b}, {3, 1, :c}])

      assert {:ok, updated} = Log.replace_from(2, [], state)
      assert Map.keys(updated.entries) == [1]
      assert updated.range == {1, 1}
    end

    test "replace_from/truncate with an integer WAL name surface the wrapper error tuple" do
      state = %{
        log_with([{1, 1, :a}, {2, 1, :b}])
        | cfg: %{uid: "reach-int-wal"},
          wal_name: 123
      }

      assert {:error, {:wal_truncate, {:error, :function_clause}}} =
               Log.replace_from(2, [{2, 2, :x}], state)

      assert {:error, {:wal_truncate, {:error, :function_clause}}} = Log.truncate(2, state)
      assert Map.keys(state.entries) == [1, 2]
    end

    test "Log.delete_segments_up_to delegates (nil writer is :ok)" do
      assert :ok = Log.delete_segments_up_to(%Log{segment_writer: nil}, 3)
    end
  end

  defp log_with(entries) do
    map = Map.new(entries, fn {idx, _, _} = e -> {idx, e} end)
    last_term = entries |> List.last() |> elem(1)

    %Log{
      entries: map,
      range: {1, length(entries)},
      last_term: last_term,
      next_index: length(entries) + 1,
      last_written_index_term: {length(entries), last_term},
      cfg: %{},
      wal_name: nil,
      mem_table: nil
    }
  end

  # ---------------------------------------------------------------------------
  # LogWal client-facing failures
  # ---------------------------------------------------------------------------

  describe "LogWal client failures" do
    test "replace_from to a dead WAL name is caught by the client wrapper" do
      dead = unique_name("reach_dead_wal_client")

      assert {:error, {:wal_truncate, {:exit, {:noproc, _}}}} =
               LogWal.replace_from(dead, "u", 1, [])
    end

    test "replace_from and append_async report ensure-file failures for a bad uid" do
      base = RaftEx.TestSupport.tmp_dir("reach_wal_bad_uid")
      File.write!(Path.join(base, "blocker"), "x")
      {wal_name, pid} = start_wal(base, "good-uid")

      assert {:error, _reason} = LogWal.replace_from(wal_name, "blocker/sub", 1, [])
      assert LogWal.info(wal_name, "never-seen") == {0, 0, 0}

      assert :ok = LogWal.append_async(wal_name, "blocker/sub", [{1, 1, :a}])
      assert_receive {:wal_written, {:error, _reason2}}, 2_000

      GenServer.stop(pid)
    end

    test "direct handle_call append with a non-caller from replies {:error, _} (reply_or_noreply else)" do
      base = RaftEx.TestSupport.tmp_dir("reach_wal_direct_err")
      File.write!(Path.join(base, "blocker"), "x")

      state = %LogWal{
        config: LogWal.normalize_config(%{dir: base, wal_sync_method: :none}),
        files: %{}
      }

      assert {:reply, {:error, _reason}, ^state} =
               LogWal.handle_call({:append, "blocker/sub", [{1, 1, :a}]}, :direct_from, state)
    end
  end

  # ---------------------------------------------------------------------------
  # LogWal flush / truncate / rotation failures
  # ---------------------------------------------------------------------------

  describe "LogWal flush and rewrite failures" do
    test "append to a wal.dat symlinked to /dev/null fails at datasync" do
      base = RaftEx.TestSupport.tmp_dir("reach_wal_devnull")
      uid = "devnull-uid"
      server_dir = Path.join(base, uid)
      File.mkdir_p!(server_dir)
      File.ln_s!("/dev/null", Path.join(server_dir, "wal.dat"))

      {wal_name, pid} = start_wal(base, uid)
      assert {:error, :enodev} = LogWal.append(wal_name, uid, [{1, 1, :a}])
      GenServer.stop(pid)
    end

    test "truncate_from fails when wal.dat.tmp is a directory and leaves entries intact" do
      base = RaftEx.TestSupport.tmp_dir("reach_wal_trunc_tmpdir")
      uid = "trunc-uid"
      {wal_name, pid} = start_wal(base, uid)

      for i <- 1..3, do: assert({:ok, _, _} = LogWal.append(wal_name, uid, [{i, 1, {:cmd, i}}]))

      server_dir = Path.join(base, uid)
      File.mkdir_p!(Path.join(server_dir, "wal.dat.tmp"))

      assert {:error, _reason} = LogWal.truncate_from(wal_name, uid, 2)

      GenServer.stop(pid)
      {_f, _l, recovered} = LogWal.recover(%{data_dir: server_dir})
      assert Enum.map(recovered, &elem(&1, 0)) == [1, 2, 3]
    end

    test "replace_from down to an empty combined log reports {from, from-1}" do
      base = RaftEx.TestSupport.tmp_dir("reach_wal_replace_empty")
      uid = "replace-empty-uid"
      {wal_name, pid} = start_wal(base, uid)

      for i <- 1..3, do: assert({:ok, _, _} = LogWal.append(wal_name, uid, [{i, 1, {:cmd, i}}]))

      assert :ok = LogWal.replace_from(wal_name, uid, 1, [])
      assert LogWal.info(wal_name, uid) == {1, 0, 0}

      GenServer.stop(pid)
      assert {0, 0, []} = LogWal.recover(%{data_dir: Path.join(base, uid)})
    end

    test "rotation sequence continues past a pre-existing rotated file" do
      base = RaftEx.TestSupport.tmp_dir("reach_wal_rot_seq")
      uid = "rot-seq-uid"
      server_dir = Path.join(base, uid)
      File.mkdir_p!(server_dir)
      File.write!(Path.join(server_dir, "wal.2.dat"), "junk")

      {wal_name, pid} =
        start_wal(base, uid, wal_max_size_bytes: 1, wal_max_batch_size: 100)

      assert {:ok, _, _} = LogWal.append(wal_name, uid, [{1, 1, :a}])
      GenServer.stop(pid)

      assert File.exists?(Path.join(server_dir, "wal.3.dat"))
      {_f, _l, recovered} = LogWal.recover(%{data_dir: server_dir})
      assert recovered == [{1, 1, :a}]
    end
  end

  # ---------------------------------------------------------------------------
  # LogWal direct-callback crafted states
  # ---------------------------------------------------------------------------

  describe "LogWal direct handle_call crafted file states" do
    test "append reaching the batch limit flushes immediately (flush_if_full)" do
      {base, uid, server_dir} = wal_with_entries("reach_flush_full", [{1, 1, :a}])
      path = Path.join(server_dir, "wal.dat")
      {:ok, fd} = :file.open(path, [:append, :binary, :raw])

      state =
        crafted_state(uid, wal_file(path, fd), wal_max_batch_size: 1, wal_sync_method: :none)

      assert {:reply, {:ok, 0, 1}, new_state} =
               LogWal.handle_call({:append, uid, [{1, 1, :a}]}, :direct_from, state)

      # The entry was appended by the direct call (first_index kept from craft).
      assert new_state.files[uid].buffer_size == 0
      :file.close(new_state.files[uid].fd)
      {_f, _l, recovered} = LogWal.recover(%{data_dir: server_dir})
      assert {1, 1, :a} in recovered
      _ = base
    end

    test "close_original_fd nil, einval, badarg, and cross-process-owner clauses via truncate_from" do
      # nil fd: rewrite succeeds end to end.
      {_base, uid, server_dir} = wal_with_entries("reach_close_nil", [{1, 1, :a}])
      path = Path.join(server_dir, "wal.dat")
      state = crafted_state(uid, wal_file(path, nil), wal_sync_method: :none)

      assert {:reply, :ok, new_state} =
               LogWal.handle_call({:truncate_from, uid, 1}, :direct_from, state)

      new_fd = new_state.files[uid].fd
      assert {:ok, _size} = :file.position(new_fd, :eof)
      :file.close(new_fd)

      # Already-closed fd: :file.close -> {:error, :einval} -> treated as :ok.
      {_b2, uid2, server_dir2} = wal_with_entries("reach_close_einval", [{1, 1, :a}, {2, 1, :b}])
      path2 = Path.join(server_dir2, "wal.dat")
      {:ok, closed_fd} = :file.open(path2, [:append, :binary, :raw])
      :ok = :file.close(closed_fd)
      state2 = crafted_state(uid2, wal_file(path2, closed_fd), wal_sync_method: :none)

      assert {:reply, :ok, new_state2} =
               LogWal.handle_call({:truncate_from, uid2, 2}, :direct_from, state2)

      :file.close(new_state2.files[uid2].fd)

      # Fake fd atom: :file.close -> {:error, :badarg} propagates as rewrite error.
      {_b3, uid3, server_dir3} = wal_with_entries("reach_close_badarg", [{1, 1, :a}, {2, 1, :b}])
      path3 = Path.join(server_dir3, "wal.dat")
      state3 = crafted_state(uid3, wal_file(path3, :not_a_fd), wal_sync_method: :none)

      assert {:reply, {:error, :badarg}, ^state3} =
               LogWal.handle_call({:truncate_from, uid3, 2}, :direct_from, state3)

      # FD owned by another process: :file.close raises, caught by close_original_fd.
      {_b4, uid4, server_dir4} = wal_with_entries("reach_close_owner", [{1, 1, :a}, {2, 1, :b}])
      path4 = Path.join(server_dir4, "wal.dat")
      holder = spawn_fd_holder(path4)
      state4 = crafted_state(uid4, wal_file(path4, holder.fd), wal_sync_method: :none)

      assert {:reply, {:error, _reason}, _state4} =
               LogWal.handle_call({:truncate_from, uid4, 2}, :direct_from, state4)

      Process.exit(holder.pid, :kill)
    end

    test "rotation catch clause fires when rotation_seq cannot be interpolated" do
      {_base, uid, server_dir} = wal_with_entries("reach_rotate_catch", [])
      path = Path.join(server_dir, "wal.dat")
      {:ok, fd} = :file.open(path, [:append, :binary, :raw])

      file = wal_file(path, fd, rotation_seq: %{})

      state =
        crafted_state(uid, file,
          wal_max_batch_size: 1,
          wal_sync_method: :none,
          wal_max_size_bytes: 1
        )

      assert {:reply, {:ok, 0, 1}, new_state} =
               LogWal.handle_call({:append, uid, [{1, 1, :a}]}, :direct_from, state)

      # Catch branch reopens the live path and keeps the written entry.
      refute File.exists?(Path.join(server_dir, "wal.1.dat"))
      :file.close(fd)
      :file.close(new_state.files[uid].fd)
      {_f, _l, recovered} = LogWal.recover(%{data_dir: server_dir})
      assert recovered == [{1, 1, :a}]
    end

    test "failed rotation keeps the original file when reopening the path fails" do
      base = RaftEx.TestSupport.tmp_dir("reach_rotate_reopen")
      uid = "rotate-reopen-uid"
      server_dir = Path.join(base, uid)
      # wal.dat is a directory: the crafted fd (/dev/null) carries the write,
      # sync_fd fails on it, and reopening the directory path then fails too.
      File.mkdir_p!(Path.join(server_dir, "wal.dat"))
      {:ok, fd} = :file.open("/dev/null", [:append, :binary, :raw])

      file = wal_file(Path.join(server_dir, "wal.dat"), fd, file_size: 999_999)

      state =
        crafted_state(uid, file,
          wal_max_batch_size: 1,
          wal_sync_method: :none,
          wal_max_size_bytes: 1
        )

      assert {:reply, {:ok, 0, 1}, new_state} =
               LogWal.handle_call({:append, uid, [{1, 1, :a}]}, :direct_from, state)

      assert new_state.files[uid].fd == fd
      :file.close(fd)
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp unique_name(prefix), do: :"#{prefix}_#{System.unique_integer([:positive])}"

  defp start_wal(base, _uid, opts \\ []) do
    name = unique_name("reach_wal")

    config =
      %{
        names: %{wal: name},
        data_dir: base,
        wal_max_size_bytes: Keyword.get(opts, :wal_max_size_bytes, 256_000_000),
        wal_max_batch_size: Keyword.get(opts, :wal_max_batch_size, 8192),
        wal_sync_method: Keyword.get(opts, :wal_sync_method, :datasync)
      }

    {:ok, pid} = LogWal.start_link(config)
    Process.unlink(pid)
    on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)
    {name, pid}
  end

  defp wal_with_entries(prefix, entries) do
    base = RaftEx.TestSupport.tmp_dir(prefix)
    uid = "uid-#{System.unique_integer([:positive])}"
    {wal_name, pid} = start_wal(base, uid)

    for entry <- entries, do: assert({:ok, _, _} = LogWal.append(wal_name, uid, [entry]))

    GenServer.stop(pid)
    File.mkdir_p!(Path.join(base, uid))
    {base, uid, Path.join(base, uid)}
  end

  defp wal_file(path, fd, overrides \\ []) do
    file = %{
      path: path,
      fd: fd,
      buffer: [],
      buffer_size: 0,
      pending_sync: [],
      pending_writes: [],
      first_index: 0,
      last_index: 0,
      file_size: Keyword.get(overrides, :file_size, 0),
      rotation_seq: Keyword.get(overrides, :rotation_seq, 1)
    }

    file
  end

  defp crafted_state(uid, file, config_opts) do
    config =
      LogWal.normalize_config(
        Map.merge(
          %{wal_sync_method: :none, wal_compute_checksums: true},
          Map.new(config_opts)
        )
      )

    %LogWal{config: config, files: %{uid => file}, flush_timer: nil, flush_scheduled?: false}
  end

  defp spawn_fd_holder(path) do
    parent = self()

    pid =
      spawn(fn ->
        {:ok, fd} = :file.open(path, [:append, :binary, :raw])
        send(parent, {:holder_fd, self(), fd})

        receive do
          :release -> :file.close(fd)
        after
          :infinity -> :ok
        end
      end)

    fd =
      receive do
        {:holder_fd, ^pid, fd} -> fd
      after
        2_000 -> flunk("fd holder did not report")
      end

    %{pid: pid, fd: fd}
  end

  defp start_segment_writer(dir) do
    name = unique_name("reach_seg_writer")

    {:ok, pid} =
      LogSegmentWriter.start_link(%{
        name: name,
        data_dir: dir,
        segment_max_entries: 100,
        segment_max_size_bytes: 1_000_000
      })

    Process.unlink(pid)
    on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)
    name
  end

  defp start_meta(data_dir) do
    suffix = System.unique_integer([:positive])
    system = :"reach_log_init_system_#{suffix}"
    meta_name = :"#{system}_meta"

    start_supervised!(%{
      id: meta_name,
      start:
        {LogMeta, :start_link,
         [%{name: system, data_dir: data_dir, names: %{log_meta: meta_name}}]}
    })

    meta_name
  end
end
