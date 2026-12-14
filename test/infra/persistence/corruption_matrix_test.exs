defmodule RaftEx.Infra.Persistence.CorruptionMatrixTest do
  @moduledoc """
  Storage corruption/failure matrices (tasks 5.1-5.4): WAL corruption at
  targeted offsets, snapshot-file corruption, durable-write failure at
  each stage, and hard-kill during active WAL appends. Recovery
  assertions are prefix properties: recovered entries are always a
  contiguous prefix of what was durably appended, never phantom entries.
  """
  use ExUnit.Case, async: false

  alias RaftEx.Infra.Persistence.{LogSnapshot, LogWal}
  alias RaftEx.TestSupport.{FaultInjection, WalFault}

  @uid :corruption_matrix_uid
  @entries [{1, 1, :a}, {2, 1, :b}, {3, 1, :c}]

  # Build a WAL with one append per entry, stop it, and return
  # {dir, wal_path, size_after_first_record, file_size}.
  defp build_wal do
    dir = RaftEx.TestSupport.tmp_dir("corruption_matrix")
    wal_name = :"cm_wal_#{System.unique_integer([:positive])}"
    config = %{names: %{wal: wal_name}, data_dir: dir, wal_compute_checksums: true}
    {:ok, pid} = LogWal.start_link(config)
    path = Path.join([dir, Atom.to_string(@uid), "wal.dat"])

    [{1, 1, :a}] = @entries |> Enum.take(1) |> tap(fn e -> LogWal.append(wal_name, @uid, e) end)
    size1 = File.stat!(path).size
    Enum.each(Enum.drop(@entries, 1), &LogWal.append(wal_name, @uid, [&1]))
    GenServer.stop(pid)

    {dir, path, size1, File.stat!(path).size}
  end

  defp recover(dir) do
    LogWal.recover(%{data_dir: Path.join(dir, Atom.to_string(@uid))})
  end

  defp assert_prefix(recovered, expected) do
    {_first, _last, entries} = recovered
    assert entries == Enum.take(expected, length(entries))
    assert length(entries) <= length(expected)
  end

  describe "WAL corruption matrix" do
    test "garbage suffix recovers all committed entries" do
      {dir, path, _s1, _size} = build_wal()
      assert :ok = WalFault.append_garbage(path)
      assert {_f, _l, entries} = recover(dir)
      assert entries == @entries
    end

    test "truncation to half recovers a strict committed prefix" do
      {dir, path, _s1, _size} = build_wal()
      assert :ok = WalFault.truncate_at_percent(path, 50)
      recovered = recover(dir)
      assert_prefix(recovered, @entries)
      {_f, _l, entries} = recovered
      assert length(entries) in 1..2
    end

    test "flipped last byte drops only the last record" do
      {dir, path, _s1, size} = build_wal()
      assert :ok = WalFault.corrupt_byte(path, size - 1)
      assert {_f, _l, entries} = recover(dir)
      assert entries == Enum.take(@entries, 2)
    end

    test "flipped first byte of the second record keeps only the first entry" do
      {dir, path, size1, _size} = build_wal()
      assert :ok = WalFault.corrupt_byte(path, size1)
      assert {_f, _l, entries} = recover(dir)
      assert entries == [{1, 1, :a}]
    end

    test "zeroed header recovers no phantom entries" do
      {dir, path, _s1, _size} = build_wal()
      assert :ok = WalFault.zero_range(path, 0, 4)
      recovered = recover(dir)
      assert_prefix(recovered, @entries)
    end

    test "truncated to zero recovers empty" do
      {dir, path, _s1, _size} = build_wal()
      assert :ok = WalFault.truncate_file(path, 0)
      assert {0, 0, []} = recover(dir)
    end

    test "zeroed last byte drops the last record" do
      {dir, path, _s1, size} = build_wal()
      assert :ok = WalFault.zero_range(path, size - 1, 1)
      assert {_f, _l, entries} = recover(dir)
      assert entries == Enum.take(@entries, 2)
    end
  end

  describe "snapshot file corruption" do
    setup do
      dir = RaftEx.TestSupport.tmp_dir("snapshot_corruption_matrix")
      meta = %{index: 3, term: 2}
      mac_state = %{counter: 3, blob: "snapshot-bytes"}
      assert {:ok, _bytes} = LogSnapshot.write(dir, meta, mac_state, true)
      path = Path.join(dir, "snapshot.dat")
      %{dir: dir, path: path, meta: meta, mac_state: mac_state}
    end

    test "valid snapshot recovers", %{dir: dir, meta: meta, mac_state: mac_state} do
      assert {:ok, ^meta, ^mac_state} = LogSnapshot.recover(dir)
      assert :ok = LogSnapshot.validate(dir)
    end

    test "flipped payload byte is reported as an error, never silently recovered", %{
      dir: dir,
      path: path
    } do
      size = File.stat!(path).size
      assert :ok = WalFault.corrupt_byte(path, size - 1)
      assert {:error, _} = LogSnapshot.recover(dir)
      assert {:error, _} = LogSnapshot.validate(dir)
    end

    test "truncated snapshot file is reported as an error", %{dir: dir, path: path} do
      assert :ok = WalFault.truncate_at_percent(path, 50)
      assert {:error, _} = LogSnapshot.recover(dir)
    end

    test "corrupted magic is reported as an error", %{dir: dir, path: path} do
      assert :ok = WalFault.set_byte!(path, 0, ?X)
      assert {:error, _} = LogSnapshot.recover(dir)
    end

    test "corrupted header CRC is reported as an error", %{dir: dir, path: path} do
      assert :ok = WalFault.flip_range(path, 5, 4)
      assert {:error, _} = LogSnapshot.recover(dir)
    end

    test "write into a path that is a regular file fails with a structured error" do
      file_dir = RaftEx.TestSupport.tmp_dir("snapshot_write_failure")
      file_path = Path.join(file_dir, "not_a_dir")
      File.write!(file_path, "occupied")
      assert {:error, _reason} = LogSnapshot.write(file_path, %{index: 1, term: 1}, :state, true)
      refute File.exists?(Path.join(file_path, "snapshot.dat"))
    end
  end

  describe "durable-write failure stages (task 5.3)" do
    test "failing WAL stand-in rejects append, truncate, and truncate_from" do
      pid = WalFault.start_failing_wal(:enospc)
      assert {:error, :enospc} = GenServer.call(pid, {:append, "uid", [{1, 1, :a}]})
      assert {:error, :enospc} = GenServer.call(pid, {:truncate, "uid", 1})
      assert {:error, :enospc} = GenServer.call(pid, {:truncate_from, "uid", 1})
      assert {:error, :enospc} = GenServer.call(pid, {:replace_from, "uid", 1, []})
    end
  end

  describe "hard-kill during WAL appends (task 5.4)" do
    test "recovery after kill during appends yields a contiguous prefix, three times" do
      for run <- 1..3 do
        dir = RaftEx.TestSupport.tmp_dir("wal_hard_kill_#{run}")
        wal_name = :"hk_wal_#{run}_#{System.unique_integer([:positive])}"
        config = %{names: %{wal: wal_name}, data_dir: dir, wal_compute_checksums: true}
        {:ok, pid} = LogWal.start_link(config)

        writer =
          spawn(fn ->
            Enum.each(1..200, fn i ->
              try do
                LogWal.append(wal_name, @uid, [{i, 1, i}], 5_000)
              catch
                _, _ -> :ok
              end
            end)
          end)

        Process.sleep(20)
        # Unlink first: hard-killing a linked LogWal would otherwise take
        # the test process down with it.
        Process.unlink(pid)
        FaultInjection.hard_kill_and_wait(pid)
        if Process.alive?(writer), do: Process.exit(writer, :kill)

        {_f, _l, entries} = LogWal.recover(%{data_dir: Path.join(dir, Atom.to_string(@uid))})
        indexes = Enum.map(entries, &elem(&1, 0))
        assert indexes == Enum.to_list(1..length(indexes)//1)
        assert length(entries) <= 200

        # Server restarts on the same directory: new appends succeed and recover.
        {:ok, pid2} = LogWal.start_link(config)
        next = length(entries) + 1
        assert {:ok, _, _} = LogWal.append(wal_name, @uid, [{next, 1, :resumed}])
        GenServer.stop(pid2)

        {f2, l2, entries2} =
          LogWal.recover(%{data_dir: Path.join(dir, Atom.to_string(@uid))})

        assert List.last(entries2) == {next, 1, :resumed}
        assert_prefix({f2, l2, entries2}, entries ++ [{next, 1, :resumed}])
      end
    end
  end
end
