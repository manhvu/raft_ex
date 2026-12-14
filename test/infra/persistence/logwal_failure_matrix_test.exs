defmodule RaftEx.Infra.Persistence.LogWalFailureMatrixTest do
  @moduledoc """
  LogWal failure-stage matrix (tasks 5.3, 7.2): async-append batch flush,
  truncate of unknown uid, atomic rewrite failure under a read-only
  server directory, /dev/full write failures, and rotation failure
  recovery. Runs as a non-root user; chmod-based rows skip under root.
  """
  use ExUnit.Case, async: false

  alias RaftEx.Infra.Observability.Metrics
  alias RaftEx.Infra.Persistence.LogWal
  alias RaftEx.TestSupport.FaultInjection

  @uid :logwal_failure_uid

  defp start_wal(extra \\ %{}) do
    dir = RaftEx.TestSupport.tmp_dir("logwal_failure")
    wal_name = :"lf_wal_#{System.unique_integer([:positive])}"

    config =
      Map.merge(
        %{names: %{wal: wal_name}, data_dir: dir, wal_compute_checksums: true},
        extra
      )

    {:ok, pid} = LogWal.start_link(config)
    {dir, wal_name, pid}
  end

  defp server_dir(dir), do: Path.join(dir, Atom.to_string(@uid))
  defp recover(dir), do: LogWal.recover(%{data_dir: server_dir(dir)})

  test "append_async empty batch and batch-size flush persist entries" do
    {_dir, wal_name, pid} = start_wal(%{wal_max_batch_size: 2})

    assert :ok = LogWal.append_async(wal_name, @uid, [])
    assert :ok = LogWal.append_async(wal_name, @uid, [{1, 1, :a}, {2, 1, :b}, {3, 1, :c}])
    assert {:ok, 4, 4} = LogWal.append(wal_name, @uid, [{4, 1, :d}])

    GenServer.stop(pid)
    {_f, _l, entries} = recover(_dir)
    assert entries == [{1, 1, :a}, {2, 1, :b}, {3, 1, :c}, {4, 1, :d}]
  end

  test "recover on a missing server directory yields empty" do
    missing = Path.join(RaftEx.TestSupport.tmp_dir("logwal_missing_dir"), "nope")
    assert {0, 0, []} = LogWal.recover(%{data_dir: missing})
  end

  test "truncate and truncate_from of an unknown uid are no-op :ok" do
    {_dir, wal_name, _pid} = start_wal()
    assert :ok = LogWal.truncate(wal_name, :never_appended_uid, 5)
    assert :ok = LogWal.truncate_from(wal_name, :never_appended_uid, 5)
  end

  test "replace_from under a read-only server directory fails and leaves entries unchanged" do
    if FaultInjection.running_as_root?() do
      IO.puts("skip: chmod-based fault is a no-op under root")
    end

    {dir, wal_name, pid} = start_wal()
    assert {:ok, 1, 3} = LogWal.append(wal_name, @uid, [{1, 1, :a}, {2, 1, :b}, {3, 1, :c}])

    unless FaultInjection.running_as_root?() do
      FaultInjection.disk_failure_readonly(server_dir(dir))

      try do
        assert {:error, _} = LogWal.replace_from(wal_name, @uid, 2, [{2, 1, :new}])
      after
        FaultInjection.disk_failure_restore(server_dir(dir))
      end
    end

    GenServer.stop(pid)
    assert {_f, _l, entries} = recover(dir)
    assert entries == [{1, 1, :a}, {2, 1, :b}, {3, 1, :c}]
  end

  test "append against /dev/full returns an error and does not acknowledge" do
    dir = RaftEx.TestSupport.tmp_dir("logwal_devfull")
    wal_name = :"lf_full_wal_#{System.unique_integer([:positive])}"
    server = server_dir(dir)
    File.mkdir_p!(server)
    :ok = :file.make_symlink("/dev/full", Path.join(server, "wal.dat"))

    {:ok, pid} =
      LogWal.start_link(%{names: %{wal: wal_name}, data_dir: dir, wal_compute_checksums: true})

    # Unlink so the WAL survives test-process exit; on_exit then stops it
    # deterministically (a linked WAL can die with the test pid first).
    Process.unlink(pid)

    on_exit(fn ->
      try do
        if Process.alive?(pid), do: GenServer.stop(pid)
      catch
        _, _ -> :ok
      end
    end)

    assert {:error, _reason} = LogWal.append(wal_name, @uid, [{1, 1, :a}])
  end

  test "rotation failure recovers by reopening and later appends still succeed" do
    if FaultInjection.running_as_root?() do
      IO.puts("skip: chmod-based fault is a no-op under root")
    end

    {dir, wal_name, pid} = start_wal(%{wal_max_size_bytes: 10})
    assert {:ok, _, _} = LogWal.append(wal_name, @uid, [{1, 1, :a}])

    errors_before = Metrics.get(:wal_rotation_errors) || 0

    unless FaultInjection.running_as_root?() do
      FaultInjection.disk_failure_readonly(server_dir(dir))

      try do
        # Size exceeds the tiny cap, so this append attempts a rotation
        # whose rename fails under the read-only directory.
        assert {:ok, _, _} = LogWal.append(wal_name, @uid, [{2, 1, :b}])
      after
        FaultInjection.disk_failure_restore(server_dir(dir))
      end

      assert (Metrics.get(:wal_rotation_errors) || 0) >= errors_before + 1
    end

    assert {:ok, _, _} = LogWal.append(wal_name, @uid, [{3, 1, :c}])
    GenServer.stop(pid)

    {_f, _l, entries} = recover(dir)
    assert Enum.member?(entries, {3, 1, :c})
  end
end
