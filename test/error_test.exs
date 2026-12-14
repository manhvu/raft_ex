defmodule RaftEx.ErrorTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias RaftEx.Error
  alias RaftEx.Infra.Observability.Metrics

  setup do
    Metrics.init()
    Metrics.reset()
    :ok
  end

  describe "stage registry" do
    test "stages are the documented atoms" do
      assert Error.valid_stage?(:wal_append)
      assert Error.valid_stage?(:cluster_wait)
      refute Error.valid_stage?(:not_a_stage)
      assert :internal in Error.stages()
    end
  end

  describe "wrap/2 (pure)" do
    test "successes pass through" do
      assert Error.wrap(:wal_append, :ok) == :ok
      assert Error.wrap(:wal_append, {:ok, 42}) == {:ok, 42}
    end

    test "errors gain the stage" do
      assert Error.wrap(:wal_sync, {:error, :eisdir}) == {:error, {:wal_sync, :eisdir}}
    end

    test "already-staged errors are idempotent" do
      err = {:error, {:wal_sync, :eisdir}}
      assert Error.wrap(:wal_sync, err) == err
      # A different outer stage must not nest tuples.
      assert Error.wrap(:command_append, err) == err
    end

    test "error/2 builds the tuple" do
      assert Error.error(:startup, :enoent) == {:error, {:startup, :enoent}}
    end
  end

  describe "report/2 (effectful boundary)" do
    test "returns staged error, logs, and counts only its stage" do
      log =
        capture_log(fn ->
          assert {:error, {:wal_append, :enospc}} = Error.report(:wal_append, :enospc)
        end)

      assert log =~ "stage=wal_append"
      assert log =~ ":enospc"
      assert Error.error_count(:wal_append) == 1
      assert Error.error_count(:transport_send) == 0
      assert Metrics.get(:errors_total) == 1
    end

    test "report_result passes successes through without counting" do
      assert Error.report_result(:wal_append, {:ok, 1}) == {:ok, 1}
      assert Error.report_result(:wal_append, :ok) == :ok
      assert Error.error_count(:wal_append) == 0
    end

    test "report_result stages raw errors exactly once" do
      capture_log(fn ->
        assert {:error, {:wal_truncate, :noproc}} =
                 Error.report_result(:wal_truncate, {:error, :noproc})
      end)

      assert Error.error_count(:wal_truncate) == 1
    end
  end

  describe "facade staging" do
    test "ping to a missing server returns a staged transport_call error" do
      missing = {:"error_missing_ping_#{System.unique_integer([:positive])}", node()}

      assert {:error, {:transport_call, :noproc}} = RaftEx.ping(missing, 300)
    end

    test "process_command to a missing server returns a staged error, not a hang" do
      missing = {:"error_missing_cmd_#{System.unique_integer([:positive])}", node()}

      assert {:error, _reason} = RaftEx.process_command(missing, :probe, 300)
    end
  end

  describe "attempt_best_effort/2" do
    test "returns {:ok, value} on success" do
      assert {:ok, 7} = Error.attempt_best_effort(:internal, fn -> 7 end)
    end

    test "returns a single staged error on raise and counts it" do
      capture_log(fn ->
        result =
          Error.attempt_best_effort(:machine_apply, fn -> raise ArgumentError, "boom" end)

        assert {:error, {:machine_apply, %ArgumentError{}}} = result
      end)

      assert Error.error_count(:machine_apply) == 1
    end
  end
end
