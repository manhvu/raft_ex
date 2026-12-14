defmodule RaftEx.Error do
  @moduledoc """
  Normalized error contract for RaftEx (see `docs/error-inventory.md`
  for the stage registry and old-reason mapping).

  Functional failures surface as `{:error, {stage, cause}}` where
  `stage` is one of `stages/0` and `cause` is the original error term.
  This is a BREAKING shape versus the previous ad-hoc bare-atom reasons.

  Purity boundary: `wrap/2`, `error/2`, and `stages/0` are pure and may be
  used from domain code. `report/2` and `report_result/2` are effectful
  (log + metrics counter) and must only be called at app/infra
  boundaries, never from pure domain logic.
  """

  require Logger

  alias RaftEx.Infra.Observability.Metrics

  @stages [
    :startup,
    :recovery,
    :command_append,
    :wal_append,
    :wal_sync,
    :wal_truncate,
    :wal_rotate,
    :wal_recovery,
    :wal_read,
    :log_read,
    :segment_read,
    :segment_write,
    :meta_store,
    :term_persist,
    :snapshot_install,
    :snapshot_transfer,
    :snapshot_read,
    :transport_send,
    :transport_call,
    :membership,
    :cluster_wait,
    :rpc,
    :machine_apply,
    :internal
  ]

  @type stage ::
          :startup
          | :recovery
          | :command_append
          | :wal_append
          | :wal_sync
          | :wal_truncate
          | :wal_rotate
          | :wal_recovery
          | :wal_read
          | :log_read
          | :segment_read
          | :segment_write
          | :meta_store
          | :term_persist
          | :snapshot_install
          | :snapshot_transfer
          | :snapshot_read
          | :transport_send
          | :transport_call
          | :membership
          | :cluster_wait
          | :rpc
          | :machine_apply
          | :internal
  @type t :: {:error, {stage(), term()}}

  @doc "Return the documented error-stage registry."
  @spec stages() :: [stage()]
  def stages, do: @stages

  @doc "Return true when `stage` is in the registry."
  @spec valid_stage?(stage()) :: boolean()
  def valid_stage?(stage), do: stage in @stages

  @doc "Build a normalized staged error."
  @spec error(stage(), term()) :: t()
  def error(stage, cause), do: {:error, {stage, cause}}

  @doc """
  Wrap a result tuple with a stage. Successes (`:ok`, `{:ok, _}`) pass
  through unchanged; errors become `{:error, {stage, cause}}` unless
  already staged with the same stage.
  """
  @spec wrap(stage(), term()) :: term()
  def wrap(_stage, :ok), do: :ok
  def wrap(_stage, {:ok, _} = ok), do: ok
  def wrap(_stage, {:error, {staged_stage, _cause}} = err) when staged_stage in @stages, do: err
  def wrap(stage, {:error, cause}), do: {:error, {stage, cause}}

  @doc """
  Log and count a failure, returning its normalized staged error.

  Effectful: call only at app/infra boundaries. Counting is
  best-effort — a metrics-store failure never masks the original error.
  """
  @spec report(stage(), term()) :: t()
  def report(stage, cause) do
    Logger.error("RaftEx.Error: stage=#{stage} cause=#{inspect(cause)}")
    count_error(stage)
    error(stage, cause)
  end

  @doc """
  Report a result if it is an error; pass successes through unchanged.
  """
  @spec report_result(stage(), term()) :: term()
  def report_result(stage, {:error, cause}) do
    case cause do
      {^stage, original} -> report(stage, original)
      {staged_stage, original} when staged_stage in @stages -> report(staged_stage, original)
      _ -> report(stage, cause)
    end
  end

  def report_result(_stage, result), do: result

  @doc """
  Run `fun` as a documented best-effort operation: failures are logged
  and counted under `stage` and returned as a staged error for the
  caller to consciously ignore. Never fabricates a success value.
  """
  @spec attempt_best_effort(stage(), (-> term())) :: {:ok, term()} | t()
  def attempt_best_effort(stage, fun) when is_function(fun, 0) do
    {:ok, fun.()}
  rescue
    exception -> report(stage, exception)
  catch
    kind, reason -> report(stage, {kind, reason})
  end

  @doc "Read the per-stage error counter (`0` when never incremented)."
  @spec error_count(stage()) :: non_neg_integer()
  def error_count(stage) do
    case Metrics.get({:error_counts, stage}) do
      value when is_integer(value) -> value
      _ -> 0
    end
  end

  defp count_error(stage) do
    Metrics.inc({:error_counts, stage})
    Metrics.inc(:errors_total)
  rescue
    # Counting must never mask the failure being reported.
    _ -> :ok
  catch
    _, _ -> :ok
  end
end
