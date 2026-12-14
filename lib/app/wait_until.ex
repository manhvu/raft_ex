defmodule RaftEx.App.WaitUntil do
  alias RaftEx.Error

  @moduledoc """
  Deadline-based condition waiting shared by cluster join/wait paths.

  `wait_until/3` checks immediately, then polls on a monotonic-clock
  deadline, so a condition that is already true returns without
  consuming a fixed sleep. Timeout failures are staged as
  `{:error, {:cluster_wait, {:timeout, last_result}}}`.
  """

  @type result :: {:ok, term()} | {:retry, term()} | {:error, term()}

  @doc """
  Poll `fun` until it succeeds, fails terminally, or the deadline passes.

  `fun` returns:

  - `{:ok, value}` — success, returned as-is;
  - `{:retry, last}` — keep polling until the deadline;
  - `{:error, reason}` — terminal failure, returned (staged by caller
    if desired) without further polling;
  - any other value — treated as `{:ok, value}`.

  A raised exception from `fun`/catch is treated as `{:retry, ...}`
  with the failure logged and counted under `:cluster_wait`, unless
  the deadline has passed.

  Negative timeouts and non-positive poll intervals return a staged
  `{:error, {:cluster_wait, {:invalid_timeout, _}}}` (or
  `:invalid_poll_interval`) immediately instead of raising.
  """
  @spec wait_until(integer(), integer(), (-> result())) ::
          {:ok, term()} | {:error, term()}
  def wait_until(timeout_ms, _poll_ms, _fun)
      when is_integer(timeout_ms) and timeout_ms < 0 do
    {:error, {:cluster_wait, {:invalid_timeout, timeout_ms}}}
  end

  def wait_until(_timeout_ms, poll_ms, _fun)
      when is_integer(poll_ms) and poll_ms <= 0 do
    {:error, {:cluster_wait, {:invalid_poll_interval, poll_ms}}}
  end

  def wait_until(timeout_ms, poll_ms, fun)
      when is_integer(timeout_ms) and timeout_ms >= 0 and is_integer(poll_ms) and poll_ms > 0 and
             is_function(fun, 0) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    loop(deadline, poll_ms, fun)
  end

  @doc """
  Poll `fun` a bounded number of attempts (immediate first check).

  Same `fun` contract as `wait_until/3`; exhaustion returns a staged
  `:cluster_wait` timeout error carrying the last retry value.
  """
  @spec wait_attempts(integer(), integer(), (-> result())) ::
          {:ok, term()} | {:error, term()}
  def wait_attempts(attempts, _poll_ms, _fun)
      when is_integer(attempts) and attempts < 0 do
    {:error, {:cluster_wait, {:invalid_attempts, attempts}}}
  end

  def wait_attempts(_attempts, poll_ms, _fun)
      when is_integer(poll_ms) and poll_ms <= 0 do
    {:error, {:cluster_wait, {:invalid_poll_interval, poll_ms}}}
  end

  def wait_attempts(attempts, poll_ms, fun)
      when is_integer(attempts) and attempts >= 0 and is_integer(poll_ms) and poll_ms > 0 and
             is_function(fun, 0) do
    loop_attempts(attempts, poll_ms, fun)
  end

  @doc """
  Sleep for `ms` milliseconds. This is the single place cluster retry
  cadence sleeps; condition waits should prefer `wait_until/3`, which
  returns as soon as the condition holds instead of sleeping full cycles.
  """
  @spec delay(non_neg_integer()) :: :ok
  def delay(ms) when is_integer(ms) and ms <= 0, do: :ok

  def delay(ms) when is_integer(ms) and ms > 0 do
    {:ok, agent} = Agent.start_link(fn -> 0 end)

    try do
      _ =
        wait_until(ms, ms, fn ->
          if Agent.get_and_update(agent, fn n -> {n, n + 1} end) < 1 do
            {:retry, :delaying}
          else
            {:ok, :done}
          end
        end)

      :ok
    after
      Agent.stop(agent)
    end
  end

  defp loop(deadline, poll_ms, fun) do
    case attempt(fun) do
      {:ok, _} = ok ->
        ok

      {:error, _} = error ->
        error

      {:retry, last} ->
        remaining = deadline - System.monotonic_time(:millisecond)

        if remaining <= 0 do
          {:error, {:cluster_wait, {:timeout, last}}}
        else
          Process.sleep(min(poll_ms, remaining))
          loop(deadline, poll_ms, fun)
        end
    end
  end

  defp loop_attempts(0, _poll_ms, _fun) do
    {:error, {:cluster_wait, {:timeout, :attempts_exhausted}}}
  end

  defp loop_attempts(attempts, poll_ms, fun) do
    case attempt(fun) do
      {:ok, _} = ok ->
        ok

      {:error, _} = error ->
        error

      {:retry, last} ->
        if attempts <= 1 do
          {:error, {:cluster_wait, {:timeout, last}}}
        else
          Process.sleep(poll_ms)
          loop_attempts(attempts - 1, poll_ms, fun)
        end
    end
  end

  defp attempt(fun) do
    case fun.() do
      {:ok, _} = ok -> ok
      {:retry, _} = retry -> retry
      {:error, _} = error -> error
      other -> {:ok, other}
    end
  rescue
    exception ->
      _ = Error.report(:cluster_wait, exception)
      {:retry, {:raised, exception}}
  catch
    kind, reason ->
      _ = Error.report(:cluster_wait, {kind, reason})
      {:retry, {kind, reason}}
  end
end
