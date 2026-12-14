defmodule RaftEx.TestSupport.FaultInjection do
  @moduledoc """
  Fault-injection primitives for RaftEx chaos tests.

  All helpers are best-effort and clean up after themselves via `on_exit`
  where applicable. They target in-BEAM (single-node) clusters.
  """

  @doc "Crash a server process by id (atom name). Returns :ok."
  def crash(server_name) when is_atom(server_name) do
    case Process.whereis(server_name) do
      nil -> :ok
      pid -> Process.exit(pid, :kill)
    end

    :ok
  end

  @doc "Hard-kill a pid with `:kill` (untrappable) and return `:ok`."
  def hard_kill(pid) when is_pid(pid) do
    Process.exit(pid, :kill)
    :ok
  end

  @doc "Wait until `pid` is dead, polling up to `timeout_ms` (default 5s)."
  def assert_dead(pid, timeout_ms \\ 5_000) when is_pid(pid) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_assert_dead(pid, deadline)
  end

  defp do_assert_dead(pid, deadline) do
    if not Process.alive?(pid) do
      :ok
    else
      if System.monotonic_time(:millisecond) > deadline do
        raise "process #{inspect(pid)} still alive after hard_kill"
      else
        Process.sleep(10)
        do_assert_dead(pid, deadline)
      end
    end
  end

  @doc "Hard-kill `pid` and wait for it to die. Returns `:ok`."
  def hard_kill_and_wait(pid, timeout_ms \\ 5_000) when is_pid(pid) do
    hard_kill(pid)
    assert_dead(pid, timeout_ms)
  end

  @doc "Make a data directory read-only to simulate a disk failure."
  def disk_failure_readonly(dir) do
    File.chmod!(dir, 0o555)
    :ok
  end

  @doc "Restore a data directory to writable."
  def disk_failure_restore(dir) do
    File.chmod!(dir, 0o755)
    :ok
  end

  @doc "Delay execution by `ms` milliseconds (simulates slow RPC)."
  def delay(ms) when is_integer(ms) and ms >= 0 do
    Process.sleep(ms)
    :ok
  end

  @doc "Suspend a server process to simulate an unresponsive (partitioned) node."
  def partition(server_name) when is_atom(server_name) do
    case Process.whereis(server_name) do
      nil -> :ok
      pid -> :sys.suspend(pid)
    end

    :ok
  end

  @doc "Resume a previously suspended server process (heal the partition)."
  def heal(server_name) when is_atom(server_name) do
    case Process.whereis(server_name) do
      nil -> :ok
      pid -> :sys.resume(pid)
    end

    :ok
  end

  @doc "Return the chaos seed from env (CHAOS_SEED) or ExUnit's seed."
  def seed do
    case System.get_env("CHAOS_SEED") do
      nil -> :erlang.phash2(:os.system_time(), 1_000_000)
      v -> String.to_integer(v)
    end
  end

  @doc "Dump a term to a file under the system temp dir for replay/debugging."
  def dump_artifact(name, term) do
    path = Path.join(System.tmp_dir!(), "chaos_#{name}_#{System.system_time(:millisecond)}.term")
    File.write!(path, :erlang.term_to_binary(term))
    path
  end

  @doc """
  Build a seeded `:rand` state from `seed` (default: `seed/0`).

  Same seed always yields the same sequence, so randomized scenarios are
  replayable: record the seed (env `CHAOS_SEED` or the returned seed) on
  any failure.
  """
  def rng(seed \\ nil) do
    s = if is_nil(seed), do: seed(), else: seed
    :rand.seed(:exsss, {s, s * 7 + 1, s * 13 + 17})
  end

  @doc "Draw the next integer in `range` from a seeded state: `{int, new_state}`."
  def next_int(state, %Range{first: first, last: last})
      when is_integer(first) and is_integer(last) and first <= last do
    span = last - first + 1
    {n, new_state} = :rand.uniform_s(span, state)
    {first + n - 1, new_state}
  end

  @doc "Deterministically shuffle `list` with a seeded state: `{shuffled, new_state}`."
  def shuffle(state, list) when is_list(list) do
    indexed = Enum.with_index(list)

    {swapped, new_state} =
      Enum.reduce(indexed, {indexed, state}, fn {_, i}, {acc, st} ->
        {j, st2} = next_int(st, i..(length(acc) - 1))
        {List.replace_at(List.replace_at(acc, i, Enum.at(acc, j)), j, Enum.at(acc, i)), st2}
      end)

    {Enum.map(swapped, &elem(&1, 0)), new_state}
  end

  @doc """
  Poll `fun` until it succeeds or the deadline passes.

  `fun` may return `{:ok, value}`/`{:retry, last}` or any truthy value.
  Returns `{:ok, value}` or `{:error, {:timeout, last}}`. Exceptions in
  `fun` are treated as retries carrying the exception as `last`. This is
  the bounded replacement for `Process.sleep` + assert in fault tests.
  """
  def wait_until(fun, timeout_ms \\ 5_000, interval_ms \\ 10)
      when is_function(fun, 0) and is_integer(timeout_ms) and timeout_ms >= 0 and
             is_integer(interval_ms) and interval_ms > 0 do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(fun, deadline, interval_ms)
  end

  defp do_wait_until(fun, deadline, interval_ms) do
    case attempt(fun) do
      {:ok, value} ->
        {:ok, value}

      {:retry, last} ->
        remaining = deadline - System.monotonic_time(:millisecond)

        if remaining <= 0 do
          {:error, {:timeout, last}}
        else
          Process.sleep(min(interval_ms, remaining))
          do_wait_until(fun, deadline, interval_ms)
        end
    end
  end

  defp attempt(fun) do
    case fun.() do
      {:ok, value} -> {:ok, value}
      {:retry, last} -> {:retry, last}
      false -> {:retry, false}
      nil -> {:retry, nil}
      other -> {:ok, other}
    end
  rescue
    exception -> {:retry, {:raised, exception}}
  catch
    kind, reason -> {:retry, {kind, reason}}
  end

  @doc "Like `wait_until/3` but raises on timeout. Returns the success value."
  def assert_eventually(fun, timeout_ms \\ 5_000, interval_ms \\ 10) do
    case wait_until(fun, timeout_ms, interval_ms) do
      {:ok, value} ->
        value

      {:error, {:timeout, last}} ->
        raise "condition not met within #{timeout_ms}ms (last: #{inspect(last)})"
    end
  end

  @doc """
  Register `fun` to run via `ExUnit.Callbacks.on_exit/1`, right after
  the current test. Use for process/file/env cleanup so a failing fault
  test leaves no residue for later tests.
  """
  def register_cleanup(fun) when is_function(fun, 0) do
    ExUnit.Callbacks.on_exit(fn -> fun.() end)
    :ok
  end

  @doc """
  True when running as root (uid 0), where chmod-based disk faults are
  no-ops and must be skipped with a recorded reason instead.
  """
  def running_as_root? do
    case System.cmd("id", ["-u"]) do
      {uid, 0} -> String.trim(uid) == "0"
      _ -> System.get_env("USER") == "root"
    end
  rescue
    _ -> System.get_env("USER") == "root"
  end

  @doc "Suspend every named server (minority/majority partition simulation)."
  def partition_all(names) when is_list(names), do: Enum.each(names, &partition/1)

  @doc "Resume every named server suspended via `partition_all/1` or `partition/1`."
  def heal_all(names) when is_list(names), do: Enum.each(names, &heal/1)

  @doc "Run `fun` with a temporary env override, restoring afterwards."
  def with_env(key, value, fun) do
    prev = Application.get_env(:raft_ex, key)
    Application.put_env(:raft_ex, key, value)

    try do
      fun.()
    after
      if prev == nil do
        Application.delete_env(:raft_ex, key)
      else
        Application.put_env(:raft_ex, key, prev)
      end
    end
  end
end
