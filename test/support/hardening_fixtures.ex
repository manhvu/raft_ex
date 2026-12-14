defmodule RaftEx.TestSupport.SnapshotFixture do
  @moduledoc """
  Deterministic multi-chunk snapshot fixture (task 1.4).

  Builds a state larger than one snapshot chunk without randomness so
  first/middle/last chunk paths are exercised deterministically.
  """

  @doc "Build a deterministic binary of at least `size` bytes."
  def large_state(size \\ 100_000) when is_integer(size) and size > 0 do
    chunk = "raft-snapshot-fixture-0123456789"
    repeats = div(size, byte_size(chunk)) + 1

    1..repeats
    |> Enum.map_join(fn i -> "#{chunk}#{rem(i, 10)}|" end)
    |> binary_part(0, size)
  end

  @doc "Default fixture used by placeholder tests (> 64 KiB)."
  def default, do: large_state(100_000)
end

defmodule RaftEx.TestSupport.RpcInterceptor do
  @moduledoc """
  Duplicate/reordered RPC interceptor (task 1.4).

  Pure helpers plus a recording process so tests can assert that duplicate
  and reordered deliveries are tolerated.
  """

  @doc "Duplicate a message: `[msg, msg]`."
  def duplicate(msg), do: [msg, msg]

  @doc "Swap the first two messages; shorter lists are returned unchanged."
  def reorder([a, b | rest]), do: [b, a | rest]
  def reorder(other), do: other

  @doc "Start a recorder that stores every delivered message in order."
  def start_recorder do
    {:ok, pid} = Agent.start_link(fn -> [] end)
    pid
  end

  @doc "Deliver `msg` to the recorder."
  def deliver(recorder_pid, msg) do
    Agent.update(recorder_pid, fn msgs -> msgs ++ [msg] end)
  end

  @doc "Read all recorded messages in delivery order."
  def recorded(recorder_pid) do
    Agent.get(recorder_pid, & &1)
  end

  @doc "Drop a message: delivers nothing (`[]`)."
  def drop(_msg), do: []

  @doc "Duplicate a message `n` times (`n >= 0`): `[msg, msg, ...]` (`n` copies)."
  def duplicate_n(_msg, 0), do: []

  def duplicate_n(msg, n) when is_integer(n) and n > 0 do
    List.duplicate(msg, n)
  end

  @doc """
  Reorder `list` by a permutation of its indices.

  `permute([:a, :b, :c], [2, 0, 1]) == [:c, :a, :b]`.
  Raises if the permutation does not cover every index exactly once.
  """
  def permute(list, permutation) when is_list(list) and is_list(permutation) do
    expected = Enum.to_list(0..(length(list) - 1)//1)

    if Enum.sort(permutation) != expected and list != [] do
      raise ArgumentError, "not a permutation of #{inspect(list)}: #{inspect(permutation)}"
    end

    Enum.map(permutation, &Enum.at(list, &1))
  end

  @doc "Mark a message as delayed until released: `{:delayed, msg}`."
  def delay(msg), do: {:delayed, msg}

  @doc "Release one delayed message back to a plain message."
  def release_delayed({:delayed, msg}), do: msg
  def release_delayed(msg), do: msg

  @doc "Release every delayed message in `list`, preserving order."
  def release_all(list) when is_list(list), do: Enum.map(list, &release_delayed/1)

  @doc """
  Rewrite the `:term` of a map/struct message (RPC structs carry `:term`).

  Non-map messages are wrapped as `{:with_term, term, msg}` so tests on
  arbitrary payloads still get a distinguishable stale-term variant.
  """
  def with_term(msg, term) when is_map(msg), do: Map.put(msg, :term, term)
  def with_term(msg, term), do: {:with_term, term, msg}

  @doc """
  Start a gate that holds messages until released (delay-until-released).

  `hold/2` queues a message; `release/1` returns held messages in order
  and clears the gate; `release_to/2` sends each held message to a pid.
  """
  def start_gate do
    {:ok, pid} = Agent.start_link(fn -> [] end)
    pid
  end

  @doc "Hold `msg` at the gate instead of delivering it."
  def hold(gate, msg) do
    Agent.update(gate, fn held -> held ++ [msg] end)
  end

  @doc "Messages currently held at the gate, in arrival order."
  def held(gate), do: Agent.get(gate, & &1)

  @doc "Release all held messages in order and clear the gate."
  def release(gate) do
    Agent.get_and_update(gate, fn held -> {held, []} end)
  end

  @doc "Send every held message to `pid` (as-is) and clear the gate. Returns the count sent."
  def release_to(gate, pid) when is_pid(pid) do
    messages = release(gate)
    Enum.each(messages, &send(pid, &1))
    length(messages)
  end
end
