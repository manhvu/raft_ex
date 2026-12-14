defmodule RaftEx.App.ServerRuntime.Batching do
  @moduledoc """
  Bounded pending-command queue extracted from ServerRuntime.
  """

  @doc false
  def enqueue_command(from, cmd, state) do
    q = Map.get(state, :cmd_batch_queue, :queue.new())
    max = Map.get(state.conf, :max_pending_commands, 1024)

    if :queue.len(q) >= max do
      # Direct reply (no marker): this path never goes through
      # `handle_effects`, so there is nothing for `ensure_call_replied`
      # to strip, and the caller already has its exactly-one reply.
      :gen_statem.reply(from, {:error, :backpressure})
      {:keep_state, state, []}
    else
      state = Map.put(state, :cmd_batch_queue, :queue.in(cmd, q))
      {:keep_state, schedule_batch_flush(state), []}
    end
  end

  @doc false
  def schedule_batch_flush(state) do
    if Map.get(state, :batch_flush_scheduled?, false) do
      state
    else
      linger = Map.get(state.conf, :command_batch_linger_ms, 0)
      Process.send_after(self(), :flush_commands, linger)
      Map.put(state, :batch_flush_scheduled?, true)
    end
  end

  # Reply to every queued caller with an error (used when the server stops
  # being leader with unflushed commands). Direct replies: the queue only
  # exists on call paths that `ensure_call_replied/3` already passed, and
  # `:stop` results cannot carry actions.

  @doc false
  def drain_batch_queue(state, reason) do
    q = Map.get(state, :cmd_batch_queue, :queue.new())

    for cmd <- :queue.to_list(q) do
      case cmd do
        {_, %{from: from}, _, _} when from != nil -> :gen_statem.reply(from, {:error, reason})
        _ -> :ok
      end
    end

    :ok
  end

  # State: follower (partial)
end
