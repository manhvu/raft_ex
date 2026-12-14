defmodule RaftEx.Domain.Server.RpcHandler.AppendEntries do
  @moduledoc """
  AppendEntries RPC and reply handling (extracted from RpcHandler).
  """

  require Logger

  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.RpcHandler.TermAdoption
  alias RaftEx.Domain.Server.{Cluster, Config}
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Observability.Metrics
  alias RaftEx.Infra.Persistence.Log

  @doc """
  Handle an incoming AppendEntries RPC from the leader.

  Returns `{next_state, updated_state, effects}`.
  """
  @spec handle_append_entries_rpc(Types.AppendEntriesRpc.t(), map()) ::
          {atom(), map(), [term()]}
  def handle_append_entries_rpc(
        %Types.AppendEntriesRpc{
          term: leader_term,
          leader_id: leader_id,
          prev_log_index: prev_log_index,
          prev_log_term: prev_log_term,
          entries: entries,
          leader_commit: leader_commit
        },
        %{cfg: %Config{id: _id}, current_term: current_term, log: _log0} = state
      ) do
    cond do
      # Leader's term is behind ours - reject
      leader_term < current_term ->
        reply =
          build_append_entries_reply(current_term, false, state)

        effects = [{:send_rpc, leader_id, reply}]
        {:follower, state, effects}

      # Leader's term is ahead - update term and become follower
      leader_term > current_term ->
        state = TermAdoption.update_term(state, leader_term)

        handle_append_entries_after_term_update(
          leader_id,
          prev_log_index,
          prev_log_term,
          leader_commit,
          entries,
          state
        )

      # Same term - process normally
      leader_term == current_term ->
        handle_append_entries_after_term_update(
          leader_id,
          prev_log_index,
          prev_log_term,
          leader_commit,
          entries,
          state
        )
    end
  end

  defp handle_append_entries_after_term_update(
         leader_id,
         prev_log_index,
         prev_log_term,
         leader_commit,
         entries,
         %{log: _log0, cfg: %Config{id: _id}} = state
       ) do
    # Update leader info
    state = %{state | leader_id: leader_id}

    # Check log consistency
    {log_consistent, state} = check_log_consistency(prev_log_index, prev_log_term, state)

    if log_consistent do
      # Append new entries if any
      {log, append_effects} = append_entries(entries, state.log, state)
      state = %{state | log: log}

      if Enum.any?(append_effects, &match?({:append_failed, _}, &1)) do
        # Durability failure: keep the old log and reject so the leader
        # retries instead of believing the entries are stored.
        {next_index, state} = find_next_index(state)

        reply =
          build_append_entries_reply(
            state.current_term,
            false,
            state,
            nil,
            nil,
            next_index
          )

        {:follower, state, [{:send_rpc, leader_id, reply}]}
      else
        # Update commit index
        {state, commit_effects} = update_commit_index(leader_commit, state)

        # Build success reply
        {last_index, last_term} = Log.last_index_term(log)

        reply =
          build_append_entries_reply(
            state.current_term,
            true,
            state,
            last_index,
            last_term
          )

        effects =
          [{:send_rpc, leader_id, reply}, {:reset_election_timeout}] ++
            append_effects ++ commit_effects

        {:follower, state, effects}
      end
    else
      # Log inconsistency - reject
      {next_index, state} = find_next_index(state)

      reply =
        build_append_entries_reply(
          state.current_term,
          false,
          state,
          nil,
          nil,
          next_index
        )

      effects = [{:send_rpc, leader_id, reply}]
      {:follower, state, effects}
    end
  end

  @doc """
  Handle an AppendEntries reply from a follower.

  Returns `{updated_state, effects}`.
  """
  @spec handle_append_entries_reply(Types.AppendEntriesReply.t(), map()) :: {map(), [term()]}
  def handle_append_entries_reply(
        %Types.AppendEntriesReply{
          term: reply_term,
          success: true,
          next_index: next_index,
          last_index: last_index,
          last_term: _last_term
        },
        %{cfg: %Config{id: _id}, current_term: current_term, cluster: cluster0} = state
      ) do
    cond do
      # Reply term is ahead - step down
      reply_term > current_term ->
        state = TermAdoption.update_term(state, reply_term)
        effects = [{:become, :follower}]
        {state, effects}

      # Success - update peer state
      reply_term == current_term ->
        peer_id = state.rpc_from

        if is_nil(peer_id) or not is_map_key(cluster0, peer_id) do
          # Stale reply from an unknown or removed peer: acknowledge nothing
          # and, crucially, do not re-add it to the membership.
          {state, []}
        else
          now_ms = System.monotonic_time(:millisecond)

          Metrics.inc(:append_entries_acked)

          lag =
            case state do
              %{log: log} ->
                {li, _} = Log.last_index_term(log)
                max(li - last_index, 0)

              _ ->
                0
            end

          Metrics.set({:replication_lag, peer_id}, lag)

          peer0 = Map.get(cluster0, peer_id, %{})
          in_flight = Map.get(peer0, :in_flight, :queue.new())
          acked0 = Map.get(peer0, :acked_in_flight, MapSet.new())
          acked0 = if is_struct(acked0, MapSet), do: acked0, else: MapSet.new(acked0)

          # Track this acknowledgement; the set is pruned to the in-flight
          # window below so long-lived peers stay bounded (9.3).
          acked = MapSet.put(acked0, last_index)

          {match_index, new_in_flight, acked} =
            advance_match(Map.get(peer0, :match_index, 0), in_flight, acked, last_index)

          # Clamp the follower's hint: it may only confirm what the leader
          # actually holds, never reach past the leader's log (9.8).
          leader_next =
            case state do
              %{log: log} -> Log.next_index(log)
              _ -> match_index + 1
            end

          hinted =
            if is_integer(next_index) and next_index > 0 do
              min(max(next_index, match_index + 1), leader_next)
            else
              min(match_index + 1, leader_next)
            end

          cluster =
            Cluster.update_peer(
              peer_id,
              %{
                match_index: match_index,
                next_index: hinted,
                status: :normal,
                in_flight: new_in_flight,
                acked_in_flight: acked,
                last_ack: now_ms
              },
              cluster0
            )

          state = %{state | cluster: cluster}

          # Try to advance commit index
          {state, effects} = maybe_advance_commit_index(state)

          # An acknowledgement that still leaves the peer behind (or freed
          # pipeline capacity) schedules another replication pass so a
          # lagging follower catches up without waiting for client
          # traffic or the next tick (9.2).
          peer1 = Map.get(state.cluster, peer_id, %{})
          next_ni = Map.get(peer1, :next_index, hinted)

          effects =
            if next_ni < leader_next do
              effects ++ [{:next_event, :info, :pipeline_rpcs}]
            else
              effects
            end

          {state, effects}
        end

      # Reply term is behind - ignore
      reply_term < current_term ->
        {state, []}
    end
  end

  def handle_append_entries_reply(
        %Types.AppendEntriesReply{
          term: reply_term,
          success: false,
          next_index: next_index
        },
        %{current_term: current_term} = state
      ) do
    cond do
      # Reply term is ahead - step down
      reply_term > current_term ->
        state = TermAdoption.update_term(state, reply_term)
        effects = [{:become, :follower}]
        {state, effects}

      # Failure - decrement next_index and retry
      reply_term == current_term ->
        peer_id = state.rpc_from

        if is_nil(peer_id) or not is_map_key(state.cluster, peer_id) do
          # Stale reply from an unknown or removed peer: ignore it instead
          # of crashing on a missing peer or re-adding it to the cluster.
          {state, []}
        else
          now_ms = System.monotonic_time(:millisecond)

          # Backtracking hints only ever move next_index backward: clamp
          # the follower's hint to the current value and ignore hints at
          # or above it; with no usable hint, step back by one (9.8).
          current_ni = Map.get(state.cluster[peer_id], :next_index, 1)

          new_next_index =
            cond do
              is_integer(next_index) and next_index > 0 and next_index < current_ni ->
                next_index

              is_integer(next_index) and next_index > 0 ->
                current_ni

              true ->
                max(1, current_ni - 1)
            end

          cluster =
            Cluster.update_peer(
              peer_id,
              %{
                next_index: new_next_index,
                status: :normal,
                in_flight: :queue.new(),
                acked_in_flight: MapSet.new(),
                last_ack: now_ms
              },
              state.cluster
            )

          state = %{state | cluster: cluster}

          # Schedule retry
          {state, [{:send_append_entries, peer_id}]}
        end

      # Reply term is behind - ignore
      reply_term < current_term ->
        {state, []}
    end
  end

  defp check_log_consistency(prev_log_index, prev_log_term, %{log: log} = state) do
    # No previous log to check
    if prev_log_index == 0 do
      {true, state}
    else
      # Check if we have the entry at prev_log_index
      case Log.fetch_term(prev_log_index, log) do
        {^prev_log_term, _} ->
          {true, state}

        {nil, _} ->
          # Entry doesn't exist
          {false, state}

        {_, _} ->
          # Term mismatch
          {false, state}
      end
    end
  end

  defp append_entries([], _log, state), do: {state.log, []}

  defp append_entries(entries, log, _state) do
    case first_missing_or_mismatched(entries, log) do
      nil ->
        # Every entry is already present with the same term.
        {log, []}

      {idx, _, _} ->
        # Everything from the first conflict onward is replaced atomically:
        # retain the prefix and append the surviving suffix in one
        # temp-write/rename step, so a crash cannot lose durable entries.
        entries_to_write = Enum.drop_while(entries, fn {i, _, _} -> i < idx end)

        case Log.replace_from(idx, entries_to_write, log) do
          {:ok, new_log} ->
            effects = [{:ra_log_event, {:written, entries_to_write}}]
            {new_log, effects}

          {:error, reason} ->
            Logger.error("Failed to write log entries: #{inspect(reason)}")
            {log, [{:append_failed, reason}]}
        end
    end
  end

  defp first_missing_or_mismatched(entries, log) do
    Enum.find(entries, fn {idx, term, _cmd} ->
      case Log.fetch_term(idx, log) do
        {^term, _} -> false
        _ -> true
      end
    end)
  end

  defp update_commit_index(leader_commit, %{log: log, commit_index: commit_index} = state) do
    if leader_commit > commit_index do
      {last_index, _} = Log.last_index_term(log)
      new_commit_index = min(leader_commit, last_index)

      state = %{state | commit_index: new_commit_index}
      effects = [{:apply_committed, new_commit_index}]

      {state, effects}
    else
      {state, []}
    end
  end

  defp maybe_advance_commit_index(%{cluster: cluster, cfg: %Config{id: id}, log: log} = state) do
    # Collect match indexes from voters
    {last_index, _} = Log.last_index_term(log)

    match_indexes =
      Cluster.voter_match_indexes(id, cluster, last_index)

    # Find the highest index replicated on a majority
    new_commit_index = Cluster.agreed_commit(match_indexes)

    # Both commit paths share one helper: only a current-term entry may
    # commit, and the index never moves backwards (9.7).
    case Server.advance_commit_index(state, new_commit_index) do
      {true, state} ->
        # The commit rides on the next AppendEntries/heartbeat instead of a
        # dedicated broadcast round (9.6); local application is immediate.
        effects = [
          {:apply_committed, new_commit_index},
          {:next_event, :info, :pipeline_rpcs}
        ]

        {state, effects}

      {false, state} ->
        {state, []}
    end
  end

  defp find_next_index(%{log: log} = state) do
    {last_index, _} = Log.last_index_term(log)
    next_index = last_index + 1
    {next_index, state}
  end

  # Advance `match_index` on a successful acknowledgement. A success reply
  # for `last_index` confirms the follower's log matches the leader's
  # through that index (log matching property), so match jumps there
  # directly instead of walking a contiguous prefix one range at a time.
  # Confirmed ranges leave the in-flight window and the ack set is pruned
  # to the remainder, keeping both bounded no matter how acks interleave
  # with resends and failure backtracks (9.3). Runs in amortized O(1) per
  # acknowledgement: each queued range is dropped at most once.
  defp advance_match(match_index, in_flight, acked, last_index) do
    list =
      if :queue.is_queue(in_flight) do
        :queue.to_list(in_flight)
      else
        in_flight
      end

    m = max(match_index, last_index)
    rest = Enum.reject(list, fn {_p, l} -> l <= m end)
    pruned = MapSet.filter(acked, &(&1 > m))
    {m, :queue.from_list(rest), pruned}
  end

  @doc false
  def build_append_entries_reply(
        term,
        success,
        state,
        last_index \\ nil,
        last_term \\ nil,
        next_index \\ nil
      ) do
    {li, lt} =
      if last_index && last_term do
        {last_index, last_term}
      else
        Log.last_index_term(state.log)
      end

    %Types.AppendEntriesReply{
      term: term,
      success: success,
      next_index: next_index || li + 1,
      last_index: li,
      last_term: lt
    }
  end
end
