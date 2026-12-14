defmodule RaftEx.App.ServerRuntime.Effects do
  @moduledoc """
  Effect execution extracted from ServerRuntime.
  """

  alias RaftEx.App.ServerRuntime.SnapshotSend
  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.Cluster
  alias RaftEx.Infra.Network.Transport
  alias RaftEx.Infra.Persistence.{LogMeta, LogSnapshot}
  alias RaftEx.Infra.Process.Worker

  @default_election_mult 5

  @doc false
  def set_election_timeout(%{conf: conf} = state, actions) do
    action = election_timeout_action(:short, conf)
    {%{state | election_timeout_set: true}, [action | actions]}
  end

  @doc false
  def handle_effects(raft_state, effects, evt_type, state, actions \\ []) do
    Enum.reduce(effects, {state, actions}, fn
      effs, {s, a} when is_list(effs) ->
        handle_effects(raft_state, effs, evt_type, s, a)

      eff, {s, a} ->
        handle_effect(raft_state, eff, evt_type, s, a)
    end)
    |> then(fn {s, a} -> {s, Enum.reverse(a)} end)
  end

  @doc false
  def handle_effect(_, {:next_event, evt}, evt_type, state, actions) do
    {state, [{:next_event, evt_type, evt} | actions]}
  end

  def handle_effect(_, {:next_event, _, _} = next, _, state, actions) do
    {state, [next | actions]}
  end

  # Replies are sent synchronously (a plain `:gen_statem.reply/2`) so they
  # are delivered even on paths that cannot return gen_statem actions (such
  # as `{:stop, ...}`). Each send records a `{:replied, from}` marker so
  # `ensure_call_replied/3` can tell a replied call from a dropped one; the
  # markers are stripped before anything is returned to `gen_statem`.
  def handle_effect(:leader, {:reply, from, reply}, _, state, actions) do
    :gen_statem.reply(from, reply)
    {state, [{:replied, from} | actions]}
  end

  def handle_effect(_, {:reply, reply}, {:call, from}, state, actions) do
    :gen_statem.reply(from, reply)
    {state, [{:replied, from} | actions]}
  end

  # Replies routed to a non-default replier (`reply_from: :local` or
  # `{:member, id}`): answer the waiting caller and identify who replied.
  # The effect carries the same single-wrapped payload as a plain reply;
  # unwrap it once so the caller sees exactly one `wrap_reply` layer.
  def handle_effect(_, {:reply, from, {:wrap_reply, reply}, replier}, _, state, actions) do
    :gen_statem.reply(from, {:wrap_reply, reply, replier})
    {state, [{:replied, from} | actions]}
  end

  def handle_effect(_, {:reply, from, {:wrap_reply, _} = wrapped}, _, state, actions) do
    :gen_statem.reply(from, wrapped)
    {state, [{:replied, from} | actions]}
  end

  def handle_effect(_, {:reply, from, reply}, _, state, actions) do
    :gen_statem.reply(from, {:wrap_reply, reply})
    {state, [{:replied, from} | actions]}
  end

  # Pipeline notifications: exactly one message per correlation id.
  def handle_effect(_, {:notify, notifys}, _, state, actions) when is_map(notifys) do
    Enum.each(notifys, fn {pid, corrs} ->
      Enum.each(List.wrap(corrs), fn {corr, reply} ->
        send(pid, {:pipeline_notify, corr, reply})
      end)
    end)

    {state, actions}
  end

  def handle_effect(_, {:aux, cmd}, evt_type, %{server_state: ss0} = state0, actions0) do
    {_, ss, effects} = Server.handle_aux(:follower, :cast, cmd, ss0)
    {state, actions} = handle_effects(:follower, effects, evt_type, %{state0 | server_state: ss})
    {state, actions0 ++ actions}
  end

  def handle_effect(_, :garbage_collection, _, state, actions) do
    :erlang.garbage_collect()
    {state, actions}
  end

  def handle_effect(
        :leader,
        {:release_cursor, idx, mac_state},
        evt_type,
        %{server_state: ss0} = state0,
        actions0
      ) do
    {ss, effects} = Server.update_release_cursor(idx, mac_state, %{}, ss0)
    handle_effects(:leader, effects, evt_type, %{state0 | server_state: ss}, actions0)
  end

  def handle_effect(
        _,
        {:bg_work, fun_or_mfa, err_fun},
        _,
        %{conf: %{worker_pid: wp}} = state,
        actions
      ) do
    if wp, do: Worker.queue_work(wp, fun_or_mfa, err_fun)
    {state, actions}
  end

  def handle_effect(
        :leader,
        {:send_snapshot, peer_id, {snap_state, leader_id, term}},
        _evt_type,
        state0,
        actions
      ) do
    sends = Map.get(state0, :snapshot_sends, %{})

    case Map.fetch(sends, peer_id) do
      {:ok, send_state} ->
        SnapshotSend.send_next_snapshot_chunk(
          peer_id,
          send_state,
          state0,
          actions
        )

      :error ->
        snap_dir = SnapshotSend.snapshot_dir(state0)

        case LogSnapshot.begin_read(snap_dir, %{
               can_accept_full_file: false
             }) do
          {:ok, meta, read_state} ->
            send_state = %{
              meta: meta,
              read_state: read_state,
              offset: 0,
              snap_state: snap_state,
              leader_id: leader_id,
              term: term
            }

            state =
              state0
              |> Map.put(:snapshot_sends, Map.put(sends, peer_id, send_state))

            state =
              SnapshotSend.update_peer_status(
                state,
                peer_id,
                {:sending_snapshot, self(), 0}
              )

            {state, actions} =
              SnapshotSend.send_next_snapshot_chunk(
                peer_id,
                send_state,
                state,
                actions
              )

            {state,
             [
               SnapshotSend.snapshot_send_timeout(state, peer_id)
               | actions
             ]}

          _err ->
            {state0, actions}
        end
    end
  end

  def handle_effect(:leader, {:clear_snapshot_send, peer_id}, _, state0, actions) do
    sends = Map.delete(Map.get(state0, :snapshot_sends, %{}), peer_id)
    state = Map.put(state0, :snapshot_sends, sends)
    state = SnapshotSend.update_peer_status(state, peer_id, :normal)
    {state, actions}
  end

  def handle_effect(
        _s,
        {:send_rpc, peer_id, rpc},
        _evt_type,
        %{election_context: %{state: election_state}} = state,
        actions
      )
      when election_state in [:pre_vote, :candidate] do
    # Track peer for election reply correlation
    send_rpc_with_tracking(peer_id, rpc, state)
    {state, actions}
  end

  # AppendEntries sends are optimistic: the peer's next_index advances when
  # the RPC is built. If the send itself fails (partitioned or not-yet-up
  # peer), roll the peer back to the RPC's prev index so the next tick or
  # ack-triggered pass retries from a valid position instead of stranding
  # the peer ahead with nothing in flight.
  def handle_effect(
        _,
        {:send_rpc, to, %RaftEx.Domain.Types.AppendEntriesRpc{prev_log_index: prev} = rpc},
        _,
        state,
        actions
      ) do
    case send_rpc(to, rpc, state) do
      :ok ->
        {state, actions}

      {:error, _} ->
        {rollback_peer_next_index(state, to, prev), actions}
    end
  end

  def handle_effect(_, {:send_rpc, to, rpc}, _, state, actions) do
    send_rpc(to, rpc, state)
    {state, actions}
  end

  def handle_effect(
        raft_state,
        {:apply_committed, idx},
        evt_type,
        %{server_state: ss0} = state,
        actions
      ) do
    {ss, effects} = Server.apply_committed(idx, ss0)

    # Checkpoint the applied index immediately: a client may observe the
    # state machine change in the same tick the server is stopped, leaving no
    # subsequent message to trigger the lazy persistence in handle_leader.
    ss = Server.persist_last_applied(ss)

    handle_effects(raft_state, effects, evt_type, %{state | server_state: ss}, actions)
  end

  def handle_effect(_, {:broadcast_commit, idx}, _, %{server_state: ss} = state, actions) do
    leader = ss.cfg.id

    for peer <- Map.keys(ss.cluster) -- [leader] do
      send_rpc(
        peer,
        %RaftEx.Domain.Types.HeartbeatRpc{
          leader_id: leader,
          term: ss.current_term,
          query_index: 0,
          commit_index: idx
        },
        state
      )
    end

    {state, actions}
  end

  def handle_effect(_, {:store_meta, key, value}, _, %{server_state: ss} = state, actions) do
    meta_name = Server.system_config(ss) |> meta_name_from_sc()
    uid = Server.uid(ss)

    result =
      try do
        LogMeta.store_sync(meta_name, uid, key, value)
      catch
        _, reason -> {:error, reason}
      end

    # LogMeta.store_sync already logs/counts meta_store failures; the
    # staged result is consciously discarded here because this effect is
    # fire-and-forget persistence of non-critical meta fields.
    _ = result

    {state, actions}
  end

  def handle_effect(_, {:update_term, term}, _, %{server_state: ss} = state, actions) do
    meta_name =
      case ss do
        %{cfg: %{system_config: sc}} -> meta_name_from_sc(sc)
        _ -> nil
      end

    uid =
      case ss do
        %{cfg: %{uid: u}} when is_binary(u) -> u
        _ -> nil
      end

    if is_atom(meta_name) and is_binary(uid) do
      # store_sync logs/counts meta_store failures itself; results are
      # consciously discarded (in-memory term adoption proceeds, as in
      # RpcHandler.adopt_term/2).
      _ = LogMeta.store_sync(meta_name, uid, :current_term, term)
      _ = LogMeta.store_sync(meta_name, uid, :voted_for, nil)
    end

    new_ss =
      ss
      |> Map.put(:current_term, term)
      |> Map.put(:voted_for, nil)
      |> Map.put(:leader_id, nil)
      |> Map.put(:transfer_leadership, nil)

    {%{state | server_state: new_ss}, actions}
  end

  def handle_effect(_, {:become, role}, _, state, actions)
      when role in [:follower, :candidate, :leader, :pre_vote] do
    {Map.put(state, :pending_become, role), actions}
  end

  def handle_effect(_, {:reset_election_timeout}, _, state, actions) do
    set_election_timeout(state, actions)
  end

  def handle_effect(_, {:transfer_leadership_timeout, _target}, _, state, actions) do
    {state, [{:state_timeout, 1_000, :clear_transfer_leadership} | actions]}
  end

  def handle_effect(_, _, _, state, actions), do: {state, actions}

  # Roll a peer's next_index back to a confirmed-sent position after a
  # failed AppendEntries send, so the next tick or ack-triggered pass
  # retries from valid state instead of stranding the peer.
  @doc false
  def rollback_peer_next_index(%{server_state: ss} = state, peer_id, prev_idx) do
    if is_map(ss.cluster) and Map.has_key?(ss.cluster, peer_id) do
      peer = Map.get(ss.cluster, peer_id)
      current_ni = Map.get(peer, :next_index, prev_idx + 1)
      ni = min(current_ni, prev_idx + 1)

      in_flight =
        case Map.get(peer, :in_flight, :queue.new()) do
          q when is_tuple(q) ->
            :queue.filter(fn {p, _l} -> p <= prev_idx end, q)

          list when is_list(list) ->
            :queue.from_list(Enum.filter(list, fn {p, _l} -> p <= prev_idx end))

          _ ->
            :queue.new()
        end

      new_ss = %{
        ss
        | cluster:
            Cluster.update_peer(
              peer_id,
              %{next_index: max(ni, 1), in_flight: in_flight},
              ss.cluster
            )
      }

      %{state | server_state: new_ss}
    else
      state
    end
  end

  @doc false
  def meta_name_from_sc(%{names: %{log_meta: name}}), do: name
  def meta_name_from_sc(sc), do: Server.meta_name(sc)

  @doc false
  def send_rpc({name, node} = to, msg, state) do
    sender = Server.id(state.server_state)

    if node == node() do
      case Process.whereis(name) do
        nil -> :ok
        pid -> :gen_statem.cast(pid, {self(), {:rpc, sender, msg}})
      end
    else
      Transport.send_rpc(to, msg, sender: sender)
    end
  end

  @doc false
  def send_rpc_with_tracking(peer_id, rpc, state) do
    {name, node} = peer_id
    sender = Server.id(state.server_state)

    if node == node() do
      case Process.whereis(name) do
        nil ->
          :ok

        pid ->
          # Track this peer for reply correlation
          Process.put({:election_peer, pid}, peer_id)
          :gen_statem.cast(pid, {self(), {:rpc, sender, rpc}})
      end
    else
      Transport.send_rpc(peer_id, rpc, sender: sender)
    end
  end

  defp election_timeout_action(:short, conf) do
    bt = Map.get(conf, :broadcast_time, 100)
    min_t = Map.get(conf, :election_timeout_min, bt)
    max_t = Map.get(conf, :election_timeout_max, bt * @default_election_mult)

    lo = min(min_t, max_t)
    hi = max(min_t, max_t)
    t = lo + :rand.uniform(max(hi - lo, 1))
    {:state_timeout, t, :election_timeout}
  end
end
