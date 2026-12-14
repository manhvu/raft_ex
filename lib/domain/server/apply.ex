defmodule RaftEx.Domain.Server.Apply do
  @moduledoc """
  Committed-entry application extracted from Domain.Server.
  """

  require Logger

  alias RaftEx.Domain.Machine
  alias RaftEx.Domain.Server
  alias RaftEx.Infra.Observability.Counters
  alias RaftEx.Infra.Persistence.Log
  alias RaftEx.Domain.Server.{Accessors, Commit, Config, Effects}

  @doc false
  def apply_committed(apply_to, state), do: apply_committed_entries(apply_to, state, [])

  # Apply all log entries up to `apply_to` against the state machine.
  @doc false
  def apply_committed_entries(apply_to, state, effects) do
    do_apply_entries(apply_to, &apply_entry/2, %{}, effects, state)
  end

  defp do_apply_entries(
         apply_to,
         apply_fun,
         notifys0,
         effects0,
         %{
           last_applied: last_applied,
           leader_id: leader_id,
           cfg:
             %Config{
               id: id,
               machine_version: mac_ver,
               effective_machine_version: eff_mac_ver,
               effective_machine_module: mac_mod
             } = _cfg,
           machine_state: mac_state0,
           log: log0
         } = state0
       )
       when apply_to > last_applied and mac_ver >= eff_mac_ver do
    from = last_applied + 1
    {last_idx, _} = Log.last_index_term(log0)
    to = min(last_idx, apply_to)

    # Batch-level shared context (11.4): the machine version and the
    # leader check are identical for every entry in the batch, so compute
    # them once instead of re-deriving them per entry.
    shared = %{mac_ver: eff_mac_ver, leader?: is_nil(leader_id) or leader_id == id}
    fold_acc = {mac_mod, last_applied, state0, mac_state0, effects0, notifys0, nil, shared}

    {{_, applied_to, state, mac_state, effects, notifys, last_ts, _}, log} =
      Log.fold(from, to, apply_fun, fold_acc, log0)

    commit_latency =
      if last_ts, do: :erlang.system_time(:millisecond) - last_ts, else: 0

    final_effects = Effects.make_notify_effects(notifys, Enum.reverse(effects))

    # Publish per-batch apply progress (11.6): one gauge write per batch,
    # not per entry.
    case state do
      %{cfg: %{id: id}} ->
        Counters.set_gauge(id, :last_applied, applied_to)
        Counters.set_gauge(id, :commit_latency, commit_latency)

      _ ->
        :ok
    end

    state =
      Map.merge(state, %{
        last_applied: applied_to,
        log: log,
        commit_latency: commit_latency,
        machine_state: mac_state,
        entries_since_compact:
          Map.get(state, :entries_since_compact, 0) + max(applied_to - last_applied, 0)
      })

    # Automatic compaction check (14.1): entry, WAL-byte, and time
    # thresholds; deferred while a transfer is in flight (14.2). Times use
    # the monotonic clock, matching `last_auto_compact_ms`.
    {state, auto_effects} =
      Commit.maybe_auto_compact(state, System.monotonic_time(:millisecond))

    {state, final_effects ++ auto_effects}
  end

  defp do_apply_entries(_apply_to, _, notifys, effects, state) when is_list(effects) do
    {state, Effects.make_notify_effects(notifys, Enum.reverse(effects))}
  end

  # Guard: skip application when machine is being upgraded.
  defp apply_entry(
         _,
         {mod, la, %{cfg: %Config{machine_version: mv, effective_machine_version: em}} = state,
          mac_st, effects, notifys, last_ts, shared}
       )
       when mv < em,
       do: {mod, la, state, mac_st, effects, notifys, last_ts, shared}

  # User command.
  defp apply_entry(
         {idx, term, {:"$usr", cmd_meta, cmd, reply_mode}},
         {module, _la, state, mac_st, effects0, notifys0, last_ts, shared}
       ) do
    mac_ver = shared.mac_ver
    meta = build_command_meta(idx, term, mac_ver, reply_mode, cmd_meta)
    ts = Map.get(cmd_meta, :ts, last_ts)
    {next_mac_st, reply, mac_effs} = Machine.apply(module, meta, cmd, mac_st)

    machine_effects = Effects.append_machine_effects(mac_effs, effects0)

    # Only the leader owns the caller's reply alias. Followers applying the
    # same committed entry must not send a second reply to the client.
    # `leader?` is constant for the whole batch (computed once in
    # `do_apply_entries/5`), not re-derived per entry.
    {effects, notifys} =
      if shared.leader? do
        Effects.add_reply(cmd_meta, reply, reply_mode, machine_effects, notifys0)
      else
        {machine_effects, notifys0}
      end

    {module, idx, state, next_mac_st, effects, notifys, ts, shared}
  end

  # Cluster change.
  defp apply_entry(
         {idx, _term, {:"$ra_cluster_change", cmd_meta, new_cluster, reply_mode}},
         {mod, _, state0, mac_st, effects0, notifys0, last_ts, shared}
       ) do
    {effects, notifys} = Effects.add_reply(cmd_meta, :ok, reply_mode, effects0, notifys0)

    state =
      case state0 do
        %{cluster_index_term: {ci, ct}} when idx > ci and state0.current_term >= ct ->
          Logger.debug("#{state0.cfg.log_id}: applying cluster change at #{idx}")

          %{
            state0
            | cluster: new_cluster,
              membership: Accessors.get_membership(new_cluster, state0),
              cluster_change_permitted: true,
              cluster_index_term: {idx, state0.current_term}
          }

        _ ->
          %{
            state0
            | cluster: new_cluster,
              membership: Server.get_membership(new_cluster, state0),
              cluster_change_permitted: true
          }
      end

    {mod, idx, state, mac_st, effects, notifys, last_ts, shared}
  end

  # Noop / machine-version upgrade entry.
  defp apply_entry(
         {idx, term, {:noop, cmd_meta, next_mac_ver}},
         {cur_module, la,
          %{
            cfg:
              %Config{
                log_id: log_id,
                machine_version: mac_ver,
                machine: machine,
                machine_versions: mac_versions,
                effective_machine_version: old_mac_ver
              } = cfg0,
            current_term: ct
          } = state0, mac_st, effects, notifys, last_ts, shared}
       ) do
    cluster_change_perm = ct == term or state0.cluster_change_permitted

    cond do
      next_mac_ver > old_mac_ver and mac_ver >= next_mac_ver ->
        module = Machine.which_module(machine, next_mac_ver)

        cfg = %{
          cfg0
          | effective_machine_version: next_mac_ver,
            machine_versions: [{idx, next_mac_ver} | mac_versions],
            effective_machine_module: module,
            effective_handle_aux_fun: Machine.which_aux_fun(module)
        }

        state = %{state0 | cfg: cfg, cluster_change_permitted: cluster_change_perm}
        meta = build_command_meta(idx, term, mac_ver, nil, cmd_meta)

        apply_entry(
          {idx, term, {:"$usr", meta, {:machine_version, old_mac_ver, next_mac_ver}, :none}},
          {module, la, state, mac_st, effects, notifys, last_ts,
           %{shared | mac_ver: next_mac_ver}}
        )

      next_mac_ver > old_mac_ver ->
        Logger.debug("#{log_id}: unknown machine version #{next_mac_ver}")
        cfg = %{cfg0 | effective_machine_version: next_mac_ver}
        {cur_module, la, %{state0 | cfg: cfg}, mac_st, effects, notifys, last_ts, shared}

      true ->
        state = %{state0 | cluster_change_permitted: cluster_change_perm}
        {cur_module, idx, state, mac_st, effects, notifys, last_ts, shared}
    end
  end

  # Cluster delete.
  defp apply_entry(
         {idx, _, {:"$ra_cluster", cmd_meta, :delete, reply_type}},
         {module, _, state0, mac_st, effects0, notifys0, _last_ts, _shared}
       ) do
    {effects1, notifys} = Effects.add_reply(cmd_meta, :ok, reply_type, effects0, notifys0)
    eol_effects = Machine.state_enter(module, :eol, mac_st)
    not_effects = Effects.make_notify_effects(notifys, [])
    state = %{state0 | last_applied: idx, machine_state: mac_st}
    throw({:delete_and_terminate, state, eol_effects ++ not_effects ++ effects1})
  end

  # Unknown entry — just advance last_applied index.
  defp apply_entry({idx, _, _}, acc), do: put_elem(acc, 1, idx)

  # ---------------------------------------------------------------------------
  # Private — command meta construction
  # ---------------------------------------------------------------------------

  # Fast path for the common cast shape: skip the per-entry reduce when
  # there is nothing to merge (11.4).
  defp build_command_meta(idx, term, mac_ver, reply_mode, cmd_meta) when cmd_meta == %{} do
    %{index: idx, machine_version: mac_ver, term: term, reply_mode: reply_mode}
  end

  defp build_command_meta(idx, term, mac_ver, reply_mode, cmd_meta) do
    build_command_meta(idx, term, mac_ver, Map.put(cmd_meta, :reply_mode, reply_mode))
  end

  defp build_command_meta(idx, term, mac_ver, cmd_meta) do
    Enum.reduce(cmd_meta, %{index: idx, machine_version: mac_ver, term: term}, fn
      {:ts, v}, acc -> Map.put(acc, :system_time, v)
      {k, v}, acc -> Map.put(acc, k, v)
    end)
  end

  # ---------------------------------------------------------------------------
  # Private — log append (leader-side)
  # ---------------------------------------------------------------------------
end
