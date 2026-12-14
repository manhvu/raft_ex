defmodule RaftEx.App.ServerRuntime.SenderResolution do
  @moduledoc """
  Transport envelope peeling and sender resolution extracted from ServerRuntime.
  """

  @doc false
  def peel_envelope({:rpc, sender, msg})
      when is_tuple(sender) and tuple_size(sender) == 2,
      do: {sender, peel_envelope_payload(msg)}

  @doc false
  def peel_envelope({:rpc, msg}), do: {nil, peel_envelope_payload(msg)}
  @doc false
  def peel_envelope({:gen_cast, msg}), do: peel_envelope(msg)
  @doc false
  def peel_envelope(msg), do: {nil, msg}

  @doc false
  def peel_envelope_payload({:gen_cast, msg}), do: peel_envelope_payload(msg)
  @doc false
  def peel_envelope_payload(msg), do: msg

  @doc false
  def unwrap_from({from, msg}) when is_pid(from) do
    {sender, inner} = peel_envelope(msg)
    {sender || from, inner}
  end

  @doc false
  def unwrap_from(msg) do
    peel_envelope(msg)
  end

  # Resolve a sender reference to a server id: envelope ids pass through,
  # pids go through the local cache (falling back to a lookup), and anything
  # else falls back to the RPC payload's own leader/candidate id (10.4).
  # Returns `nil` when the sender cannot be identified at all.
  @doc false
  def resolve_sender(sender, inner_msg) do
    case sender do
      {name, node} when is_atom(name) and is_atom(node) -> sender
      pid when is_pid(pid) -> pid_to_server_id(pid)
      _ -> nil
    end || sender_id_from_payload(inner_msg)
  end

  @doc false
  def sender_id_from_payload(%{leader_id: {name, node}})
      when is_atom(name) and is_atom(node),
      do: {name, node}

  @doc false
  def sender_id_from_payload(%{candidate_id: {name, node}})
      when is_atom(name) and is_atom(node),
      do: {name, node}

  @doc false
  def sender_id_from_payload(_), do: nil

  @doc false
  def pid_to_server_id(pid) do
    pid_node = node(pid)

    case pid_cache_lookup(pid) do
      nil -> pid_to_server_id_uncached(pid, pid_node)
      id -> id
    end
  end

  # Local pid → server-id cache (10.4): registered names are stable per
  # server, so a cached mapping stays valid for the process lifetime.
  # Best-effort cache: a missing table is a cache miss, not a failure —
  # the caller falls back to pid_to_server_id_uncached/2.
  @doc false
  def pid_cache_lookup(pid) do
    case :ets.lookup(:ra_pid_to_server_id, pid) do
      [{_, id}] -> id
      [] -> nil
    end
  rescue
    _ -> nil
  catch
    _, _ -> nil
  end

  @doc false
  def pid_cache_store(pid, {name, node} = id)
      when is_atom(name) and is_atom(node) do
    try do
      :ets.insert(:ra_pid_to_server_id, {pid, id})
    rescue
      _ ->
        # Best-effort cache write: the resolved id is still returned.
        :ok
    catch
      _, _ -> :ok
    end

    id
  end

  @doc false
  def pid_cache_store(_pid, _), do: nil

  @doc false
  def pid_to_server_id_uncached(pid, pid_node) do
    info =
      if pid_node == node() do
        Process.info(pid, :registered_name)
      else
        try do
          :erpc.call(pid_node, Process, :info, [pid, :registered_name], 2_000)
        catch
          _, _ ->
            # Best-effort sender resolution: nil means "unresolved
            # sender", which callers already handle.
            nil
        end
      end

    case info do
      {:registered_name, name} when is_atom(name) -> pid_cache_store(pid, {name, pid_node})
      [{:registered_name, name}] when is_atom(name) -> pid_cache_store(pid, {name, pid_node})
      _ -> nil
    end
  end
end
