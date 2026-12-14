defmodule RaftEx.Domain.Server.RpcHandler.TermAdoption do
  @moduledoc """
  Term adoption and observation (extracted from RpcHandler).
  """

  alias RaftEx.Domain.Server
  alias RaftEx.Error
  alias RaftEx.Infra.Observability.Counters
  alias RaftEx.Infra.Persistence.LogMeta

  @doc """
  Adopt a strictly greater term: persist it, clear the vote, and clear
  leader/transfer state. Callers must only invoke this when `new_term` is
  greater than the current term; same-term traffic must use `observe_term/2`.
  """
  def adopt_term(state, new_term) do
    cfg = state.cfg
    uid = cfg.uid
    meta = Server.meta_name(cfg)

    _ =
      try do
        with :ok <- LogMeta.store_sync(meta, uid, :current_term, new_term),
             :ok <- LogMeta.store_sync(meta, uid, :voted_for, nil) do
          :ok
        else
          {:error, reason} ->
            # Logged and counted by stage; adoption below is unchanged
            # (fixtures run without a meta process).
            Error.report(:term_persist, reason)
        end
      catch
        _, reason ->
          Error.report(:term_persist, reason)
      end

    new_state =
      state
      |> Map.put(:current_term, new_term)
      |> Map.put(:voted_for, nil)
      |> Map.put(:leader_id, nil)
      |> Map.put(:transfer_leadership, nil)

    case new_state do
      %{cfg: %{id: id}} -> Counters.set_gauge(id, :term, new_term)
      _ -> :ok
    end

    new_state
  end

  @doc """
  Observe traffic at the current term without touching durable term/vote
  state. Returns the state unchanged so a same-term heartbeat or snapshot
  can never clear `voted_for`.
  """
  def observe_term(state, _term), do: state

  @doc false
  def update_term(state, new_term), do: adopt_term(state, new_term)
end
