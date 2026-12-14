defmodule RaftEx.Domain.Server.RpcHandler do
  @moduledoc """
  RPC handler facade. Per-family implementations live in
  `RaftEx.Domain.Server.RpcHandler.AppendEntries`, `.Snapshot`,
  `.Heartbeat`, and `.TermAdoption`; this module delegates to them and
  retains the shared AppendEntries reply builder.
  """

  alias RaftEx.Domain.Server.RpcHandler.{AppendEntries, Heartbeat, Snapshot, TermAdoption}

  defdelegate handle_append_entries_rpc(rpc, state), to: AppendEntries

  defdelegate handle_append_entries_reply(reply, state), to: AppendEntries

  defdelegate handle_install_snapshot_rpc(rpc, state), to: Snapshot

  defdelegate handle_install_snapshot_reply(reply, state), to: Snapshot

  defdelegate handle_heartbeat_rpc(rpc, state), to: Heartbeat

  defdelegate handle_heartbeat_reply(reply, state), to: Heartbeat

  @spec adopt_term(map(), non_neg_integer()) :: map()
  defdelegate adopt_term(state, new_term), to: TermAdoption

  @spec observe_term(map(), non_neg_integer()) :: map()
  defdelegate observe_term(state, term), to: TermAdoption

  @doc false
  defdelegate build_append_entries_reply(
                term,
                success,
                state,
                last_index \\ nil,
                last_term \\ nil,
                next_index \\ nil
              ),
              to: AppendEntries
end
