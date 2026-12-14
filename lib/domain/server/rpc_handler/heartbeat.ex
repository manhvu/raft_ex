defmodule RaftEx.Domain.Server.RpcHandler.Heartbeat do
  @moduledoc """
  Heartbeat RPC and reply handling (extracted from RpcHandler).
  """

  alias RaftEx.Domain.Server.Cluster
  alias RaftEx.Domain.Server.RpcHandler.TermAdoption
  alias RaftEx.Domain.Types

  @doc """
  Handle an incoming Heartbeat RPC from the leader.

  Returns `{updated_state, effects}`.
  """
  @spec handle_heartbeat_rpc(Types.HeartbeatRpc.t(), map()) :: {map(), [term()]}
  def handle_heartbeat_rpc(
        %Types.HeartbeatRpc{
          term: leader_term,
          leader_id: leader_id,
          query_index: query_index,
          commit_index: commit_index
        },
        %{current_term: current_term} = state
      ) do
    cond do
      leader_term < current_term ->
        reply = %Types.HeartbeatReply{
          query_index: 0,
          term: current_term
        }

        effects = [{:send_rpc, leader_id, reply}]
        {state, effects}

      leader_term > current_term ->
        old_commit = Map.get(state, :commit_index, 0)
        new_commit = max(old_commit, commit_index || 0)

        state =
          state
          |> TermAdoption.adopt_term(leader_term)
          |> Map.put(:leader_id, leader_id)
          |> Map.put(:commit_index, new_commit)

        reply = %Types.HeartbeatReply{
          query_index: query_index,
          term: leader_term
        }

        apply_effects =
          if new_commit > old_commit, do: [{:apply_committed, new_commit}], else: []

        {state, [{:send_rpc, leader_id, reply}, {:reset_election_timeout} | apply_effects]}

      leader_term == current_term ->
        old_commit = Map.get(state, :commit_index, 0)
        new_commit = max(old_commit, commit_index || 0)

        state =
          state
          |> TermAdoption.observe_term(leader_term)
          |> Map.put(:leader_id, leader_id)
          |> Map.put(:commit_index, new_commit)

        reply = %Types.HeartbeatReply{
          query_index: query_index,
          term: leader_term
        }

        apply_effects =
          if new_commit > old_commit, do: [{:apply_committed, new_commit}], else: []

        {state, [{:send_rpc, leader_id, reply}, {:reset_election_timeout} | apply_effects]}
    end
  end

  @doc """
  Handle a Heartbeat reply from a follower.

  Returns `{updated_state, effects}`.
  """
  @spec handle_heartbeat_reply(Types.HeartbeatReply.t(), map()) :: {map(), [term()]}
  def handle_heartbeat_reply(
        %Types.HeartbeatReply{
          term: reply_term,
          query_index: query_index
        },
        %{current_term: current_term, cluster: cluster0} = state
      ) do
    cond do
      reply_term > current_term ->
        state = TermAdoption.update_term(state, reply_term)
        {state, [{:become, :follower}]}

      reply_term == current_term ->
        peer_id = state.rpc_from

        if is_nil(peer_id) or not is_map_key(cluster0, peer_id) do
          # Stale reply from an unknown or removed peer: ignore it instead
          # of re-adding the peer to the membership.
          {state, []}
        else
          now_ms = System.monotonic_time(:millisecond)

          cluster =
            Cluster.update_peer(
              peer_id,
              %{
                query_index: query_index,
                last_ack: now_ms
              },
              cluster0
            )

          {Map.put(state, :cluster, cluster), []}
        end

      reply_term < current_term ->
        {state, []}
    end
  end
end
