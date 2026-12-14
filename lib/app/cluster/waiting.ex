defmodule RaftEx.App.Cluster.Waiting do
  @moduledoc """
  Join/membership/leader waiting extracted from App.Cluster.
  All polling goes through RaftEx.App.WaitUntil (deadline-based).
  """

  require Logger

  alias RaftEx.App.WaitUntil
  alias RaftEx.Error
  alias RaftEx.Leaderboard

  @doc false
  def trigger_local_election([], _timeout), do: :ok

  @doc false
  def trigger_local_election([sid | _], timeout) do
    # Best-effort election trigger (see do_join/6): failures are
    # logged/counted by stage and never block the join.
    _ = Error.attempt_best_effort(:rpc, fn -> RaftEx.trigger_election(sid, timeout) end)
    :ok
  end

  @doc false
  def server_reachable?(server_id) do
    case RaftEx.ping(server_id, 2_000) do
      {:pong, _} ->
        true

      # The node is up but nobody has started the seed server yet. That is the
      # normal case when joining a brand-new single-node cluster, so let the
      # join proceed and start the local servers below.
      {:error, :noproc} ->
        true

      {:error, {:transport_call, :noproc}} ->
        true

      other ->
        Logger.warning("RaftEx.App.Cluster: seed ping #{inspect(server_id)} -> #{inspect(other)}")
        false
    end
  end

  @doc false
  def wait_for_membership(_seed_leader, [], _timeout), do: :ok

  @doc false
  def wait_for_membership(seed_leader, local_servers, timeout) do
    result =
      WaitUntil.wait_until(max(timeout, 0), 50, fn ->
        case RaftEx.members(seed_leader, 2_000) do
          {:ok, members, _leader} when is_list(members) ->
            if Enum.all?(local_servers, &(&1 in members)) do
              {:ok, :ok}
            else
              {:retry, members}
            end

          _ ->
            {:retry, :members_unavailable}
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, {:cluster_wait, {:timeout, members}}} when is_list(members) ->
        {:error, {:membership_not_confirmed, local_servers -- members}}

      {:error, _} ->
        {:error, {:membership_not_confirmed, local_servers}}
    end
  end

  @doc false
  def add_local_members(seed_leader, local_servers, timeout) do
    deadline = System.monotonic_time(:millisecond) + timeout
    retry_add_local_members(seed_leader, local_servers, deadline)
  end

  @doc false
  def retry_add_local_members(_seed_leader, [], _deadline), do: :ok

  @doc false
  def retry_add_local_members(seed_leader, pending, deadline) do
    now = System.monotonic_time(:millisecond)
    budget = max(deadline - now, 0)

    {retryable, failed} =
      pending
      |> Enum.map(fn sid -> {sid, try_add_member(seed_leader, sid, budget)} end)
      |> Enum.split_with(fn
        {_sid, {:transient, _}} -> true
        _ -> false
      end)

    permanent_errors =
      for {_sid, {:error, reason}} <- failed, do: reason

    if permanent_errors != [] do
      {:error, {:add_member_failed, permanent_errors}}
    else
      case retryable do
        [] ->
          :ok

        _ when budget <= 0 ->
          errors = Enum.map(retryable, fn {_sid, {:transient, reason}} -> reason end)
          {:error, {:add_member_failed, errors}}

        _ ->
          WaitUntil.delay(min(200, budget))

          retry_add_local_members(
            seed_leader,
            Enum.map(retryable, fn {sid, _} -> sid end),
            deadline
          )
      end
    end
  end

  @doc false
  def try_add_member(_seed_leader, _sid, budget) when budget <= 0, do: {:transient, :timeout}

  @doc false
  def try_add_member(seed_leader, sid, budget) do
    # RaftEx.add_member/3 stages membership failures as
    # {:error, {:membership, reason}}; unwrap so classification below
    # matches the reasons callers actually see.
    case RaftEx.add_member(seed_leader, sid, budget) do
      {:ok, _, leader} ->
        Logger.info(
          "RaftEx.App.Cluster: joined cluster as #{inspect(sid)}, leader: #{inspect(leader)}"
        )

        :ok

      {:error, reason} ->
        case unwrap_membership_reason(reason) do
          :already_member ->
            :ok

          inner when inner in [:no_leader, :timeout, :unsupported] ->
            {:transient, inner}

          inner ->
            Logger.warning("RaftEx.App.Cluster: failed to add #{inspect(sid)}: #{inspect(inner)}")

            {:error, inner}
        end

      {:timeout, _} ->
        {:transient, :timeout}
    end
  end

  defp unwrap_membership_reason({:membership, inner}), do: unwrap_membership_reason(inner)
  defp unwrap_membership_reason(reason), do: reason

  @doc false
  def wait_for_servers(all_server_ids, timeout) do
    missing_ids = fn ->
      Enum.reject(all_server_ids, fn id ->
        case RaftEx.ping(id, 1_000) do
          {:pong, _} -> true
          _ -> false
        end
      end)
    end

    case WaitUntil.wait_until(max(timeout, 0), 200, fn ->
           case missing_ids.() do
             [] -> {:ok, :ok}
             missing -> {:retry, missing}
           end
         end) do
      {:ok, :ok} ->
        :ok

      {:error, {:cluster_wait, {:timeout, missing}}} ->
        {:error, {:servers_not_ready, missing}}

      {:error, _} ->
        {:error, {:servers_not_ready, missing_ids.()}}
    end
  end

  @doc false
  def wait_for_leader(cluster_name, timeout, all_server_ids) do
    seed_id = List.first(all_server_ids)

    # Preserves the historical best-effort semantics: timing out still
    # returns :ok (callers may proceed), but the wait is deadline-based
    # and returns as soon as a leader is visible.
    _ =
      WaitUntil.wait_until(max(timeout, 0), 25, fn ->
        case RaftEx.members(seed_id, 2_000) do
          {:ok, _members, leader} when not is_nil(leader) ->
            Leaderboard.record(cluster_name, leader, all_server_ids)
            {:ok, :ok}

          _ ->
            {:retry, :no_leader_yet}
        end
      end)

    :ok
  end

  @doc false
  def retry_find_leader(members, attempts) do
    case WaitUntil.wait_attempts(attempts, 200, fn ->
           case find_leader_in_members(members) do
             nil -> {:retry, nil}
             leader -> {:ok, leader}
           end
         end) do
      {:ok, leader} -> {:ok, leader}
      {:error, _} -> {:error, :no_leader_found}
    end
  end

  @doc false
  def find_leader_in_members(members) do
    Enum.find_value(members, fn member ->
      case RaftEx.members(member, 2_000) do
        {:ok, _, leader} -> leader
        _ -> nil
      end
    end)
  end
end
