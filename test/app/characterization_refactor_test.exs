defmodule RaftEx.App.CharacterizationRefactorTest do
  @moduledoc """
  Characterization tests pinning `App.ServerRuntime` callback behaviour
  before the runtime split (task 2.2). Pure callback invocations only —
  no processes are started.
  """
  use ExUnit.Case, async: true

  alias RaftEx.App.ServerRuntime

  @leader {:leader1, node()}

  defp state(server_state \\ %{}) do
    %{
      conf: %{name: :char_runtime_test},
      server_state:
        Map.merge(%{persisted_last_applied: 0, last_applied: 0, leader_id: nil}, server_state),
      election_timeout_set: false
    }
  end

  describe "ping replies per role" do
    test "follower, candidate and pre_vote pong with their role" do
      s = state()

      assert {:keep_state, ^s, [{:reply, {:from, 1}, {:pong, :follower}}]} =
               ServerRuntime.follower({:call, {:from, 1}}, :ping, s)

      assert {:keep_state, ^s, [{:reply, {:from, 2}, {:pong, :candidate}}]} =
               ServerRuntime.candidate({:call, {:from, 2}}, :ping, s)

      assert {:keep_state, ^s, [{:reply, {:from, 3}, {:pong, :pre_vote}}]} =
               ServerRuntime.pre_vote({:call, {:from, 3}}, :ping, s)
    end
  end

  describe "leader_call routing" do
    test "follower without a leader replies {:error, :no_leader}" do
      s = state()

      assert {:keep_state, ^s, [{:reply, {:from, 1}, {:error, :no_leader}}]} =
               ServerRuntime.follower({:call, {:from, 1}}, {:leader_call, :cmd}, s)
    end

    test "follower with a leader redirects to it" do
      s = state(%{leader_id: @leader})

      assert {:keep_state, ^s, [{:reply, {:from, 1}, {:redirect, @leader}}]} =
               ServerRuntime.follower({:call, {:from, 1}}, {:leader_call, :cmd}, s)
    end

    test "candidate replies {:error, :no_leader} to leader calls" do
      s = state()

      assert {:keep_state, ^s, [{:reply, {:from, 1}, {:error, :no_leader}}]} =
               ServerRuntime.candidate({:call, {:from, 1}}, {:leader_call, :cmd}, s)
    end
  end

  describe "unsupported local calls" do
    test "follower and candidate reply {:error, :unsupported}" do
      s = state()

      assert {:keep_state, ^s, [{:reply, {:from, 1}, {:error, :unsupported}}]} =
               ServerRuntime.follower({:call, {:from, 1}}, {:local_call, :nope}, s)

      assert {:keep_state, ^s, [{:reply, {:from, 2}, {:error, :unsupported}}]} =
               ServerRuntime.candidate({:call, {:from, 2}}, {:local_call, :nope}, s)
    end
  end

  describe "await_condition safety" do
    test "enter arms a bounded deadline instead of parking forever" do
      s = state()

      assert {:keep_state, s1, [{:state_timeout, timeout, :await_condition_timeout}]} =
               ServerRuntime.await_condition(:enter, :old, s)

      assert is_integer(timeout) and timeout > 0
      assert is_integer(s1.await_deadline)
    end
  end
end
