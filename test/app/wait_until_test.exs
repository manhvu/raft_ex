defmodule RaftEx.App.WaitUntilTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias RaftEx.App.WaitUntil

  test "immediate success returns without consuming a poll interval" do
    {elapsed_us, result} =
      :timer.tc(fn -> WaitUntil.wait_until(5_000, 200, fn -> {:ok, :ready} end) end)

    assert result == {:ok, :ready}
    assert elapsed_us < 100_000
  end

  test "retries until the condition holds" do
    {:ok, counter} = Agent.start_link(fn -> 0 end)

    result =
      WaitUntil.wait_until(5_000, 20, fn ->
        if Agent.get_and_update(counter, fn n -> {n, n + 1} end) >= 2 do
          {:ok, :ready}
        else
          {:retry, :not_yet}
        end
      end)

    assert result == {:ok, :ready}
  end

  test "timeout is a staged cluster_wait error carrying the last result" do
    assert {:error, {:cluster_wait, {:timeout, :never}}} =
             WaitUntil.wait_until(60, 20, fn -> {:retry, :never} end)
  end

  test "terminal errors short-circuit without polling to the deadline" do
    {elapsed_us, result} =
      :timer.tc(fn ->
        WaitUntil.wait_until(5_000, 200, fn -> {:error, :terminal} end)
      end)

    assert result == {:error, :terminal}
    assert elapsed_us < 100_000
  end

  test "raised exceptions are retried, logged and counted by stage" do
    {:ok, counter} = Agent.start_link(fn -> 0 end)

    log =
      capture_log(fn ->
        result =
          WaitUntil.wait_until(5_000, 10, fn ->
            if Agent.get_and_update(counter, fn n -> {n, n + 1} end) >= 1 do
              {:ok, :recovered}
            else
              raise "boom"
            end
          end)

        assert result == {:ok, :recovered}
      end)

    assert log =~ "stage=cluster_wait"
  end

  test "wait_attempts exhausts to a staged timeout" do
    assert {:error, {:cluster_wait, {:timeout, :last}}} =
             WaitUntil.wait_attempts(2, 10, fn -> {:retry, :last} end)
  end

  test "delay sleeps approximately the requested duration" do
    {elapsed_us, :ok} = :timer.tc(fn -> WaitUntil.delay(50) end)
    assert elapsed_us >= 45_000
    assert WaitUntil.delay(0) == :ok
  end

  test "plain truthy values are treated as success" do
    assert {:ok, :value} = WaitUntil.wait_until(100, 10, fn -> :value end)
  end
end
