defmodule RaftEx.FaultHarnessTest do
  @moduledoc """
  Unit tests for the extended fault-injection harness (tasks 2.1-2.3):
  bounded waits, seeded randomness, RPC message builders, gate, and
  targeted WAL/snapshot corruption helpers.
  """
  use ExUnit.Case, async: true

  alias RaftEx.TestSupport.{FaultInjection, RpcInterceptor, WalFault}

  describe "seeded randomness" do
    test "same seed yields the same sequence" do
      draw = fn seed ->
        {a, s1} = FaultInjection.next_int(FaultInjection.rng(seed), 1..1_000_000)
        {b, s2} = FaultInjection.next_int(s1, 1..1_000_000)
        {c, _s3} = FaultInjection.next_int(s2, 1..1_000_000)
        [a, b, c]
      end

      assert draw.(42) == draw.(42)
      assert draw.(42) != draw.(43)
    end

    test "shuffle is deterministic and preserves elements" do
      list = Enum.to_list(1..20)
      {shuffled1, _} = FaultInjection.shuffle(FaultInjection.rng(7), list)
      {shuffled2, _} = FaultInjection.shuffle(FaultInjection.rng(7), list)

      assert shuffled1 == shuffled2
      assert Enum.sort(shuffled1) == list
      assert shuffled1 != list
    end
  end

  describe "bounded waiting" do
    test "wait_until returns immediately on success" do
      assert {:ok, :ready} = FaultInjection.wait_until(fn -> {:ok, :ready} end, 100)
    end

    test "assert_eventually observes a delayed increment without fixed sleeps" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)
      test_pid = self()

      spawn(fn ->
        Process.sleep(30)
        Agent.update(counter, &(&1 + 1))
        send(test_pid, :incremented)
      end)

      value =
        FaultInjection.assert_eventually(
          fn ->
            if Agent.get(counter, & &1) >= 1, do: {:ok, Agent.get(counter, & &1)}
          end,
          2_000,
          5
        )

      assert value == 1
      assert_received :incremented
    end

    test "wait_until times out bounded with the last retry value" do
      started = System.monotonic_time(:millisecond)

      assert {:error, {:timeout, false}} =
               FaultInjection.wait_until(fn -> false end, 100, 10)

      elapsed = System.monotonic_time(:millisecond) - started
      assert elapsed < 1_000
    end

    test "exceptions in the polled fun are treated as retries" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      fun = fn ->
        n = Agent.get_and_update(counter, fn n -> {n, n + 1} end)
        if n < 2, do: raise("not yet"), else: {:ok, :done}
      end

      assert {:ok, :done} = FaultInjection.wait_until(fun, 2_000, 5)
    end
  end

  describe "cleanup and environment" do
    test "register_cleanup registers without error" do
      assert :ok = FaultInjection.register_cleanup(fn -> :ok end)
    end

    test "running_as_root? returns a boolean" do
      assert is_boolean(FaultInjection.running_as_root?())
    end

    test "partition_all/heal_all tolerate missing processes" do
      assert :ok = FaultInjection.partition_all([:no_such_server_pw])
      assert :ok = FaultInjection.heal_all([:no_such_server_pw])
    end
  end

  describe "RPC interceptor builders" do
    test "drop and duplicate_n" do
      assert [] = RpcInterceptor.drop(:m)
      assert [] = RpcInterceptor.duplicate_n(:m, 0)
      assert [:m, :m, :m] = RpcInterceptor.duplicate_n(:m, 3)
    end

    test "permute reorders and rejects non-permutations" do
      assert [:c, :a, :b] = RpcInterceptor.permute([:a, :b, :c], [2, 0, 1])
      assert [] = RpcInterceptor.permute([], [])
      assert_raise ArgumentError, fn -> RpcInterceptor.permute([:a, :b], [0, 0]) end
    end

    test "delay markers release in order" do
      assert {:delayed, :m} = RpcInterceptor.delay(:m)
      assert :m = RpcInterceptor.release_delayed({:delayed, :m})
      assert :plain = RpcInterceptor.release_delayed(:plain)
      assert [1, 2, 3] = RpcInterceptor.release_all([{:delayed, 1}, 2, {:delayed, 3}])
    end

    test "with_term rewrites map messages and wraps others" do
      assert %{term: 3, payload: :p} = RpcInterceptor.with_term(%{term: 9, payload: :p}, 3)
      assert {:with_term, 3, :raw} = RpcInterceptor.with_term(:raw, 3)
    end

    test "gate holds until released, then delivers in order" do
      gate = RpcInterceptor.start_gate()
      :ok = RpcInterceptor.hold(gate, :one)
      :ok = RpcInterceptor.hold(gate, :two)

      assert [:one, :two] = RpcInterceptor.held(gate)
      assert 2 = RpcInterceptor.release_to(gate, self())
      assert_received :one
      assert_received :two
      assert [] = RpcInterceptor.held(gate)
      assert [] = RpcInterceptor.release(gate)
    end
  end

  describe "targeted corruption helpers" do
    setup do
      dir = RaftEx.TestSupport.tmp_dir("wal_fault_targeted")
      path = Path.join(dir, "data.bin")
      File.write!(path, "0123456789ABCDEF")
      %{path: path}
    end

    test "flip_range and zero_range affect only the targeted bytes", %{path: path} do
      assert :ok = WalFault.flip_range(path, 2, 3)
      {:ok, bin} = File.read(path)
      assert binary_part(bin, 0, 2) == "01"
      assert binary_part(bin, 5, 11) == "56789ABCDEF"
      refute binary_part(bin, 2, 3) == "234"

      assert :ok = WalFault.zero_range(path, 0, 2)
      {:ok, bin} = File.read(path)
      assert binary_part(bin, 0, 2) == <<0, 0>>
    end

    test "set_byte! writes exactly and raises beyond EOF", %{path: path} do
      assert :ok = WalFault.set_byte!(path, 15, ?Z)
      {:ok, bin} = File.read(path)
      assert binary_part(bin, 15, 1) == "Z"
      assert_raise ArgumentError, fn -> WalFault.set_byte!(path, 16, ?Z) end
    end

    test "percent helpers target interior offsets", %{path: path} do
      assert :ok = WalFault.corrupt_at_percent(path, 50)
      {:ok, bin} = File.read(path)
      # 50% of 16 bytes is offset 8; every other byte is untouched.
      assert binary_part(bin, 0, 8) == "01234567"
      assert binary_part(bin, 9, 7) == "9ABCDEF"

      assert :ok = WalFault.truncate_at_percent(path, 25)
      {:ok, bin} = File.read(path)
      assert byte_size(bin) == 4
    end
  end
end
