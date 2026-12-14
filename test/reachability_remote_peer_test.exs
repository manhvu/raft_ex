defmodule ReachabilityRemotePeerTest do
  @moduledoc """
  ServerRuntime remote safe_call branches via a connected external peer
  with the real raft_ex beams (task 7.1 grind). Kept in its own module so
  peer/node global-state churn cannot reshuffle ReachabilityAppTest.
  """
  use ExUnit.Case, async: false

  defp unique, do: System.unique_integer([:positive])

  defp ensure_node_started do
    if Node.alive?() do
      false
    else
      {:ok, _pid} = Node.start(String.to_atom("reachrr_local_#{unique()}@127.0.0.1"))
      true
    end
  end

  defp stop_node_if_alive do
    if Node.alive?(), do: Node.stop()
    :ok
  end

  defp kill_os_pattern(pattern) do
    try do
      System.cmd("pkill", ["-f", pattern])
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end

    :ok
  end

  defp safe_port_close(port) do
    try do
      Port.close(port)
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end
  end

  defp wait_for_port_ready(port, buffer \\ "", attempts \\ 50) do
    if attempts <= 0 do
      {:timeout, buffer}
    else
      receive do
        {^port, {:data, data}} ->
          buffer = buffer <> data

          if buffer =~ "READY",
            do: {:ok, buffer},
            else: wait_for_port_ready(port, buffer, attempts - 1)
      after
        200 -> wait_for_port_ready(port, buffer, attempts - 1)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # ServerRuntime remote safe_call branches via a peer with the real beams
  # ---------------------------------------------------------------------------

  describe "ServerRuntime remote statem_call via a connected peer" do
    defp start_runtime_peer do
      started_here = ensure_node_started()
      peer_name = "reachrr#{unique()}@127.0.0.1"
      peer_node = String.to_atom(peer_name)
      elixir = System.find_executable("elixir")
      assert is_binary(elixir)
      ebin = Path.absname("_build/test/lib/raft_ex/ebin")
      code = runtime_peer_code()

      port =
        Port.open(
          {:spawn_executable, elixir},
          [
            :binary,
            args: [
              "--name",
              peer_name,
              "--cookie",
              to_string(Node.get_cookie()),
              "-pa",
              ebin,
              "-e",
              code
            ]
          ]
        )

      on_exit(fn ->
        kill_os_pattern(peer_name)
        safe_port_close(port)
        _ = Node.disconnect(peer_node)
        if started_here, do: stop_node_if_alive()
      end)

      case wait_for_port_ready(port) do
        {:ok, _buffer} -> :ok
        {:timeout, buffer} -> flunk("runtime peer not ready: #{inspect(buffer)}")
      end

      connected =
        Enum.reduce_while(1..50, false, fn _, _ ->
          if Node.connect(peer_node),
            do: {:halt, true},
            else:
              (
                _ = Node.disconnect(peer_node)
                Process.sleep(200)
                {:cont, false}
              )
        end)

      assert connected
      {port, peer_node}
    end

    defp runtime_peer_code do
      """
      defmodule ReachRemoteResponder do
        @behaviour :gen_statem
        def callback_mode, do: :handle_event_function
        def init(mode), do: {:ok, :ready, mode}
        def handle_event({:call, from}, _msg, :ready, :reply), do: {:keep_state_and_data, [{:reply, from, {:wrap_reply, {:pong, :remote}}}]}
        def handle_event({:call, _from}, _msg, :ready, :silent), do: {:keep_state_and_data, []}
        def handle_event({:call, _from}, _msg, :ready, :crash) do Process.exit(self(), :boom_remote); {:keep_state_and_data, []} end
      end
      {:ok, _} = :gen_statem.start({:local, :reach_rr_reply}, ReachRemoteResponder, :reply, [])
      {:ok, _} = :gen_statem.start({:local, :reach_rr_silent}, ReachRemoteResponder, :silent, [])
      {:ok, _} = :gen_statem.start({:local, :reach_rr_crash}, ReachRemoteResponder, :crash, [])
      IO.puts("READY")
      Process.sleep(:infinity)
      """
    end

    test "ping to a replying remote responder succeeds" do
      {_port, peer_node} = start_runtime_peer()

      result = RaftEx.ping({:reach_rr_reply, peer_node}, 2_000)
      assert match?({:ok, {:pong, :remote}, _}, result) or match?({:pong, :remote}, result)
    end

    test "ping to silent and crashing remote responders surfaces errors" do
      {_port, peer_node} = start_runtime_peer()

      silent = RaftEx.ping({:reach_rr_silent, peer_node}, 300)
      assert match?({:error, _}, silent) or match?({:timeout, _}, silent)

      assert {:error, _} = RaftEx.ping({:reach_rr_crash, peer_node}, 2_000)
      assert {:error, _} = RaftEx.ping({:reach_rr_missing, peer_node}, 1_000)
    end

    test "killing the peer mid-call surfaces a badrpc-erpc error" do
      {port, peer_node} = start_runtime_peer()
      task = Task.async(fn -> RaftEx.ping({:reach_rr_silent, peer_node}, 10_000) end)
      Process.sleep(300)
      kill_os_pattern(Atom.to_string(peer_node))
      safe_port_close(port)

      result = Task.await(task, 15_000)
      assert match?({:error, _}, result) or match?({:timeout, _}, result)
    end
  end
end
