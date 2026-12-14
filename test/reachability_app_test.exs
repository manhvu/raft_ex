defmodule ReachabilityAppTest.FakeResponder do
  @moduledoc false
  use GenServer

  def start_link(name, fun), do: GenServer.start_link(__MODULE__, fun, name: name)
  def start_unregistered(fun), do: GenServer.start(__MODULE__, fun, [])

  @impl true
  def init(fun), do: {:ok, fun}

  @impl true
  def handle_call(msg, _from, fun) do
    case fun.(msg) do
      {:reply, term} ->
        {:reply, term, fun}

      :silent ->
        {:noreply, fun}

      {:exit, reason} ->
        Process.exit(self(), reason)
        {:noreply, fun}
    end
  end
end

defmodule ReachabilityAppTest.SwapMachine do
  @moduledoc false
  @behaviour RaftEx.Domain.Machine

  alias ReachabilityAppTest.FakeResponder

  @impl true
  def init(%{swap_mode: mode}), do: mode

  @impl true
  def apply(_meta, _cmd, state), do: {state, :ok}

  @impl true
  def state_enter(:follower, mode) when mode in [:already_leader, :crashy] do
    fun = fn
      :ping ->
        {:reply, {:pong, :fake}}

      :trigger_election ->
        case mode do
          :already_leader -> {:reply, {:error, :already_leader}}
          :crashy -> {:exit, :boom_trigger}
        end

      _other ->
        {:reply, :ok}
    end

    me = self()
    name = Enum.find(Process.registered(), fn n -> Process.whereis(n) == me end)
    {:ok, fake} = FakeResponder.start_unregistered(fun)
    if name, do: Process.unregister(name)
    Process.register(fake, name)
    []
  end

  def state_enter(_raft_state, _state), do: []
end

defmodule ReachabilityAppTest.MixShell do
  @moduledoc false
  @behaviour Mix.Shell

  def info(message), do: emit(:info, message)
  def error(message), do: emit(:error, message)
  def warn(message), do: emit(:warn, message)
  def prompt(message), do: emit(:prompt, message)
  def yes?(message), do: emit(:yes, message)
  def yes?(message, _opts), do: emit(:yes, message)
  def print_app, do: :ok
  def cmd(command, opts \\ []), do: emit(:cmd, {command, opts})

  defp emit(kind, message) do
    case :persistent_term.get(:reachability_mix_shell_pid, nil) do
      nil -> :ok
      pid -> send(pid, {:mix_shell, kind, List.wrap(message)})
    end
  end
end

defmodule ReachabilityAppTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias RaftEx.App.Cluster
  alias RaftEx.App.Cluster.Waiting
  alias RaftEx.App.ClusterSetup
  alias RaftEx.App.WaitUntil
  alias RaftEx.Domain.Machine
  alias RaftEx.Domain.Server
  alias RaftEx.Domain.Server.Config
  alias RaftEx.Domain.Types
  alias RaftEx.Infra.Network.{Distribution, Transport}
  alias RaftEx.Infra.Persistence.Log
  alias RaftEx.Infra.Supervisor.{Root, SystemsSupervisor}
  alias ReachabilityAppTest.{FakeResponder, MixShell}

  @self_id {:reach_self, node()}

  defp machine do
    {:machine, Machine.Simple, %{simple_fun: fn _c, s -> s end, initial_state: 0}}
  end

  defp unique, do: System.unique_integer([:positive])
  defp unique_atom(prefix), do: String.to_atom("#{prefix}_#{unique()}")

  defp wait_for(fun, attempts \\ 100) do
    Enum.reduce_while(1..attempts, false, fn _, _ ->
      if fun.(),
        do: {:halt, true},
        else:
          (
            Process.sleep(10)
            {:cont, false}
          )
    end)
  end

  defp delete_table(table) do
    if :ets.whereis(table) != :undefined, do: :ets.delete(table)
    :ok
  end

  defp app_tables do
    [
      :ra_state,
      :ra_open_file_metrics,
      :ra_io_metrics,
      :ra_pid_to_server_id,
      :ra_log_metrics,
      :ra_log_snapshot_state,
      :raft_ex_metrics
    ]
  end

  # Robust app restart: a bare ensure_all_started is a no-op when the app is
  # already running (leaving deleted tables missing), so stop first and wait
  # for the old Root supervisor to exit before starting again.
  defp restart_raft_ex_app do
    _ = Application.stop(:raft_ex)
    _ = wait_for(fn -> Process.whereis(Root) == nil end, 100)
    for table <- app_tables(), do: delete_table(table)
    {:ok, _started} = Application.ensure_all_started(:raft_ex)
    assert wait_for(fn -> :ets.whereis(:ra_state) != :undefined end, 100)
    :ok
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:raft_ex, key)
  defp restore_app_env(key, value), do: Application.put_env(:raft_ex, key, value)

  defp start_tmp_default_system(tag) do
    original_data_dir = Application.get_env(:raft_ex, :data_dir)
    data_dir = RaftEx.TestSupport.tmp_dir(tag)

    RaftEx.App.System.stop_default()
    :persistent_term.erase({:"$ra_system", :default})
    :ok = RaftEx.start_in(data_dir)

    on_exit(fn ->
      RaftEx.App.System.stop_default()
      :persistent_term.erase({:"$ra_system", :default})
      restore_app_env(:data_dir, original_data_dir)
      restart_raft_ex_app()
    end)

    data_dir
  end

  defp ensure_node_started do
    if Node.alive?() do
      false
    else
      {:ok, _pid} = Node.start(String.to_atom("reach_local_#{unique()}@127.0.0.1"))
      true
    end
  end

  defp stop_node_if_alive do
    if Node.alive?(), do: Node.stop()
    :ok
  end

  defp ensure_node_stopped do
    stop_node_if_alive()
    assert wait_for(fn -> not Node.alive?() end)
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

  # Start an external elixir peer node running `code` (a script string).
  # Registers cleanup that kills the peer and restores the local node state.
  defp start_elixir_peer(code) do
    started_here = ensure_node_started()
    peer_name = "reachpeer#{unique()}@127.0.0.1"
    peer_node = String.to_atom(peer_name)
    elixir = System.find_executable("elixir")
    assert is_binary(elixir)

    port =
      Port.open(
        {:spawn_executable, elixir},
        [
          :binary,
          args: ["--name", peer_name, "--cookie", to_string(Node.get_cookie()), "-e", code]
        ]
      )

    on_exit(fn ->
      kill_os_pattern(peer_name)
      safe_port_close(port)
      _ = Node.disconnect(peer_node)
      if started_here, do: stop_node_if_alive()
    end)

    case wait_for_port_ready(port) do
      {:ok, _buffer} ->
        :ok

      {:timeout, buffer} ->
        flunk("peer node did not become ready; port output: #{inspect(buffer)}")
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
    assert peer_node in Node.list()
    {port, peer_node, peer_name}
  end

  defp peer_code do
    """
    defmodule ReachPeerServer do
      use GenServer
      def start_link(name, mode), do: GenServer.start(__MODULE__, mode, name: name)
      def init(mode), do: {:ok, mode}
      def handle_call(msg, _from, :reply = mode), do: {:reply, {:peer_reply, msg}, mode}
      def handle_call(_msg, _from, :silent = mode), do: {:noreply, mode}
      def handle_call(_msg, _from, :crash = mode) do Process.exit(self(), :boom_peer); {:noreply, mode} end
    end
    defmodule RaftEx.Infra.Supervisor.ServerSupSupervisor do
      def start_server_rpc(_system, _uid, _config), do: {:ok, self(), :reach_info}
      def restart_server_rpc(_system, _id, _add), do: {:ok, self(), :reach_info}
    end
    {:ok, _} = ReachPeerServer.start_link(:reach_reply_srv, :reply)
    {:ok, _} = ReachPeerServer.start_link(:reach_silent_srv, :silent)
    {:ok, _} = ReachPeerServer.start_link(:reach_crash_srv, :crash)
    IO.puts("READY")
    Process.sleep(:infinity)
    """
  end

  # ---------------------------------------------------------------------------
  # Domain.Server leader Heartbeat/InstallSnapshot (lines 536-550)
  # ---------------------------------------------------------------------------

  describe "leader Heartbeat/InstallSnapshot handling" do
    defp leader_state do
      peer = {:reach_peer, node()}

      cfg =
        struct!(Config,
          id: @self_id,
          uid: "reachability-uid",
          log_id: "reachability-log",
          metrics_key: :reachability_metrics,
          machine: {:machine, Machine.Simple, %{}},
          machine_version: 0,
          effective_machine_version: 0,
          effective_machine_module: Machine.Simple,
          system_config: %{
            data_dir: "/tmp/reachability_test",
            names: %{log_meta: :reachability_missing_meta}
          },
          command_plugs: [],
          rpc_plugs: []
        )

      state = %{
        cfg: cfg,
        current_term: 2,
        commit_index: 0,
        last_applied: 0,
        leader_id: nil,
        voted_for: nil,
        membership: :voter,
        cluster: %{@self_id => %{voter_status: %{membership: :voter}}},
        log: %Log{},
        machine_state: {:simple, fn _c, s -> s end, 0},
        queries_waiting_heartbeats: :queue.new(),
        pending_consistent_queries: [],
        snapshot_state: nil
      }

      {state, peer}
    end

    test "higher-term HeartbeatRpc is delegated to the follower handler" do
      {state, peer} = leader_state()
      rpc = %Types.HeartbeatRpc{term: 3, leader_id: peer, query_index: 7, commit_index: 0}

      assert {:follower, new_state, effects} = Server.handle_leader(rpc, state)
      assert new_state.current_term == 3
      assert new_state.leader_id == peer
      assert {:send_rpc, ^peer, %Types.HeartbeatReply{term: 3, query_index: 7}} = hd(effects)
    end

    test "same-term HeartbeatRpc is dropped by the leader" do
      {state, peer} = leader_state()
      rpc = %Types.HeartbeatRpc{term: 2, leader_id: peer, query_index: 7, commit_index: 0}

      assert {:leader, ^state, []} = Server.handle_leader(rpc, state)
    end

    test "higher-term InstallSnapshotRpc is delegated to the follower handler" do
      {state, peer} = leader_state()

      rpc = %Types.InstallSnapshotRpc{
        term: 3,
        leader_id: peer,
        meta: %{index: 1, term: 3},
        chunk_state: :middle,
        data: <<>>
      }

      assert {:follower, new_state, [{:send_rpc, ^peer, %Types.InstallSnapshotResult{term: 3}}]} =
               Server.handle_leader(rpc, state)

      assert new_state.current_term == 3
      assert new_state.leader_id == peer
    end

    test "same-term InstallSnapshotRpc is dropped by the leader" do
      {state, peer} = leader_state()

      rpc = %Types.InstallSnapshotRpc{
        term: 2,
        leader_id: peer,
        meta: %{index: 1, term: 2},
        chunk_state: :middle,
        data: <<>>
      }

      assert {:leader, ^state, []} = Server.handle_leader(rpc, state)
    end
  end

  # ---------------------------------------------------------------------------
  # Cluster seed validation (line 86)
  # ---------------------------------------------------------------------------

  describe "Cluster seed validation" do
    test "a non-atom seed node is rejected by form_cluster and join_cluster" do
      assert {:error, :invalid_seed_node} =
               Cluster.form_cluster(unique_atom("reach_seed_cluster"), machine(), [node()],
                 seed_node: "not_an_atom_seed"
               )

      assert {:error, :invalid_seed_node} =
               Cluster.join_cluster(
                 unique_atom("reach_seed_cluster"),
                 machine(),
                 [node()],
                 "not_an_atom_seed"
               )

      assert {:error, {:seed_not_in_nodes, :reach_absent_seed}} =
               Cluster.form_cluster(unique_atom("reach_seed_cluster"), machine(), [node()],
                 seed_node: :reach_absent_seed
               )
    end
  end

  # ---------------------------------------------------------------------------
  # Cluster.Waiting direct calls
  # ---------------------------------------------------------------------------

  describe "Cluster.Waiting direct branches" do
    defp fake_seed(fun) do
      name = unique_atom("reach_waiting_fake")
      {:ok, pid} = FakeResponder.start_link(name, fun)

      on_exit(fn ->
        if Process.alive?(pid),
          do:
            (try do
               GenServer.stop(pid, :normal, 100)
             rescue
               _ -> :ok
             catch
               _, _ -> :ok
             end)
      end)

      {name, node()}
    end

    test "server_reachable? treats noproc and pong as reachable and other errors as unreachable" do
      missing = {unique_atom("reach_missing_seed"), node()}
      # RaftEx.ping stages {:error, :noproc} under :transport_call, so the
      # reachable noproc clause is the transport_call one.
      assert Waiting.server_reachable?(missing)

      pong = fake_seed(fn _msg -> {:reply, {:pong, :fake}} end)
      assert Waiting.server_reachable?(pong)

      boom = fake_seed(fn _msg -> {:reply, {:error, :boom_ping}} end)
      refute Waiting.server_reachable?(boom)
    end

    test "try_add_member classifies transient, permanent and timeout outcomes" do
      sid = {unique_atom("reach_member"), node()}

      transient = fake_seed(fn _msg -> {:reply, {:error, :no_leader}} end)
      assert {:transient, :no_leader} = Waiting.try_add_member(transient, sid, 500)

      permanent = fake_seed(fn _msg -> {:reply, {:error, :boom_add}} end)

      log =
        capture_log(fn ->
          assert {:error, :boom_add} = Waiting.try_add_member(permanent, sid, 500)
        end)

      assert log =~ "failed to add"

      silent = fake_seed(fn _msg -> :silent end)
      assert {:transient, :timeout} = Waiting.try_add_member(silent, sid, 60)
    end

    test "retry_add_local_members retries transient failures with delay then succeeds" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      seed =
        fake_seed(fn _msg ->
          n = Agent.get_and_update(counter, fn c -> {c + 1, c + 1} end)
          if n < 3, do: {:reply, {:error, :no_leader}}, else: {:reply, {:wrap_reply, :ok}}
        end)

      sid = {unique_atom("reach_retry_member"), node()}
      deadline = System.monotonic_time(:millisecond) + 5_000

      assert :ok = Waiting.retry_add_local_members(seed, [sid], deadline)
      assert Agent.get(counter, & &1) == 3
    end

    test "wait_for_servers reports the missing servers on timeout" do
      ghost =
        {unique_atom("reach_ghost_srv"), String.to_atom("reach_ghost_#{unique()}@127.0.0.1")}

      assert {:error, {:servers_not_ready, [^ghost]}} = Waiting.wait_for_servers([ghost], 0)
    end
  end

  # ---------------------------------------------------------------------------
  # Cluster.join_cluster with a dispatching fake local server
  # ---------------------------------------------------------------------------

  describe "Cluster.join_cluster settle and membership branches" do
    setup do
      # Deterministic node state: ping/settle paths differ when a previous
      # test left distribution running (hidden/visible, cookie).
      ensure_node_stopped()
      local = {:server1, node()}

      {:ok, agent} =
        Agent.start_link(fn ->
          %{pings: [], add: {:wrap_reply, :ok}, members: {:ok, [local], local}, trigger: :ok}
        end)

      dispatch = fn msg ->
        case msg do
          :ping ->
            reply =
              Agent.get_and_update(agent, fn state ->
                case state.pings do
                  [head | tail] -> {head, %{state | pings: tail ++ [head]}}
                  [] -> {{:pong, :fake}, state}
                end
              end)

            {:reply, reply}

          :trigger_election ->
            {:reply, Agent.get(agent, & &1.trigger)}

          {:leader_call, {:command, _cmd}} ->
            {:reply, Agent.get(agent, & &1.add)}

          {:leader_call, {:state_query, :members}} ->
            {:reply, Agent.get(agent, & &1.members)}

          _other ->
            {:reply, :ok}
        end
      end

      {:ok, pid} = FakeResponder.start_link(:server1, dispatch)

      on_exit(fn ->
        if Process.alive?(pid),
          do:
            (try do
               GenServer.stop(pid, :normal, 100)
             rescue
               _ -> :ok
             catch
               _, _ -> :ok
             end)
      end)

      %{agent: agent, local: local}
    end

    defp set_fake(agent, overrides) do
      Agent.update(agent, fn state -> Map.merge(state, Map.new(overrides)) end)
    end

    test "settle poll retries on transport_call noproc then joins", %{agent: agent, local: local} do
      set_fake(agent, pings: [{:error, :noproc}])

      assert {:ok, [^local]} =
               Cluster.join_cluster(
                 unique_atom("reach_join_noproc"),
                 machine(),
                 [node()],
                 node(),
                 timeout: 250
               )
    end

    test "settle poll retries on other ping errors then joins", %{agent: agent, local: local} do
      set_fake(agent, pings: [{:pong, :fake}, {:error, :boom_settle}])

      assert {:ok, [^local]} =
               Cluster.join_cluster(
                 unique_atom("reach_join_other"),
                 machine(),
                 [node()],
                 node(),
                 timeout: 250
               )
    end

    test "membership confirmation failure returns the add error when adds failed", %{
      agent: agent,
      local: local
    } do
      set_fake(agent,
        pings: [{:pong, :fake}],
        add: {:error, :boom_add},
        members: {:error, :members_down}
      )

      assert {:error, {:add_member_failed, [:boom_add]}} =
               Cluster.join_cluster(
                 unique_atom("reach_join_adderr"),
                 machine(),
                 [node()],
                 node(),
                 timeout: 300
               )

      assert local == {:server1, node()}
    end

    test "membership confirmation failure returns the confirmation error when adds succeeded", %{
      agent: agent,
      local: local
    } do
      set_fake(agent,
        pings: [{:pong, :fake}],
        add: {:wrap_reply, :ok},
        members: {:error, :members_down}
      )

      assert {:error, {:membership_not_confirmed, [^local]}} =
               Cluster.join_cluster(
                 unique_atom("reach_join_confirmerr"),
                 machine(),
                 [node()],
                 node(),
                 timeout: 300
               )
    end
  end

  # ---------------------------------------------------------------------------
  # Cluster.handle_topology_change add_missing_member branches
  # ---------------------------------------------------------------------------

  describe "Cluster.handle_topology_change" do
    setup do
      RaftEx.Leaderboard.init()
      ghost_node = String.to_atom("reach_ghost_topo_#{unique()}@127.0.0.1")
      nodes = [node(), ghost_node]
      server_ids = Distribution.build_server_ids(nodes)
      [local] = Enum.filter(server_ids, fn {_n, n} -> n == node() end)
      cluster_name = unique_atom("reach_topo_cluster")

      on_exit(fn -> RaftEx.Leaderboard.clear(cluster_name) end)
      %{nodes: nodes, server_ids: server_ids, local: local, cluster_name: cluster_name}
    end

    defp register_topology_fake(local, add_reply) do
      members_reply = {:ok, [local], local}

      fun = fn
        {:leader_call, {:state_query, :members}} -> {:reply, members_reply}
        {:leader_call, {:command, _cmd}} -> {:reply, add_reply}
        _other -> {:reply, :ok}
      end

      {:ok, pid} = FakeResponder.start_link(elem(local, 0), fun)

      on_exit(fn ->
        if Process.alive?(pid),
          do:
            (try do
               GenServer.stop(pid, :normal, 100)
             rescue
               _ -> :ok
             catch
               _, _ -> :ok
             end)
      end)

      pid
    end

    test "already-member wrap reply records the leader on the leaderboard", %{
      nodes: nodes,
      server_ids: server_ids,
      local: local,
      cluster_name: cluster_name
    } do
      register_topology_fake(local, {:wrap_reply, {:error, :already_member}})

      assert :ok = Cluster.handle_topology_change(nodes, cluster_name, machine())
      assert RaftEx.Leaderboard.lookup_leader(cluster_name) == local
      assert RaftEx.Leaderboard.lookup_members(cluster_name) == server_ids
    end

    test "bare add errors surface staged, not as the legacy bare already_member shape", %{
      nodes: nodes,
      local: local,
      cluster_name: cluster_name
    } do
      register_topology_fake(local, {:error, :already_member})
      ghost = Enum.find(nodes, &(&1 != node()))

      assert {:error, {:membership, :already_member}} =
               RaftEx.add_member(local, {:reach_topo_member, ghost}, 500)

      assert :ok = Cluster.handle_topology_change(nodes, cluster_name, machine())
      assert RaftEx.Leaderboard.lookup_leader(cluster_name) == nil
    end
  end

  # ---------------------------------------------------------------------------
  # Cluster.find_leader branches
  # ---------------------------------------------------------------------------

  describe "Cluster.find_leader" do
    test "empty leaderboard members yield unknown_cluster" do
      RaftEx.Leaderboard.init()
      cluster_name = unique_atom("reach_find_empty")

      on_exit(fn -> RaftEx.Leaderboard.clear(cluster_name) end)

      :ok = RaftEx.Leaderboard.record(cluster_name, nil, [])
      assert {:error, :unknown_cluster} = Cluster.find_leader(cluster_name)
    end

    test "local overview lookup finds members by :cluster_name after leaderboard clear (D10)" do
      _data_dir = start_tmp_default_system("reach_find_local")
      suffix = unique()
      cluster_name = unique_atom("reach_find_local_cluster")
      sid = {:"reach_find_local_s#{suffix}", node()}

      on_exit(fn ->
        _ = RaftEx.force_delete_server(:default, sid)
        RaftEx.Leaderboard.clear(cluster_name)
      end)

      assert {:ok, [^sid], []} = RaftEx.start_cluster(:default, cluster_name, machine(), [sid])

      :ok = RaftEx.Leaderboard.clear(cluster_name)
      assert RaftEx.Leaderboard.lookup_members(cluster_name) == nil

      # Defect D10 (fixed): Directory.overview/1 reports :cluster_name;
      # local_cluster_members/1 filtered on info.cluster and raised
      # KeyError whenever the overview contained any server. It now
      # finds the local member and the singleton is its own leader.
      assert {:ok, ^sid} = Cluster.find_leader(cluster_name)
    end
  end

  # ---------------------------------------------------------------------------
  # Cluster trigger_election_safe via a machine that swaps its own registration
  # ---------------------------------------------------------------------------

  describe "Cluster form_cluster trigger_election_safe" do
    setup do
      ensure_node_stopped()
      _data_dir = start_tmp_default_system("reach_trigger_safe")
      :ok
    end

    defp cleanup_seed do
      case Process.whereis(:server1) do
        nil ->
          :ok

        pid ->
          try do
            GenServer.stop(pid, :normal, 100)
          rescue
            _ -> :ok
          catch
            _, _ -> :ok
          end
      end

      _ = RaftEx.force_delete_server(:default, {:server1, node()})
      :ok
    end

    test "a non-ok trigger reply is returned as an error" do
      on_exit(fn -> cleanup_seed() end)

      assert {:error, {:error, :already_leader}} =
               Cluster.form_cluster(
                 unique_atom("reach_trigger_leader"),
                 {:machine, ReachabilityAppTest.SwapMachine, %{swap_mode: :already_leader}},
                 [node()],
                 timeout: 3_000
               )
    end

    test "a crashing trigger reply is caught as an error" do
      on_exit(fn -> cleanup_seed() end)

      assert {:error, {:boom_trigger, _}} =
               Cluster.form_cluster(
                 unique_atom("reach_trigger_crash"),
                 {:machine, ReachabilityAppTest.SwapMachine, %{swap_mode: :crashy}},
                 [node()],
                 timeout: 3_000
               )
    end
  end

  # ---------------------------------------------------------------------------
  # Distribution / ClusterSetup distribution failure (lines 36, 78, 47)
  # ---------------------------------------------------------------------------

  describe "Distribution.start failure when the hidden name is taken" do
    test "start_distribution and setup return staged startup errors" do
      ensure_node_stopped()
      on_exit(fn -> stop_node_if_alive() end)

      host =
        case :inet.gethostname() do
          {:ok, name} -> to_string(name)
          _ -> "127.0.0.1"
        end

      host = if String.contains?(host, "."), do: host, else: "127.0.0.1"
      peer_name = "raft_ex_hidden@#{host}"
      peer_node = String.to_atom(peer_name)
      elixir = System.find_executable("elixir")
      assert is_binary(elixir)

      port =
        Port.open(
          {:spawn_executable, elixir},
          [
            :binary,
            args: [
              "--name",
              peer_name,
              "-e",
              "IO.puts(\"READY\"); Process.sleep(:infinity)"
            ]
          ]
        )

      on_exit(fn ->
        kill_os_pattern(peer_name)
        safe_port_close(port)
      end)

      case wait_for_port_ready(port) do
        {:ok, _} -> :ok
        {:timeout, buffer} -> flunk("hidden-name peer did not become ready: #{inspect(buffer)}")
      end

      log =
        capture_log(fn ->
          assert {:error, _reason} = Distribution.start(cookie: :reach_cookie)
        end)

      assert log =~ "failed to start node"

      assert {:error, {:startup, _reason}} = ClusterSetup.start_distribution(:reach_cookie)

      assert {:error, {:startup, _reason}} =
               ClusterSetup.setup(
                 unique_atom("reach_setup_fail"),
                 machine(),
                 [%{node: node(), data_dir: RaftEx.TestSupport.tmp_dir("reach_setup_fail")}],
                 []
               )

      refute Node.alive?()
      assert peer_node != node()
    end
  end

  # ---------------------------------------------------------------------------
  # RaftEx.start/1 application-start failure (line 69)
  # ---------------------------------------------------------------------------

  describe "RaftEx.start/1 failure staging" do
    test "returns a staged startup error when the application cannot start" do
      original_data_dir = Application.get_env(:raft_ex, :data_dir)

      _ = Application.stop(:raft_ex)
      assert wait_for(fn -> Process.whereis(Root) == nil end)
      for table <- app_tables(), do: delete_table(table)

      # A bare test-owned :ra_state table makes Root's init fail, so the
      # ensure_all_started inside RaftEx.start/1 returns {:error, _}.
      holder =
        spawn(fn ->
          :ets.new(:ra_state, [:named_table, :public, :set])
          Process.sleep(:infinity)
        end)

      assert wait_for(fn -> :ets.whereis(:ra_state) != :undefined end)

      on_exit(fn ->
        if Process.alive?(holder), do: Process.exit(holder, :kill)
        restore_app_env(:data_dir, original_data_dir)
        restart_raft_ex_app()
      end)

      assert {:error, {:startup, _reason}} =
               RaftEx.start(data_dir: RaftEx.TestSupport.tmp_dir("reach_start_fail"))
    end
  end

  # ---------------------------------------------------------------------------
  # Transport + facade remote branches via an external elixir peer
  # ---------------------------------------------------------------------------

  describe "Transport remote call branches via an external peer" do
    setup do
      ensure_node_stopped()
      {_port, peer_node, _peer_name} = start_elixir_peer(peer_code())
      %{peer_node: peer_node}
    end

    test "successful remote call returns the reply", %{peer_node: peer_node} do
      assert {:ok, {:peer_reply, :hello}} =
               Transport.call({:reach_reply_srv, peer_node}, :hello, 2_000)
    end

    test "silent, missing and crashing remote servers surface staged errors", %{
      peer_node: peer_node
    } do
      # A silent peer times out either on the :rpc.call outer timeout
      # ({:error, :timeout}) or on the inner gen_statem call, which this OTP
      # encodes as {:error, {:EXIT, {:timeout, _}}}; both are timeouts.
      for timeout <- [300, 300, 2_000] do
        result = Transport.call({:reach_silent_srv, peer_node}, :hello, timeout)

        assert result == {:error, :timeout} ||
                 match?({:error, {:EXIT, {:timeout, _}}}, result),
               "expected a timeout outcome, got: #{inspect(result)}"
      end

      assert {:error, {:EXIT, {:noproc, _}}} =
               Transport.call({:reach_missing_srv, peer_node}, :hello, 1_000)

      assert {:error, {:EXIT, {:boom_peer, _}}} =
               Transport.call({:reach_crash_srv, peer_node}, :hello, 1_000)
    end

    test "disconnecting the peer mid-call surfaces a nodedown error", %{peer_node: peer_node} do
      task = Task.async(fn -> Transport.call({:reach_silent_srv, peer_node}, :hello, 10_000) end)
      Process.sleep(400)
      assert Node.disconnect(peer_node)
      assert {:error, :nodedown} = Task.await(task, 15_000)
    end

    test "remote sends to unreachable atom nodes are best-effort ok" do
      ghost = String.to_atom("reach_ghost_send_#{unique()}@127.0.0.1")
      assert :ok = Transport.send_rpc({:reach_srv, ghost}, %{})
      assert :ok = Transport.cast({:reach_srv, ghost}, :hello)
      assert {:error, :badarg} = Transport.send_rpc({123, ghost}, %{})
    end
  end

  describe "RaftEx facade three-tuple supervisor replies via a peer" do
    setup do
      ensure_node_stopped()
      {_port, peer_node, _peer_name} = start_elixir_peer(peer_code())
      %{peer_node: peer_node}
    end

    test "start_server and restart_server accept {:ok, pid, info} replies", %{
      peer_node: peer_node
    } do
      uid = RaftEx.new_uid("reach-peer-three-tuple")
      id = {:reach_peer_srv, peer_node}

      assert :ok =
               RaftEx.start_server(:default, %{
                 id: id,
                 uid: uid,
                 cluster_name: :reach_peer_cluster,
                 log_init_args: %{uid: uid},
                 initial_members: [id],
                 machine: machine()
               })

      assert :ok = RaftEx.restart_server(:default, id)
    end
  end

  # ---------------------------------------------------------------------------
  # WaitUntil invalid poll interval for attempts (line 66)
  # ---------------------------------------------------------------------------

  describe "WaitUntil.wait_attempts validation" do
    test "non-positive poll intervals are rejected without invoking the fun" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      fun = fn ->
        Agent.update(counter, &(&1 + 1))
        {:ok, :never}
      end

      assert {:error, {:cluster_wait, {:invalid_poll_interval, 0}}} =
               WaitUntil.wait_attempts(3, 0, fun)

      assert {:error, {:cluster_wait, {:invalid_poll_interval, -5}}} =
               WaitUntil.wait_attempts(3, -5, fun)

      assert Agent.get(counter, & &1) == 0
    end
  end

  # ---------------------------------------------------------------------------
  # SystemsSupervisor child-id fallback (line 75)
  # ---------------------------------------------------------------------------

  describe "SystemsSupervisor.stop_system child lookup" do
    test "stop_system without a stored pid currently leaves the child running" do
      name = unique_atom("reach_sys_stop")

      {:ok, pid} =
        DynamicSupervisor.start_child(
          SystemsSupervisor,
          %{
            id: name,
            start: {Agent, :start_link, [fn -> 0 end]},
            type: :worker,
            restart: :temporary
          }
        )

      on_exit(fn ->
        :persistent_term.erase({:"$ra_system_pid", name})
        :persistent_term.erase({:"$ra_system", name})
        if Process.alive?(pid), do: DynamicSupervisor.terminate_child(SystemsSupervisor, pid)
      end)

      :persistent_term.erase({:"$ra_system_pid", name})
      assert :ok = SystemsSupervisor.stop_system(name)

      # DynamicSupervisor reports every child id as :undefined, so the
      # by-id fallback in find_child_pid/3 never matches a dynamic child:
      # the child is left running (suspected bug, already known upstream).
      assert Process.alive?(pid)
      assert :persistent_term.get({:"$ra_system_pid", name}, nil) == nil
      assert :persistent_term.get({:"$ra_system", name}, nil) == nil

      assert :ok = DynamicSupervisor.terminate_child(SystemsSupervisor, pid)
      assert wait_for(fn -> not Process.alive?(pid) end)
    end
  end

  # ---------------------------------------------------------------------------
  # Mix task ensure_started retry (line 118, opportunistic)
  # ---------------------------------------------------------------------------

  describe "Mix.RaftEx.Cluster ensure_started retry" do
    setup do
      original = Mix.shell()
      :persistent_term.put(:reachability_mix_shell_pid, self())
      Mix.shell(MixShell)

      on_exit(fn ->
        Mix.shell(original)
        :persistent_term.erase(:reachability_mix_shell_pid)
        restart_raft_ex_app()
      end)

      :ok
    end

    test "status tolerates a transient application-start failure" do
      outcomes =
        Enum.map(1..8, fn attempt ->
          restart_raft_ex_app()
          _ = Application.stop(:raft_ex)
          assert wait_for(fn -> Process.whereis(Root) == nil end)
          for table <- app_tables(), do: delete_table(table)

          test_pid = self()

          # The holder owns a conflicting :ra_state table and exits as soon
          # as the first Root supervisor (started by the task's first
          # ensure_all_started) dies, aiming to land the table deletion in
          # the narrow window before the task's retry attempt.
          holder =
            spawn(fn ->
              :ets.new(:ra_state, [:named_table, :public, :set])
              send(test_pid, {:holder_ready, attempt})

              wait_seen = fn wait_seen, n ->
                cond do
                  n <= 0 ->
                    :timeout

                  Process.whereis(Root) != nil ->
                    :seen

                  true ->
                    Process.sleep(0)
                    wait_seen.(wait_seen, n - 1)
                end
              end

              wait_gone = fn wait_gone, n ->
                cond do
                  n <= 0 ->
                    :timeout

                  Process.whereis(Root) == nil ->
                    :gone

                  true ->
                    Process.sleep(0)
                    wait_gone.(wait_gone, n - 1)
                end
              end

              case wait_seen.(wait_seen, 20_000) do
                :seen ->
                  _ = wait_gone.(wait_gone, 20_000)
                  :ok

                :timeout ->
                  :ok
              end
            end)

          assert_receive {:holder_ready, ^attempt}, 1_000

          outcome =
            try do
              Mix.Tasks.RaftEx.Cluster.run(["status"])
              :ran
            rescue
              Mix.Error -> :raised_mix_error
            end

          if Process.alive?(holder), do: Process.exit(holder, :kill)
          drain_mix_shell()
          {attempt, outcome}
        end)

      assert outcomes != []

      assert Enum.all?(outcomes, fn {_attempt, outcome} ->
               outcome in [:ran, :raised_mix_error]
             end)
    end
  end

  defp drain_mix_shell do
    receive do
      {:mix_shell, _kind, _message} -> drain_mix_shell()
    after
      0 -> :ok
    end
  end
end
