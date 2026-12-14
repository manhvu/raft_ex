defmodule RaftEx.CoverageClosureAppInfra.FakeProbeChild do
  @moduledoc false

  # A stand-in "supervisor" child that dies without replying when probed with
  # Supervisor.which_children/1, simulating a child exiting during lookup.
  def start_link do
    pid =
      spawn_link(fn ->
        receive do
          {:"$gen_call", _from, :which_children} -> exit(:cov_probe_child_exit)
        end
      end)

    {:ok, pid}
  end
end

defmodule RaftEx.CoverageClosureAppInfra.MixShell do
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
    case :persistent_term.get(:coverage_closure_mix_shell_pid, nil) do
      nil -> :ok
      pid -> send(pid, {:mix_shell, kind, List.wrap(message)})
    end
  end
end

defmodule RaftEx.CoverageClosureAppInfraTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Mix.Tasks.RaftEx.Cluster, as: ClusterTask
  alias RaftEx.App.{ClusterSetup, WaitUntil}
  alias RaftEx.Error
  alias RaftEx.Infra.Network.{Distribution, Transport}
  alias RaftEx.Infra.Observability.{Counters, Metrics}
  alias RaftEx.Infra.Supervisor.{Root, ServerSupSupervisor, SystemsSupervisor}

  @metrics_table :raft_ex_metrics

  setup do
    if :ets.whereis(@metrics_table) == :undefined, do: restore_metrics_table()
    Metrics.init()
    Metrics.reset()
    :ok
  end

  describe "WaitUntil attempts and raised/catching paths" do
    test "wait_attempts with zero attempts exhausts without invoking the fun" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      result =
        WaitUntil.wait_attempts(0, 10, fn ->
          Agent.update(counter, &(&1 + 1))
          {:ok, :never}
        end)

      assert result == {:error, {:cluster_wait, {:timeout, :attempts_exhausted}}}
      assert Agent.get(counter, & &1) == 0
    end

    test "wait_attempts returns a terminal error on the first attempt" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      result =
        WaitUntil.wait_attempts(5, 50, fn ->
          Agent.update(counter, &(&1 + 1))
          {:error, :terminal_cov}
        end)

      assert result == {:error, :terminal_cov}
      assert Agent.get(counter, & &1) == 1
    end

    test "thrown and exiting funs are caught, logged and timed out as retries" do
      log =
        capture_log(fn ->
          assert {:error, {:cluster_wait, {:timeout, {:throw, :cov_thrown}}}} =
                   WaitUntil.wait_until(0, 10, fn -> throw(:cov_thrown) end)

          assert {:error, {:cluster_wait, {:timeout, {:exit, :cov_exit}}}} =
                   WaitUntil.wait_until(0, 10, fn -> exit(:cov_exit) end)
        end)

      assert log =~ "stage=cluster_wait"
      assert log =~ ":cov_thrown"
      assert log =~ ":cov_exit"
      assert Error.error_count(:cluster_wait) == 2
    end
  end

  describe "Error report/wrap edge clauses" do
    test "report_result keeps a different already-staged stage" do
      log =
        capture_log(fn ->
          assert {:error, {:wal_append, :enospc_cov}} =
                   Error.report_result(:wal_sync, {:error, {:wal_append, :enospc_cov}})
        end)

      assert log =~ "stage=wal_append"
      assert Error.error_count(:wal_append) == 1
      assert Error.error_count(:wal_sync) == 0
      assert Metrics.get(:errors_total) == 1
    end

    test "report_result stages a tuple cause whose head is not a stage" do
      capture_log(fn ->
        assert {:error, {:startup, {:not_a_stage, :x_cov}}} =
                 Error.report_result(:startup, {:error, {:not_a_stage, :x_cov}})
      end)

      assert Error.error_count(:startup) == 1
    end

    test "attempt_best_effort catches throws and exits as staged errors" do
      capture_log(fn ->
        assert {:error, {:internal, {:throw, :cov_best_effort_throw}}} =
                 Error.attempt_best_effort(:internal, fn -> throw(:cov_best_effort_throw) end)

        assert {:error, {:internal, {:exit, :cov_best_effort_exit}}} =
                 Error.attempt_best_effort(:internal, fn -> exit(:cov_best_effort_exit) end)
      end)

      assert Error.error_count(:internal) == 2
      assert Metrics.get(:errors_total) == 2
    end

    test "report still returns its error when the metrics table is read-only to the caller" do
      on_exit(fn -> restore_metrics_table() end)
      delete_table(@metrics_table)
      :ets.new(@metrics_table, [:named_table, :protected, :set])

      log =
        capture_log(fn ->
          result =
            Task.async(fn -> Error.report(:wal_append, :cov_masked_count) end)
            |> Task.await()

          assert result == {:error, {:wal_append, :cov_masked_count}}
        end)

      assert log =~ "stage=wal_append"
      restore_metrics_table()
      # Counting failed against the protected table, but the original error survived.
      assert Error.error_count(:wal_append) == 0
    end
  end

  describe "Counters non-list fields" do
    test "counters/2 returns an empty map for non-list fields and reads values for lists" do
      assert Counters.counters(:cov_server, :not_a_list) == %{}
      assert Counters.counters(:cov_server, nil) == %{}
      assert Counters.counters(:cov_server, 123) == %{}

      assert :ok = Counters.set_gauge(:cov_server, :load_cov, 9)

      assert Counters.counters(:cov_server, [:load_cov, :missing_cov]) == %{
               load_cov: 9,
               missing_cov: nil
             }
    end
  end

  describe "Metrics table recreation and missing-table edges" do
    test "inc recreates a deleted table and keeps the increment" do
      on_exit(fn -> restore_metrics_table() end)
      delete_table(@metrics_table)

      assert :ok = Metrics.inc(:cov_inc_after_delete, 3)
      assert Metrics.get(:cov_inc_after_delete) == 3
      assert :ok = Metrics.inc(:cov_inc_after_delete)
      assert Metrics.get(:cov_inc_after_delete) == 4
    end

    test "set recreates a deleted table and keeps the gauge" do
      on_exit(fn -> restore_metrics_table() end)
      delete_table(@metrics_table)

      assert :ok = Metrics.set(:cov_gauge_after_delete, 42)
      assert Metrics.get(:cov_gauge_after_delete) == 42
    end

    test "observe recreates a deleted table for integer and float histograms" do
      on_exit(fn -> restore_metrics_table() end)
      delete_table(@metrics_table)

      assert :ok = Metrics.observe(:cov_hist_int_del, 7)
      assert Metrics.get(:cov_hist_int_del) == %{count: 1, sum: 7, min: 7, max: 7}
      assert :ok = Metrics.observe(:cov_hist_float_del, 2.5)
      assert Metrics.get(:cov_hist_float_del) == %{count: 1, sum: 2.5, min: 2.5, max: 2.5}
    end

    test "get, all and reset tolerate a missing table" do
      on_exit(fn -> restore_metrics_table() end)
      delete_table(@metrics_table)

      assert Metrics.get(:anything_cov) == nil
      assert Metrics.all() == %{}
      assert :ok = Metrics.reset()
      assert :ets.whereis(@metrics_table) == :undefined
    end

    test "all ignores unknown ETS entries but keeps known metrics" do
      :ets.insert(@metrics_table, {:unknown_entry_cov, 123})
      :ets.insert(@metrics_table, {"junk_cov", 1, 2})
      assert :ok = Metrics.inc(:cov_known_counter)

      all = Metrics.all()
      refute Map.has_key?(all, {:unknown_entry_cov})
      refute Map.has_key?(all, :unknown_entry_cov)
      assert all[{:counter, :cov_known_counter}] == 1
    end

    test "a truncated histogram entry is tolerated by observe extremes" do
      :ets.insert(@metrics_table, {{:hist, :cov_trunc_hist}, 0, 0})

      assert :ok = Metrics.observe(:cov_trunc_hist, 9)

      assert :ets.lookup(@metrics_table, {:hist, :cov_trunc_hist}) == [
               {{:hist, :cov_trunc_hist}, 1, 9}
             ]

      assert Metrics.get(:cov_trunc_hist) == nil
      refute Map.has_key?(Metrics.all(), {:hist, :cov_trunc_hist})
    end

    test "integer and float histograms track extremes across observations" do
      assert :ok = Metrics.observe(:cov_hist_extremes, 10)
      assert :ok = Metrics.observe(:cov_hist_extremes, 3)
      assert :ok = Metrics.observe(:cov_hist_extremes, 20)
      assert Metrics.get(:cov_hist_extremes) == %{count: 3, sum: 33, min: 3, max: 20}

      assert :ok = Metrics.observe(:cov_hist_float_extremes, 1.5)
      assert :ok = Metrics.observe(:cov_hist_float_extremes, 0.5)
      assert Metrics.get(:cov_hist_float_extremes) == %{count: 2, sum: 2.0, min: 0.5, max: 1.5}
    end

    test "reset clears all counters, gauges and histograms" do
      assert :ok = Metrics.inc(:cov_reset_counter, 5)
      assert :ok = Metrics.set(:cov_reset_gauge, 8)
      assert :ok = Metrics.observe(:cov_reset_hist, 4)
      assert :ok = Metrics.reset()
      assert Metrics.get(:cov_reset_counter) == nil
      assert Metrics.get(:cov_reset_gauge) == nil
      assert Metrics.get(:cov_reset_hist) == nil
    end

    test "concurrent init after deletion always succeeds" do
      on_exit(fn -> restore_metrics_table() end)

      for _ <- 1..200 do
        delete_table(@metrics_table)

        results =
          Enum.map(1..4, fn _ -> Task.async(fn -> Metrics.init() end) end)
          |> Enum.map(&Task.await/1)

        assert Enum.all?(results, &(&1 == :ok))
      end

      restore_metrics_table()
      assert :ok = Metrics.inc(:cov_after_init_race)
      assert Metrics.get(:cov_after_init_race) == 1
    end
  end

  describe "Transport local and remote edges" do
    test "monitor, call, send_rpc and cast report :noproc for a missing local process" do
      missing = {unique_atom("cov_missing_local"), node()}

      assert {:error, :noproc} = Transport.monitor(missing)
      assert {:error, :noproc} = Transport.call(missing, :hello_cov, 200)
      assert {:error, :noproc} = Transport.send_rpc(missing, %{})
      assert {:error, :noproc} = Transport.cast(missing, :hello_cov)
    end

    test "monitor returns a reference for a live local process" do
      name = unique_atom("cov_monitored")
      pid = spawn(fn -> Process.sleep(:infinity) end)
      Process.register(pid, name)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      reference = Transport.monitor({name, node()})
      assert is_reference(reference)
      assert true = Process.demonitor(reference, [:flush])
    end

    test "call to a nonexistent remote node returns a staged :nodedown error quickly" do
      # :rpc.call/5 returns {:badrpc, :nodedown} as a value; Transport unwraps
      # it to {:error, :nodedown} (defect fix, task 8.5/D2).
      dest =
        {unique_atom("cov_no_such_server"), String.to_atom("cov_no_such_#{unique()}@127.0.0.1")}

      {elapsed_us, result} =
        :timer.tc(fn -> Transport.call(dest, :hello_cov, 1_000) end)

      assert elapsed_us < 1_000_000
      assert result == {:error, :nodedown}
    end

    test "send_rpc and cast to a nonexistent remote node return :ok (reconnection-on-send design)" do
      # Remote sends intentionally auto-connect on send (reconnection-on-RPC);
      # delivery to a nonexistent peer is best-effort and callers retry on
      # their own schedule. The :noconnect fail-fast variant was tried and
      # reverted: it broke auto-connect used by the distributed flow (D3).
      dest =
        {unique_atom("cov_no_such_send"), String.to_atom("cov_no_such_#{unique()}@127.0.0.1")}

      assert :ok = Transport.send_rpc(dest, %{})
      assert :ok = Transport.cast(dest, :hello_cov)
    end

    test "send_rpc and cast return {:error, :badarg} for a malformed remote destination" do
      dest = {123, String.to_atom("cov_no_such_#{unique()}@127.0.0.1")}

      log =
        capture_log([level: :debug], fn ->
          assert {:error, :badarg} = Transport.send_rpc(dest, %{})
          assert {:error, :badarg} = Transport.cast(dest, :hello_cov)
        end)

      assert log =~ "send to {123"
    end

    test "monitor of a remote node returns a reference when distribution is alive" do
      started? = ensure_node_started()

      dest =
        {unique_atom("cov_remote_monitor"), String.to_atom("cov_absent_#{unique()}@127.0.0.1")}

      assert is_reference(Transport.monitor(dest))
      if started?, do: stop_node_if_alive()
    end

    test "handle_node_up/down tolerate a missing :ra_state table" do
      # Restore by restarting the app (which recreates :ra_state owned by
      # the Root supervisor) rather than a long-lived holder table: a
      # holder table would leak stale entries into later tests.
      on_exit(fn -> restart_raft_ex_app() end)
      delete_table(:ra_state)

      assert :ok = Transport.handle_node_up(:"cov_fake_node_#{unique()}@nohost")
      assert :ok = Transport.handle_node_down(:"cov_fake_node_#{unique()}@nohost")

      restart_raft_ex_app()
      assert :ets.whereis(:ra_state) != :undefined
      assert :ok = Transport.handle_node_up(:"cov_fake_node_#{unique()}@nohost")
    end
  end

  describe "Distribution and ClusterSetup distribution errors" do
    test "Distribution.start starts a hidden node when distribution is stopped" do
      ensure_node_stopped()
      on_exit(fn -> stop_node_if_alive() end)

      log =
        capture_log(fn ->
          assert is_pid(Distribution.start(cookie: :cov_cookie))
        end)

      assert log =~ "started hidden node"
      assert Node.alive?()
    end

    test "Distribution.start returns :ok when distribution is already started" do
      _started? = ensure_node_started()
      assert :ok = Distribution.start(cookie: :cov_cookie)
      assert Node.alive?()
    end

    test "Distribution.connect_to_seeds skips seeds when the node is not alive" do
      ensure_node_stopped()

      log =
        capture_log(fn ->
          assert [] = Distribution.connect_to_seeds([:"cov_peer_#{unique()}@127.0.0.1"])
        end)

      assert log =~ "node not alive"
    end

    test "ClusterSetup.start_distribution starts hidden distribution and returns its pid" do
      ensure_node_stopped()
      on_exit(fn -> stop_node_if_alive() end)

      assert is_pid(ClusterSetup.start_distribution(:cov_cookie))
      assert Node.alive?()
    end

    test "ClusterSetup.setup with only absent nodes fails staged without local servers" do
      ensure_node_stopped()
      on_exit(fn -> stop_node_if_alive() end)
      data_dir = RaftEx.TestSupport.tmp_dir("cov_cluster_setup_err")

      assert {:error, {:startup, :no_local_servers}} =
               ClusterSetup.setup(
                 unique_atom("cov_setup_cluster"),
                 {:machine, RaftEx.TestSupport.EchoMachine, %{}},
                 [
                   %{node: String.to_atom("cov_absent_#{unique()}@127.0.0.1"), data_dir: data_dir}
                 ],
                 []
               )
    end
  end

  describe "SystemsSupervisor shutdown races" do
    test "stop_system is a no-op while the supervisor is absent during shutdown" do
      name = unique_atom("cov_stop_absent")
      snapshot = running_system_configs()
      root_pid = Process.whereis(Root)
      sup_pid = Process.whereis(SystemsSupervisor)
      assert is_pid(root_pid)
      assert is_pid(sup_pid)

      :persistent_term.put({:"$ra_system_pid", name}, self())
      :persistent_term.put({:"$ra_system", name}, %{name: name})

      on_exit(fn ->
        _ = safe_sys_resume(root_pid)
        _ = wait_for(fn -> Process.whereis(SystemsSupervisor) != nil end)
        _ = restore_running_systems(snapshot)
      end)

      assert :sys.suspend(root_pid) == :ok
      Process.exit(sup_pid, :kill)
      assert wait_for(fn -> Process.whereis(SystemsSupervisor) == nil end)

      assert :ok = SystemsSupervisor.stop_system(name)
      assert :persistent_term.get({:"$ra_system_pid", name}, nil) == nil
      assert :persistent_term.get({:"$ra_system", name}, nil) == nil

      assert :sys.resume(root_pid) == :ok
      assert wait_for(fn -> Process.whereis(SystemsSupervisor) != nil end)

      results = restore_running_systems(snapshot)
      if snapshot != [], do: assert(Enum.all?(results, &match?({:ok, _}, &1)))
    end

    test "stop_system without a stored pid currently leaves the child running" do
      {name, config} = unique_system_config()
      {:ok, pid} = SystemsSupervisor.start_system(config)
      assert Process.alive?(pid)

      on_exit(fn ->
        if Process.alive?(pid) do
          :persistent_term.put({:"$ra_system_pid", name}, pid)
          _ = SystemsSupervisor.stop_system(name)
        end

        :persistent_term.erase({:"$ra_system_pid", name})
        :persistent_term.erase({:"$ra_system", name})
      end)

      :persistent_term.erase({:"$ra_system_pid", name})
      assert :ok = SystemsSupervisor.stop_system(name)
      # Current bug: the fallback lookup by child id misses because
      # DynamicSupervisor reports every child id as :undefined.
      assert Process.alive?(pid)

      :persistent_term.put({:"$ra_system_pid", name}, pid)
      assert :ok = SystemsSupervisor.stop_system(name)
      assert wait_for(fn -> not Process.alive?(pid) end)
    end
  end

  describe "ServerSupSupervisor persist and probe edges" do
    test "start_server_rpc still starts the server when persisting its config fails" do
      original_data_dir = Application.get_env(:raft_ex, :data_dir)
      data_dir = RaftEx.TestSupport.tmp_dir("cov_server_sup_persist")

      on_exit(fn ->
        RaftEx.App.System.stop_default()
        :persistent_term.erase({:"$ra_system", :default})
        restore_app_env(:data_dir, original_data_dir)
      end)

      RaftEx.App.System.stop_default()
      :persistent_term.erase({:"$ra_system", :default})
      assert :ok = RaftEx.start_in(data_dir)

      name = unique_atom("cov_persist_server")
      sid = {name, node()}
      good_uid = RaftEx.new_uid("cov-persist-#{unique()}")

      config = %{
        id: sid,
        uid: good_uid,
        cluster_name: unique_atom("cov_persist_cluster"),
        log_init_args: %{uid: good_uid},
        initial_members: [sid],
        machine:
          {:machine, RaftEx.Domain.Machine.Simple,
           %{simple_fun: fn _cmd, state -> state end, initial_state: 0}}
      }

      bad_uid = "../../../../../../../dev/null/cov_persist_bad_#{unique()}"

      log =
        capture_log(fn ->
          assert {:ok, sup_pid} = ServerSupSupervisor.start_server_rpc(:default, bad_uid, config)
          assert is_pid(sup_pid)
          assert :ok = ServerSupSupervisor.stop_server(:default, sid)
          assert wait_for(fn -> not Process.alive?(sup_pid) end)
        end)

      assert log =~ "Failed to persist server config"
    end

    test "stop_server_rpc tolerates a child supervisor exiting during the probe" do
      system = unique_atom("cov_probe_system")
      srv_sup = unique_atom("cov_probe_server_sup")

      :persistent_term.put({:"$ra_system", system}, %{name: system, names: %{server_sup: srv_sup}})

      on_exit(fn ->
        :persistent_term.erase({:"$ra_system", system})
        if Process.whereis(srv_sup), do: safe_gen_stop(Process.whereis(srv_sup))
      end)

      {:ok, _dyn_pid} = DynamicSupervisor.start_link(name: srv_sup)

      {:ok, fake_pid} =
        DynamicSupervisor.start_child(srv_sup, %{
          id: :cov_fake_probe_child,
          start: {RaftEx.CoverageClosureAppInfra.FakeProbeChild, :start_link, []},
          type: :supervisor,
          restart: :temporary
        })

      assert Process.alive?(fake_pid)
      assert :ok = ServerSupSupervisor.stop_server_rpc(system, unique_atom("cov_probe_ra"))
      assert wait_for(fn -> not Process.alive?(fake_pid) end)
    end
  end

  describe "Mix.RaftEx.Cluster task" do
    setup do
      original = Mix.shell()
      :persistent_term.put(:coverage_closure_mix_shell_pid, self())
      Mix.shell(RaftEx.CoverageClosureAppInfra.MixShell)

      on_exit(fn ->
        Mix.shell(original)
        :persistent_term.erase(:coverage_closure_mix_shell_pid)
      end)

      :ok
    end

    test "connect reports a reachable seed node" do
      started? = ensure_node_started()
      Node.set_cookie(:nocookie)

      peer_name = "covmixpeer#{unique()}@127.0.0.1"
      peer_node = String.to_atom(peer_name)
      erl = System.find_executable("erl")
      assert is_binary(erl)

      port =
        Port.open(
          {:spawn_executable, erl},
          [
            :binary,
            args: [
              "-setcookie",
              Atom.to_string(Node.get_cookie()),
              "-name",
              peer_name,
              "-noshell",
              "-eval",
              "io:format(\"READY~n\"), receive after infinity -> ok end."
            ]
          ]
        )

      os_pid = Port.info(port)[:os_pid]
      assert is_integer(os_pid)

      on_exit(fn ->
        kill_os_pid(os_pid)
        safe_port_close(port)
        _ = Node.disconnect(peer_node)
        if started?, do: stop_node_if_alive()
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

      ClusterTask.run(["connect", peer_name])

      assert_receive {:mix_shell, :info, [message]}, 5_000
      assert message =~ "Connected to:"
      assert message =~ peer_name

      assert_receive {:mix_shell, :info, [message]}, 5_000
      assert message =~ "Cluster nodes:"

      kill_os_pid(os_pid)
      safe_port_close(port)
      _ = Node.disconnect(peer_node)
      assert wait_for(fn -> peer_node not in Node.list() end)
    end

    test "status raises a Mix.Error (not MatchError) when the application cannot start" do
      assert {:ok, _started} = Application.ensure_all_started(:raft_ex)

      on_exit(fn -> restart_raft_ex_app() end)

      assert :ok = Application.stop(:raft_ex)
      for table <- app_tables(), do: delete_table(table)
      :ets.new(:ra_state, [:named_table, :public, :set])

      assert_raise Mix.Error, fn -> ClusterTask.run(["status"]) end

      # Remove the bare test-owned table and let on_exit's robust
      # restart (stop -> wait -> delete -> start) rebuild a clean app.
      delete_table(:ra_state)
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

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
    if :ets.whereis(table) != :undefined do
      try do
        :ets.delete(table)
      rescue
        ArgumentError -> :ok
      end
    end

    :ok
  end

  defp restore_metrics_table do
    delete_table(@metrics_table)

    spawn(fn ->
      Metrics.init()
      Process.sleep(:infinity)
    end)

    assert wait_for(fn -> :ets.whereis(@metrics_table) != :undefined end)
    :ok
  end

  defp restore_ra_state_table do
    delete_table(:ra_state)

    spawn(fn ->
      :ets.new(:ra_state, [:named_table, :public, {:write_concurrency, true}])
      Process.sleep(:infinity)
    end)

    assert wait_for(fn -> :ets.whereis(:ra_state) != :undefined end)
    :ok
  end

  defp ensure_node_started do
    if Node.alive?() do
      false
    else
      {:ok, _pid} = Node.start(String.to_atom("cov_closure_#{unique()}@127.0.0.1"))
      true
    end
  end

  defp ensure_node_stopped do
    stop_node_if_alive()
    assert wait_for(fn -> not Node.alive?() end)
    :ok
  end

  defp stop_node_if_alive do
    if Node.alive?(), do: Node.stop()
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

  defp restart_raft_ex_app do
    # Robust restart: a bare ensure_all_started is a no-op when the app is
    # already running (leaving deleted tables missing), so stop first and
    # wait for the old Root supervisor to exit before starting again.
    _ = Application.stop(:raft_ex)
    _ = wait_for(fn -> Process.whereis(Root) == nil end, 100)
    for table <- app_tables(), do: delete_table(table)
    {:ok, _started} = Application.ensure_all_started(:raft_ex)
    assert wait_for(fn -> :ets.whereis(:ra_state) != :undefined end, 100)
    :ok
  end

  defp restore_app_env(key, nil), do: Application.delete_env(:raft_ex, key)
  defp restore_app_env(key, value), do: Application.put_env(:raft_ex, key, value)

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

  defp kill_os_pid(os_pid) do
    try do
      System.cmd("kill", [Integer.to_string(os_pid)])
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

    :ok
  end

  defp safe_gen_stop(pid) do
    try do
      GenServer.stop(pid)
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end

    :ok
  end

  defp safe_sys_resume(pid) when is_pid(pid) do
    try do
      :sys.resume(pid)
    rescue
      _ -> :ok
    catch
      _, _ -> :ok
    end
  end

  defp safe_sys_resume(_pid), do: :ok

  defp running_system_configs do
    child_pids =
      SystemsSupervisor
      |> DynamicSupervisor.which_children()
      |> MapSet.new(fn {_id, pid, _type, _modules} -> pid end)

    :persistent_term.get()
    |> Enum.flat_map(fn
      {{:"$ra_system_pid", name}, pid} when is_atom(name) ->
        if MapSet.member?(child_pids, pid) do
          case :persistent_term.get({:"$ra_system", name}, nil) do
            config when is_map(config) -> [config]
            _ -> []
          end
        else
          []
        end

      _other ->
        []
    end)
  end

  defp restore_running_systems(configs) do
    Enum.map(configs, fn config ->
      try do
        SystemsSupervisor.start_system(config)
      rescue
        _ -> {:error, :raised}
      catch
        _, reason -> {:error, reason}
      end
    end)
  end

  defp unique_system_config do
    name = unique_atom("cov_sys_sup")
    data_dir = RaftEx.TestSupport.tmp_dir("cov_systems_supervisor")
    base = RaftEx.App.System.default_config()

    config = %{
      base
      | name: name,
        data_dir: data_dir,
        wal_data_dir: data_dir,
        names: RaftEx.App.System.derive_names(name)
    }

    {name, config}
  end
end
