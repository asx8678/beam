defmodule Beam.Sandbox.LinuxBackend.Confinement do
  @moduledoc false
  alias Beam.Sandbox.LinuxBackend.Execution
  alias Beam.Sandbox.LinuxBackend.Isolation
  alias Beam.Redactor
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.RunResult
  @profile "ex_sandbox_bwrap_offline"
  @table :beam_linux_backend_runs
  @default_limits %{
    wall_timeout_sec: 120,
    cpu_millicores: 2_000,
    memory_mb: 2_048,
    max_pids: 256,
    max_output_bytes: 262_144
  }

  def execute_confined(spec, report, paths, exec_cmd, bins, opts) do
    limits = Map.merge(@default_limits, spec.limits || %{})
    max_output_bytes = limits.max_output_bytes
    timeout_ms = Keyword.get(opts, :timeout_ms, limits.wall_timeout_sec * 1_000)

    cmd_runner =
      Keyword.get(opts, :cmd_runner, &Isolation.default_cmd_runner/3)

    ex_sandbox_record = %ExSandbox.Sandbox{
      id: spec.execution_id,
      owner_ref: spec.run_id || "beam",
      template_ref: @profile,
      cpu_limit: limits.cpu_millicores,
      memory_limit_mb: limits.memory_mb,
      workspace_path: paths.work_dir,
      service_port: nil,
      extra_service_ports: []
    }

    started_at = DateTime.utc_now()
    started_mono = System.monotonic_time(:millisecond)

    # Zero shell interpolation and hard byte-capped host stderr file on disk.
    stderr_disk_cap = max_output_bytes * 2

    wrapper_args =
      Execution.build_bounded_stderr_wrapper_args(
        paths.stderr_path,
        stderr_disk_cap,
        exec_cmd.cmd,
        exec_cmd.args
      )

    port =
      Port.open({:spawn_executable, bins.sh}, [
        :binary,
        :exit_status,
        :use_stdio,
        :hide,
        {:args, wrapper_args}
      ])

    os_pid =
      case Port.info(port, :os_pid) do
        {:os_pid, pid} -> pid
        _ -> nil
      end

    entry = %{
      execution_id: spec.execution_id,
      scope_unit: exec_cmd.scope_unit,
      scope_mode: exec_cmd.scope_mode,
      work_dir: paths.work_dir,
      stderr_path: paths.stderr_path,
      os_pid: os_pid,
      runner_pid: self(),
      cancelled: false
    }

    :ets.insert(@table, {spec.execution_id, entry})

    timer_ref = Process.send_after(self(), {:wall_timeout, spec.execution_id}, timeout_ms)

    {outcome, exit_code, raw_stdout} =
      collect_port_output(port, spec.execution_id, [], 0, max_output_bytes * 2)

    Process.cancel_timer(timer_ref)

    # Ensure process group / cgroup scope is terminated unconditionally
    if outcome in [:timed_out, :cancelled] do
      Isolation.safe_close_port(port)
    end

    kill_scope_and_pid(entry, cmd_runner)

    raw_stderr =
      Isolation.read_bounded_file(
        paths.stderr_path,
        max_output_bytes * 2
      )

    # Remove ephemeral work dir and stderr capture files BEFORE verifying cleanup
    _ = File.rm_rf(paths.work_dir)
    _ = File.rm(paths.stderr_path)
    _ = File.rm("#{paths.stderr_path}.rc")

    {:ok, cleanup_receipt} =
      Execution.verify_cleanup(spec.execution_id, opts)

    stdout_redacted = Redactor.redact_and_truncate(raw_stdout, max_output_bytes)
    stderr_redacted = Redactor.redact_and_truncate(raw_stderr, max_output_bytes)

    finished_at = DateTime.utc_now()
    duration_ms = max(System.monotonic_time(:millisecond) - started_mono, 0)

    final_status =
      case outcome do
        :exited when exit_code == 0 -> :passed
        :exited -> :failed
        :timed_out -> :timed_out
        :cancelled -> :cancelled
      end

    telemetry_outcome =
      if cleanup_receipt.cleaned?, do: :ok, else: {:error, :cleanup_verification_failed}

    ExSandbox.Telemetry.hardening_verified(
      Beam.Sandbox.LinuxBackend,
      ex_sandbox_record,
      telemetry_outcome,
      %{
        profile: @profile,
        scope_unit: exec_cmd.scope_unit,
        memory_mb: limits.memory_mb,
        cpu_millicores: limits.cpu_millicores,
        max_pids: limits.max_pids,
        network: :none
      }
    )

    {:ok,
     %RunResult{
       execution_id: spec.execution_id,
       status: final_status,
       exit_code: exit_code,
       stdout: stdout_redacted.content,
       stderr: stderr_redacted.content,
       stdout_truncated: stdout_redacted.was_truncated,
       stderr_truncated: stderr_redacted.was_truncated,
       duration_ms: duration_ms,
       cleanup_receipt: cleanup_receipt,
       reason: if(final_status in [:timed_out, :cancelled], do: final_status, else: nil),
       runner: Beam.Sandbox.LinuxBackend,
       profile: @profile,
       environment_digest: report.environment_digest,
       started_at: started_at,
       finished_at: finished_at,
       metadata: %{scope_unit: exec_cmd.scope_unit, hardening_tier: report.hardening_tier}
     }}
  end

  defp collect_port_output(port, execution_id, chunks, acc_bytes, hard_cap) do
    receive do
      {^port, {:data, data}} ->
        if acc_bytes < hard_cap do
          remaining = hard_cap - acc_bytes
          kept = if byte_size(data) > remaining, do: binary_part(data, 0, remaining), else: data

          collect_port_output(
            port,
            execution_id,
            [kept | chunks],
            acc_bytes + byte_size(kept),
            hard_cap
          )
        else
          collect_port_output(port, execution_id, chunks, acc_bytes, hard_cap)
        end

      {^port, {:exit_status, code}} ->
        {:exited, code, chunks |> Enum.reverse() |> IO.iodata_to_binary()}

      {:wall_timeout, ^execution_id} ->
        {:timed_out, nil, chunks |> Enum.reverse() |> IO.iodata_to_binary()}

      {:cancel_execution, ^execution_id} ->
        {:cancelled, nil, chunks |> Enum.reverse() |> IO.iodata_to_binary()}
    end
  end

  def kill_scope_and_pid(entry, cmd_runner) do
    scope_unit = entry[:scope_unit]
    scope_mode = entry[:scope_mode] || :user
    os_pid = entry[:os_pid]

    if is_binary(scope_unit) do
      systemctl = System.find_executable("systemctl")

      if is_binary(systemctl) do
        mode_args = if scope_mode == :user, do: ["--user"], else: []

        _ =
          cmd_runner.(systemctl, mode_args ++ ["kill", "--signal=SIGKILL", scope_unit],
            stderr_to_stdout: true
          )

        _ = cmd_runner.(systemctl, mode_args ++ ["stop", scope_unit], stderr_to_stdout: true)

        _ =
          cmd_runner.(systemctl, mode_args ++ ["reset-failed", scope_unit],
            stderr_to_stdout: true
          )
      end
    end

    if is_integer(os_pid) and os_pid > 0 do
      kill_bin = System.find_executable("kill") || "/bin/kill"
      _ = cmd_runner.(kill_bin, ["-9", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    :ok
  end

  def inspect_scope_cleanup(entry, cmd_runner, find_exe) do
    scope_unit = entry[:scope_unit]
    scope_mode = entry[:scope_mode] || :user
    systemctl = find_exe.("systemctl")

    cond do
      not is_binary(scope_unit) or scope_unit == "" ->
        {false, [], :missing_scope_unit}

      not is_binary(systemctl) ->
        {false, [], :systemctl_unavailable}

      true ->
        mode_args = if scope_mode == :user, do: ["--user"], else: []

        case cmd_runner.(
               systemctl,
               mode_args ++
                 [
                   "show",
                   "-p",
                   "LoadState",
                   "-p",
                   "ActiveState",
                   "-p",
                   "MainPID",
                   "-p",
                   "TasksCurrent",
                   scope_unit
                 ],
               stderr_to_stdout: true
             ) do
          {output, 0} ->
            props = Isolation.parse_systemd_props(output)
            load_state = Map.get(props, "LoadState", "")
            active = Map.get(props, "ActiveState", "")

            main_pid_res =
              Isolation.parse_nonneg_int_strict(Map.get(props, "MainPID"))

            tasks_raw = Map.get(props, "TasksCurrent")
            tasks_res = Isolation.parse_nonneg_int_strict(tasks_raw)

            unloaded_clean? =
              load_state == "not-found" and active in ["inactive", ""] and
                main_pid_res == {:ok, 0} and tasks_raw in [nil, "", "0", "[not set]"]

            explicit_clean? =
              active in ["inactive", "failed"] and main_pid_res == {:ok, 0} and
                tasks_res == {:ok, 0}

            cond do
              unloaded_clean? or explicit_clean? ->
                {true, [], nil}

              active == "deactivating" ->
                pids = extract_positive_pid(main_pid_res)
                {false, pids, :scope_still_deactivating}

              main_pid_res == :error or (tasks_res == :error and not unloaded_clean?) ->
                pids = extract_positive_pid(main_pid_res)
                {false, pids, :unverified_cgroup_state}

              true ->
                pids = extract_positive_pid(main_pid_res)
                {false, pids, {:scope_not_cleaned, active}}
            end

          {_output, code} ->
            {false, [], {:systemctl_show_failed, code}}
        end
    end
  end

  def os_pid_alive?(os_pid, cmd_runner, find_exe) when is_integer(os_pid) and os_pid > 0 do
    kill_bin = find_exe.("kill") || "/bin/kill"

    case cmd_runner.(kill_bin, ["-0", Integer.to_string(os_pid)], stderr_to_stdout: true) do
      {_out, 0} -> true
      _ -> false
    end
  end

  def os_pid_alive?(_os_pid, _cmd_runner, _find_exe), do: false

  defp extract_positive_pid({:ok, pid}) when is_integer(pid) and pid > 0, do: [pid]

  defp extract_positive_pid(_), do: []

  def verify_offline_egress_policy do
    host_aliases = ExSandbox.Egress.HostAliases.detect()

    case ExSandbox.Egress.Allowlist.parse([], host_aliases) do
      {:ok, []} -> :ok
      {:error, reason} -> {:error, {:egress_policy_verification_failed, reason}}
    end
  end

  def ensure_report_available(%CapabilityReport{available?: true}, _spec), do: :ok

  def ensure_report_available(%CapabilityReport{} = report, spec) do
    ex_sandbox_record = %ExSandbox.Sandbox{
      id: spec.execution_id,
      owner_ref: spec.run_id || "beam",
      template_ref: @profile
    }

    missing =
      [
        %ExSandbox.Capability{
          name: :filesystem_confinement,
          available?: report.userns_ok,
          detail: report.message
        },
        %ExSandbox.Capability{
          name: :network_restriction,
          available?: report.netns_ok,
          detail: report.message
        },
        %ExSandbox.Capability{
          name: :resource_limits,
          available?: report.cgroup_v2_ok,
          detail: report.message
        }
      ]
      |> Enum.reject(& &1.available?)

    ExSandbox.Telemetry.capability_unavailable(
      Beam.Sandbox.LinuxBackend,
      ex_sandbox_record,
      missing
    )

    {:error, {:isolation_unavailable, report.reason || :linux_isolation_unavailable}}
  end
end
