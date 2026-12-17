defmodule Beam.Sandbox.LinuxBackend do
  @moduledoc """
  Fail-closed Linux execution backend composing:
  - Bubblewrap (`bwrap`) with `--unshare-all`, `--unshare-net`,
    `--die-with-parent`, `--new-session`, `--clearenv`, read-only source/deps/
    fixtures bind mounts, and a disposable `0700` writable workspace.
  - cgroup v2 resource enforcement via `systemd-run --user --scope` (or
    `systemd-run --scope`) setting `MemoryMax`, `MemorySwapMax=0`, `CPUQuota`,
    `TasksMax`, and `KillMode=control-group` BEFORE the first instruction.
  - Verified public `ex_sandbox 1.6.0` APIs ONLY (`ExSandbox.capabilities/0`,
    `ExSandbox.Capability`, `ExSandbox.Hardening.tier/0`, `ExSandbox.Sandbox`,
    `ExSandbox.Egress.Allowlist.parse/2`, `ExSandbox.Egress.HostAliases.detect/0`,
    `ExSandbox.Telemetry.hardening_verified/4` and
    `ExSandbox.Telemetry.capability_unavailable/3`).

  Safety invariants:
  - **Docker is explicitly excluded** — Docker mechanisms are never invoked and
    any Docker configuration is refused with `{:error, :docker_explicitly_excluded}`.
  - **Partial confinement is refused** — if the host is not Linux, or if
    `bwrap`, unprivileged userns, offline netns (`--unshare-net`), cgroups v2,
    or required `ExSandbox` host capabilities fail preflight, execution is
    unconditionally refused.
  - **Bounded, redacted output** — stdout and stderr pass through
    `Beam.Redactor.redact_and_truncate/2`.
  - **Confirmed cleanup** — after completion, cancellation, or timeout, the
    cgroup scope is killed, the ephemeral directory is removed, and
    `verify_cleanup/2` confirms zero remaining processes and deleted workspace.
  """

  alias Beam.Redactor
  alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunResult, RunSpec}

  @profile "ex_sandbox_bwrap_offline"
  @table :beam_linux_backend_runs
  @default_work_root "/var/tmp/beam_runs"
  @default_limits %{
    wall_timeout_sec: 120,
    cpu_millicores: 2_000,
    memory_mb: 2_048,
    max_pids: 256,
    max_output_bytes: 262_144
  }

  @runtime_ro_paths [
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/etc/alternatives",
    "/etc/ld.so.cache",
    "/etc/ld.so.conf",
    "/etc/ld.so.conf.d"
  ]

  @allowed_env_keys MapSet.new(["PATH", "HOME", "TMPDIR", "MIX_ENV", "MIX_OFFLINE", "LANG", "LC_ALL"])

  @default_env [
    {"PATH", "/usr/local/bin:/usr/bin:/bin"},
    {"HOME", "/work/home"},
    {"TMPDIR", "/work/tmp"},
    {"MIX_ENV", "test"},
    {"MIX_OFFLINE", "true"},
    {"LANG", "C.UTF-8"},
    {"LC_ALL", "C.UTF-8"}
  ]

  # ---------------------------------------------------------------------------
  # Preflight & Capabilities (Fail-Closed)
  # ---------------------------------------------------------------------------

  @doc """
  Probes the Linux host for all required isolation primitives (`bwrap`,
  unprivileged namespaces, offline `--unshare-net`, cgroup v2 `systemd-run`
  scope, and public `ExSandbox` capabilities/hardening tier).

  Refuses partial confinement: `available?` is `true` ONLY when EVERY required
  isolation layer passes.
  """
  @spec capabilities(keyword()) :: {:ok, CapabilityReport.t()}
  def capabilities(opts \\ []) do
    os_type = Keyword.get(opts, :os_type, :os.type())
    host_os = format_os(os_type)
    ex_sandbox_vsn = ex_sandbox_version()

    cond do
      docker_requested?(opts) ->
        {:ok,
         blocked_report(
           host_os,
           ex_sandbox_vsn,
           :docker_explicitly_excluded,
           "Blocked: Docker is explicitly excluded from Beam sandbox execution."
         )}

      os_type != {:unix, :linux} ->
        {:ok,
         blocked_report(
           host_os,
           ex_sandbox_vsn,
           :not_linux_host,
           "Blocked — Fail-Closed: LinuxBackend requires a Linux host (detected #{host_os})."
         )}

      true ->
        probe_linux_host(host_os, ex_sandbox_vsn, opts)
    end
  end

  @doc """
  `Beam.Preflight`-compatible preflight entry point.
  """
  @spec preflight(keyword()) :: {:ok, map()} | {:error, term()}
  def preflight(opts \\ []) do
    {:ok, %CapabilityReport{} = report} = capabilities(opts)

    if report.available? do
      {:ok, Map.from_struct(report)}
    else
      {:error, report.reason || :linux_isolation_unavailable}
    end
  end

  # ---------------------------------------------------------------------------
  # Pure Command Construction (Testable on macOS and Linux)
  # ---------------------------------------------------------------------------

  @doc """
  Builds the Bubblewrap (`bwrap`) argv list for an offline, read-only-inputs,
  disposable-workspace sandbox execution.
  """
  @spec build_bwrap_args(RunSpec.t(), map(), keyword()) :: {:ok, [String.t()]} | {:error, term()}
  def build_bwrap_args(%RunSpec{} = spec, paths, opts \\ []) when is_map(paths) do
    file_exists? = Keyword.get(opts, :file_exists?, &File.exists?/1)
    runtime_paths = Keyword.get(opts, :runtime_ro_paths, @runtime_ro_paths)

    with :ok <- reject_docker_spec(spec),
         :ok <- ensure_offline_network(spec),
         {:ok, {cmd, cmd_args}} <- normalize_command(spec.command),
         {:ok, fixture_args} <- build_fixture_ro_binds(spec.fixtures || []),
         {:ok, env_args} <- build_sanitized_env_args(spec.env) do
      ro_runtime =
        runtime_paths
        |> Enum.filter(file_exists?)
        |> Enum.flat_map(&["--ro-bind", &1, &1])

      source_binds =
        case spec.source_path do
          path when is_binary(path) and path != "" -> ["--ro-bind", path, "/work/source"]
          _ -> []
        end

      deps_binds =
        case spec.deps_path do
          path when is_binary(path) and path != "" -> ["--ro-bind", path, "/work/deps"]
          _ -> []
        end

      tmp_dir = Map.fetch!(paths, :tmp_dir)
      home_dir = Map.fetch!(paths, :home_dir)
      chdir = spec.working_dir || "/work/source"

      args =
        [
          "--unshare-all",
          "--unshare-net",
          "--die-with-parent",
          "--new-session",
          "--clearenv"
        ] ++
          ro_runtime ++
          [
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--tmpfs",
            "/tmp"
          ] ++
          source_binds ++
          deps_binds ++
          fixture_args ++
          [
            "--bind",
            tmp_dir,
            "/work/tmp",
            "--bind",
            home_dir,
            "/work/home",
            "--chdir",
            chdir
          ] ++
          env_args ++
          ["--", cmd | cmd_args]

      {:ok, args}
    end
  end

  @doc """
  Builds the `systemd-run` cgroup v2 scope wrapper argv applied BEFORE the
  first instruction of `bwrap`.
  """
  @spec build_systemd_run_args(String.t(), map(), String.t(), [String.t()], :user | :system) ::
          [String.t()]
  def build_systemd_run_args(scope_unit, limits, bwrap_bin, bwrap_args, scope_mode \\ :user)
      when is_binary(scope_unit) and is_map(limits) and is_binary(bwrap_bin) and
             is_list(bwrap_args) do
    merged = Map.merge(@default_limits, limits)
    memory_mb = max(merged.memory_mb, 16)
    cpu_quota_pct = max(div(merged.cpu_millicores, 10), 10)
    max_pids = max(merged.max_pids, 16)

    mode_flags =
      case scope_mode do
        :user -> ["--user", "--scope"]
        :system -> ["--scope"]
      end

    mode_flags ++
      [
        "--quiet",
        "--collect",
        "--unit",
        scope_unit,
        "-p",
        "MemoryMax=#{memory_mb}M",
        "-p",
        "MemorySwapMax=0",
        "-p",
        "CPUQuota=#{cpu_quota_pct}%",
        "-p",
        "TasksMax=#{max_pids}",
        "-p",
        "KillMode=control-group",
        "-p",
        "SendSIGKILL=yes",
        "--",
        bwrap_bin | bwrap_args
      ]
  end

  @doc """
  Builds the complete `systemd-run` + `bwrap` execution command envelope.
  """
  @spec build_execution_command(RunSpec.t(), map(), keyword()) ::
          {:ok,
           %{
             cmd: String.t(),
             args: [String.t()],
             scope_unit: String.t(),
             scope_mode: :user | :system,
             work_dir: String.t()
           }}
          | {:error, term()}
  def build_execution_command(%RunSpec{} = spec, paths, opts \\ []) do
    bwrap_bin = Keyword.get(opts, :bwrap_bin, "/usr/bin/bwrap")
    systemd_run_bin = Keyword.get(opts, :systemd_run_bin, "/usr/bin/systemd-run")
    scope_mode = Keyword.get(opts, :scope_mode, :user)
    execution_id = spec.execution_id || generate_execution_id()
    scope_unit = sanitize_scope_unit("beam-sbx-#{execution_id}")

    with {:ok, bwrap_args} <- build_bwrap_args(spec, paths, opts) do
      systemd_args =
        build_systemd_run_args(scope_unit, spec.limits || %{}, bwrap_bin, bwrap_args, scope_mode)

      {:ok,
       %{
         cmd: systemd_run_bin,
         args: systemd_args,
         scope_unit: scope_unit,
         scope_mode: scope_mode,
         work_dir: Map.fetch!(paths, :work_dir)
       }}
    end
  end

  # ---------------------------------------------------------------------------
  # Live Linux Execution, Cancellation & Confirmed Cleanup
  # ---------------------------------------------------------------------------

  @doc """
  Executes `spec` inside an offline Linux Bubblewrap + cgroup v2 sandbox,
  enforcing preflight verification, read-only fixture digest verification,
  wall-clock timeout, bounded redaction via `Beam.Redactor`, and confirmed
  temp-dir + process-group cleanup.
  """
  @spec run_check(RunSpec.t(), keyword()) :: {:ok, RunResult.t()} | {:error, term()}
  def run_check(%RunSpec{} = spec, opts \\ []) do
    ensure_table()
    execution_id = spec.execution_id || generate_execution_id()
    spec = %{spec | execution_id: execution_id}

    with :ok <- reject_docker_spec(spec),
         :ok <- ensure_offline_network(spec),
         {:ok, %CapabilityReport{} = report} <- capabilities(opts),
         :ok <- ensure_report_available(report, spec),
         :ok <- verify_offline_egress_policy(),
         :ok <- verify_fixture_digests(spec.fixtures || []),
         {:ok, bins} <- resolve_linux_binaries(opts),
         {:ok, paths} <- create_ephemeral_workspace(execution_id, opts),
         {:ok, exec_cmd} <-
           build_execution_command(
             spec,
             paths,
             Keyword.merge(opts,
               bwrap_bin: bins.bwrap,
               systemd_run_bin: bins.systemd_run,
               scope_mode: bins.scope_mode
             )
           ) do
      execute_confined(spec, report, paths, exec_cmd, bins, opts)
    end
  end

  @doc """
  Cancels an active Linux sandbox execution by sending a cancel signal to its
  supervising runner process and issuing `SIGKILL` to its systemd cgroup scope.
  """
  @spec cancel(String.t(), keyword()) :: :ok | {:error, term()}
  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    ensure_table()
    cmd_runner = Keyword.get(opts, :cmd_runner, &default_cmd_runner/3)

    case :ets.lookup(@table, execution_id) do
      [{^execution_id, entry}] ->
        :ets.insert(@table, {execution_id, Map.put(entry, :cancelled, true)})

        if is_pid(entry[:runner_pid]) and Process.alive?(entry[:runner_pid]) do
          send(entry[:runner_pid], {:cancel_execution, execution_id})
        end

        kill_scope_and_pid(entry, cmd_runner)
        :ok

      [] ->
        {:error, :execution_not_found}
    end
  end

  @doc """
  Verifies that the ephemeral work directory is deleted and zero processes
  remain in the execution's cgroup scope.
  """
  @spec verify_cleanup(String.t(), keyword()) :: {:ok, CleanupReceipt.t()}
  def verify_cleanup(execution_id, opts \\ []) when is_binary(execution_id) do
    ensure_table()
    cmd_runner = Keyword.get(opts, :cmd_runner, &default_cmd_runner/3)

    case :ets.lookup(@table, execution_id) do
      [{^execution_id, entry}] ->
        work_dir = entry[:work_dir]
        stderr_path = entry[:stderr_path]
        work_dir_removed? = is_nil(work_dir) or not File.exists?(work_dir)
        stderr_removed? = is_nil(stderr_path) or not File.exists?(stderr_path)
        {cgroup_cleaned?, remaining_pids} = inspect_scope_cleanup(entry, cmd_runner)
        processes_terminated? = cgroup_cleaned? and remaining_pids == []
        cleaned? = work_dir_removed? and stderr_removed? and processes_terminated?

        reason =
          cond do
            cleaned? -> nil
            not work_dir_removed? -> :work_dir_still_exists
            not stderr_removed? -> :stderr_file_still_exists
            true -> {:processes_remaining, remaining_pids}
          end

        {:ok,
         %CleanupReceipt{
           execution_id: execution_id,
           cleaned?: cleaned?,
           work_dir: work_dir,
           work_dir_removed?: work_dir_removed?,
           processes_terminated?: processes_terminated?,
           remaining_pids: remaining_pids,
           cgroup_cleaned?: cgroup_cleaned?,
           reason: reason,
           verified_at: DateTime.utc_now()
         }}

      [] ->
        {:ok,
         %CleanupReceipt{
           execution_id: execution_id,
           cleaned?: true,
           work_dir: nil,
           work_dir_removed?: true,
           processes_terminated?: true,
           remaining_pids: [],
           cgroup_cleaned?: true,
           reason: :unknown_or_already_cleaned,
           verified_at: DateTime.utc_now()
         }}
    end
  end

  # ---------------------------------------------------------------------------
  # Linux Capability Probing (Verified ex_sandbox 1.6.0 Public APIs + Live OS Probes)
  # ---------------------------------------------------------------------------

  defp probe_linux_host(host_os, ex_sandbox_vsn, opts) do
    find_exe = Keyword.get(opts, :find_executable, &System.find_executable/1)
    file_exists? = Keyword.get(opts, :file_exists?, &File.exists?/1)
    cmd_runner = Keyword.get(opts, :cmd_runner, &default_cmd_runner/3)

    ex_caps =
      case Keyword.get(opts, :ex_sandbox_capabilities_fn) do
        fun when is_function(fun, 0) -> fun.()
        _ -> ExSandbox.capabilities()
      end

    hardening_tier =
      case Keyword.get(opts, :hardening_tier_fn) do
        fun when is_function(fun, 0) -> fun.()
        _ -> ExSandbox.Hardening.tier()
      end

    bwrap_bin = find_exe.("bwrap")
    systemd_run_bin = find_exe.("systemd-run")

    {bwrap_ok, bwrap_version} = probe_bwrap_version(bwrap_bin, cmd_runner)
    userns_ok = bwrap_ok and probe_bwrap_userns(bwrap_bin, cmd_runner)
    netns_ok = userns_ok and probe_bwrap_offline_netns(bwrap_bin, cmd_runner)

    {cgroup_v2_ok, scope_mode} =
      probe_cgroup_v2(systemd_run_bin, file_exists?, cmd_runner)

    missing_ex_caps =
      [:filesystem_confinement, :resource_limits, :memory_cap, :cpu_cap]
      |> Enum.reject(fn cap_name ->
        Enum.any?(ex_caps, fn
          %{name: ^cap_name, available?: true} -> true
          _ -> false
        end)
      end)

    ex_caps_ok = missing_ex_caps == []
    all_ok = bwrap_ok and userns_ok and netns_ok and cgroup_v2_ok and ex_caps_ok

    reason =
      cond do
        not bwrap_ok -> :bwrap_unavailable
        not userns_ok -> :userns_unavailable
        not netns_ok -> :netns_unavailable
        not cgroup_v2_ok -> :cgroup_v2_unavailable
        not ex_caps_ok -> {:ex_sandbox_capabilities_unavailable, missing_ex_caps}
        true -> nil
      end

    serialized_ex_caps =
      Enum.map(ex_caps, fn
        %ExSandbox.Capability{} = c ->
          %{name: c.name, available?: c.available?, detail: c.detail}

        other when is_map(other) ->
          other
      end)

    digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{
          runner: inspect(__MODULE__),
          profile: @profile,
          host_os: host_os,
          bwrap_version: bwrap_version,
          ex_sandbox_version: ex_sandbox_vsn,
          hardening_tier: hardening_tier,
          userns_ok: userns_ok,
          netns_ok: netns_ok,
          cgroup_v2_ok: cgroup_v2_ok,
          scope_mode: scope_mode,
          ex_caps_ok: ex_caps_ok
        })
      )
      |> Base.encode16(case: :lower)

    {:ok,
     %CapabilityReport{
       runner: __MODULE__,
       available?: all_ok,
       status: if(all_ok, do: :ok, else: :blocked),
       profile: @profile,
       host_os: host_os,
       host_fallback_allowed: false,
       docker_excluded: true,
       bwrap_version: bwrap_version,
       ex_sandbox_version: ex_sandbox_vsn,
       hardening_tier: hardening_tier,
       userns_ok: userns_ok,
       netns_ok: netns_ok,
       cgroup_v2_ok: cgroup_v2_ok,
       ex_sandbox_capabilities: serialized_ex_caps,
       environment_digest: digest,
       reason: reason,
       message:
         if(all_ok,
           do: "Linux ExSandbox + Bubblewrap + cgroups v2 verified (#{bwrap_version})",
           else: "Blocked — Fail-Closed: partial or missing Linux confinement (#{inspect(reason)})"
         ),
       checked_at: DateTime.utc_now()
     }}
  end

  defp probe_bwrap_version(nil, _cmd_runner), do: {false, nil}

  defp probe_bwrap_version(bwrap_bin, cmd_runner) do
    case cmd_runner.(bwrap_bin, ["--version"], stderr_to_stdout: true) do
      {out, 0} -> {true, out |> String.trim() |> Redactor.redact()}
      _ -> {false, nil}
    end
  end

  defp probe_bwrap_userns(bwrap_bin, cmd_runner) do
    args = [
      "--unshare-all",
      "--unshare-net",
      "--new-session",
      "--die-with-parent",
      "--clearenv",
      "--ro-bind",
      "/",
      "/",
      "--",
      "/bin/true"
    ]

    case cmd_runner.(bwrap_bin, args, stderr_to_stdout: true) do
      {_out, 0} -> true
      _ -> false
    end
  end

  defp probe_bwrap_offline_netns(bwrap_bin, cmd_runner) do
    # Inside --unshare-net, /proc/net/route has only the header line (<= 1 line),
    # confirming zero outbound routes exist. Mount `/` ro BEFORE `--proc /proc`.
    args = [
      "--unshare-all",
      "--unshare-net",
      "--new-session",
      "--die-with-parent",
      "--clearenv",
      "--ro-bind",
      "/",
      "/",
      "--proc",
      "/proc",
      "--",
      "/bin/sh",
      "-c",
      "test \"$(wc -l < /proc/net/route)\" -le 1"
    ]

    case cmd_runner.(bwrap_bin, args, stderr_to_stdout: true) do
      {_out, 0} -> true
      _ -> false
    end
  end

  defp probe_cgroup_v2(nil, _file_exists?, _cmd_runner), do: {false, nil}

  defp probe_cgroup_v2(systemd_run_bin, file_exists?, cmd_runner) do
    if not file_exists?.("/sys/fs/cgroup/cgroup.controllers") do
      {false, nil}
    else
      cond do
        match?(
          {_, 0},
          cmd_runner.(
            systemd_run_bin,
            ["--user", "--scope", "--quiet", "-p", "MemoryMax=64M", "--", "/bin/true"],
            stderr_to_stdout: true
          )
        ) ->
          {true, :user}

        match?(
          {_, 0},
          cmd_runner.(
            systemd_run_bin,
            ["--scope", "--quiet", "-p", "MemoryMax=64M", "--", "/bin/true"],
            stderr_to_stdout: true
          )
        ) ->
          {true, :system}

        true ->
          {false, nil}
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Execution Internals
  # ---------------------------------------------------------------------------

  defp execute_confined(spec, report, paths, exec_cmd, bins, opts) do
    limits = Map.merge(@default_limits, spec.limits || %{})
    max_output_bytes = limits.max_output_bytes
    timeout_ms = Keyword.get(opts, :timeout_ms, limits.wall_timeout_sec * 1_000)
    cmd_runner = Keyword.get(opts, :cmd_runner, &default_cmd_runner/3)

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

    # Zero shell interpolation: stderr file and target executable + args are passed
    # purely as positional parameters ("$@") and replaced via `exec`.
    wrapper_args = [
      "-c",
      "err=\"$1\"; shift; exec \"$@\" 2>\"$err\"",
      "_",
      paths.stderr_path,
      exec_cmd.cmd | exec_cmd.args
    ]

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
      safe_close_port(port)
    end

    kill_scope_and_pid(entry, cmd_runner)

    raw_stderr = read_bounded_file(paths.stderr_path, max_output_bytes * 2)

    # Remove ephemeral work dir and stderr capture file BEFORE verifying cleanup
    _ = File.rm_rf(paths.work_dir)
    _ = File.rm(paths.stderr_path)

    {:ok, cleanup_receipt} = verify_cleanup(spec.execution_id, opts)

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
      __MODULE__,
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
       runner: __MODULE__,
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
          collect_port_output(port, execution_id, [kept | chunks], acc_bytes + byte_size(kept), hard_cap)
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

  defp kill_scope_and_pid(entry, cmd_runner) do
    scope_unit = entry[:scope_unit]
    scope_mode = entry[:scope_mode] || :user
    os_pid = entry[:os_pid]

    if is_binary(scope_unit) do
      systemctl = System.find_executable("systemctl")

      if is_binary(systemctl) do
        mode_args = if scope_mode == :user, do: ["--user"], else: []
        _ = cmd_runner.(systemctl, mode_args ++ ["kill", "--signal=SIGKILL", scope_unit], stderr_to_stdout: true)
        _ = cmd_runner.(systemctl, mode_args ++ ["stop", scope_unit], stderr_to_stdout: true)
        _ = cmd_runner.(systemctl, mode_args ++ ["reset-failed", scope_unit], stderr_to_stdout: true)
      end
    end

    if is_integer(os_pid) and os_pid > 0 do
      kill_bin = System.find_executable("kill") || "/bin/kill"
      _ = cmd_runner.(kill_bin, ["-9", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    :ok
  end

  defp inspect_scope_cleanup(entry, cmd_runner) do
    scope_unit = entry[:scope_unit]
    scope_mode = entry[:scope_mode] || :user
    systemctl = System.find_executable("systemctl")

    if is_binary(scope_unit) and is_binary(systemctl) do
      mode_args = if scope_mode == :user, do: ["--user"], else: []

      case cmd_runner.(
             systemctl,
             mode_args ++ ["show", "-p", "ActiveState", "-p", "MainPID", "-p", "TasksCurrent", scope_unit],
             stderr_to_stdout: true
           ) do
        {output, 0} ->
          props = parse_systemd_props(output)
          active = Map.get(props, "ActiveState", "inactive")
          main_pid = parse_int(Map.get(props, "MainPID", "0"))
          tasks = parse_int(Map.get(props, "TasksCurrent", "0"))

          if active in ["inactive", "failed", "deactivating", ""] and tasks == 0 and main_pid == 0 do
            {true, []}
          else
            pids = if main_pid > 0, do: [main_pid], else: []
            {false, pids}
          end

        _ ->
          # Unit no longer exists / unloaded
          {true, []}
      end
    else
      {true, []}
    end
  end

  defp verify_offline_egress_policy do
    host_aliases = ExSandbox.Egress.HostAliases.detect()

    case ExSandbox.Egress.Allowlist.parse([], host_aliases) do
      {:ok, []} -> :ok
      {:error, reason} -> {:error, {:egress_policy_verification_failed, reason}}
    end
  end

  defp ensure_report_available(%CapabilityReport{available?: true}, _spec), do: :ok

  defp ensure_report_available(%CapabilityReport{} = report, spec) do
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

    ExSandbox.Telemetry.capability_unavailable(__MODULE__, ex_sandbox_record, missing)
    {:error, {:isolation_unavailable, report.reason || :linux_isolation_unavailable}}
  end

  defp resolve_linux_binaries(opts) do
    find_exe = Keyword.get(opts, :find_executable, &System.find_executable/1)
    file_exists? = Keyword.get(opts, :file_exists?, &File.exists?/1)
    cmd_runner = Keyword.get(opts, :cmd_runner, &default_cmd_runner/3)

    bwrap = find_exe.("bwrap")
    systemd_run = find_exe.("systemd-run")
    sh = find_exe.("sh") || "/bin/sh"
    {cgroup_ok, scope_mode} = probe_cgroup_v2(systemd_run, file_exists?, cmd_runner)

    cond do
      is_nil(bwrap) -> {:error, {:isolation_unavailable, :bwrap_unavailable}}
      not cgroup_ok -> {:error, {:isolation_unavailable, :cgroup_v2_unavailable}}
      true -> {:ok, %{bwrap: bwrap, systemd_run: systemd_run, sh: sh, scope_mode: scope_mode}}
    end
  end

  defp create_ephemeral_workspace(execution_id, opts) do
    work_root = Keyword.get(opts, :work_root, @default_work_root)
    safe_id = String.replace(execution_id, ~r/[^A-Za-z0-9._-]/, "_")
    work_dir = Path.join(work_root, safe_id)
    tmp_dir = Path.join(work_dir, "tmp")
    home_dir = Path.join(work_dir, "home")
    stderr_path = Path.join(work_root, "#{safe_id}.stderr")

    with :ok <- File.mkdir_p(work_root),
         :ok <- File.mkdir_p(tmp_dir),
         :ok <- File.mkdir_p(home_dir),
         :ok <- File.chmod(work_dir, 0o700),
         :ok <- File.write(stderr_path, ""),
         :ok <- File.chmod(stderr_path, 0o600) do
      {:ok, %{work_dir: work_dir, tmp_dir: tmp_dir, home_dir: home_dir, stderr_path: stderr_path}}
    end
  end

  defp verify_fixture_digests(fixtures) do
    Enum.reduce_while(fixtures, :ok, fn fixture, :ok ->
      host_path = Map.get(fixture, :host_path) || Map.get(fixture, "host_path")
      expected_sha = Map.get(fixture, :sha256) || Map.get(fixture, "sha256")

      cond do
        not is_binary(host_path) or not File.exists?(host_path) ->
          {:halt, {:error, {:fixture_missing, host_path}}}

        is_binary(expected_sha) ->
          case File.read(host_path) do
            {:ok, bytes} ->
              actual = :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower)

              if actual == String.downcase(expected_sha) do
                {:cont, :ok}
              else
                {:halt, {:error, {:fixture_digest_mismatch, host_path}}}
              end

            {:error, reason} ->
              {:halt, {:error, {:fixture_unreadable, host_path, reason}}}
          end

        true ->
          {:cont, :ok}
      end
    end)
  end

  defp build_fixture_ro_binds(fixtures) do
    Enum.reduce_while(fixtures, {:ok, []}, fn fixture, {:ok, acc} ->
      host_path = Map.get(fixture, :host_path) || Map.get(fixture, "host_path")
      mount_as = Map.get(fixture, :mount_as) || Map.get(fixture, "mount_as")

      cond do
        not is_binary(host_path) or host_path == "" ->
          {:halt, {:error, :invalid_fixture_host_path}}

        not is_binary(mount_as) or not String.starts_with?(mount_as, "/work/fixtures/") or
            String.contains?(mount_as, ["..", "\0"]) ->
          {:halt, {:error, {:invalid_fixture_mount_path, mount_as}}}

        true ->
          {:cont, {:ok, acc ++ ["--ro-bind", host_path, mount_as]}}
      end
    end)
  end

  defp build_sanitized_env_args(nil), do: build_sanitized_env_args([])

  defp build_sanitized_env_args(env) when is_map(env) do
    env |> Enum.map(fn {k, v} -> {to_string(k), to_string(v)} end) |> build_sanitized_env_args()
  end

  defp build_sanitized_env_args(env) when is_list(env) do
    merged =
      Enum.reduce(env, Map.new(@default_env), fn
        {k, v}, acc ->
          key = to_string(k)

          if MapSet.member?(@allowed_env_keys, key) do
            Map.put(acc, key, to_string(v))
          else
            acc
          end

        _, acc ->
          acc
      end)

    # Always force offline isolation defaults regardless of caller overrides
    enforced =
      merged
      |> Map.put("HOME", "/work/home")
      |> Map.put("TMPDIR", "/work/tmp")
      |> Map.put("MIX_OFFLINE", "true")

    args =
      enforced
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.flat_map(fn {k, v} -> ["--setenv", k, v] end)

    {:ok, args}
  end

  defp normalize_command({cmd, args}) when is_binary(cmd) and cmd != "" and is_list(args) do
    {:ok, {cmd, Enum.map(args, &to_string/1)}}
  end

  defp normalize_command([cmd | args]) when is_binary(cmd) and cmd != "" do
    {:ok, {cmd, Enum.map(args, &to_string/1)}}
  end

  defp normalize_command(_), do: {:error, :invalid_command}

  defp reject_docker_spec(%RunSpec{profile: profile, metadata: meta}) do
    profile_str = to_string(profile || "") |> String.downcase()
    mech_str = to_string(Map.get(meta || %{}, :mechanism) || "") |> String.downcase()

    if String.contains?(profile_str, "docker") or String.contains?(mech_str, "docker") do
      {:error, :docker_explicitly_excluded}
    else
      :ok
    end
  end

  defp ensure_offline_network(%RunSpec{network: network}) when network in [nil, :none], do: :ok
  defp ensure_offline_network(_), do: {:error, :non_offline_network_prohibited}

  defp docker_requested?(opts) do
    Enum.any?([opts[:profile], opts[:mechanism], opts[:backend]], fn
      nil -> false
      val -> val |> to_string() |> String.downcase() |> String.contains?("docker")
    end)
  end

  defp blocked_report(host_os, ex_sandbox_vsn, reason, message) do
    digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{
          runner: inspect(__MODULE__),
          profile: @profile,
          host_os: host_os,
          ex_sandbox_version: ex_sandbox_vsn,
          status: "blocked",
          reason: inspect(reason)
        })
      )
      |> Base.encode16(case: :lower)

    %CapabilityReport{
      runner: __MODULE__,
      available?: false,
      status: :blocked,
      profile: @profile,
      host_os: host_os,
      host_fallback_allowed: false,
      docker_excluded: true,
      bwrap_version: nil,
      ex_sandbox_version: ex_sandbox_vsn,
      hardening_tier: nil,
      userns_ok: false,
      netns_ok: false,
      cgroup_v2_ok: false,
      ex_sandbox_capabilities: [],
      environment_digest: digest,
      reason: reason,
      message: message,
      checked_at: DateTime.utc_now()
    }
  end

  defp read_bounded_file(path, max_bytes) do
    case File.open(path, [:read, :binary]) do
      {:ok, fd} ->
        try do
          case IO.binread(fd, max_bytes) do
            data when is_binary(data) -> data
            _ -> ""
          end
        after
          File.close(fd)
        end

      _ ->
        ""
    end
  end

  defp safe_close_port(port) do
    if Port.info(port) != nil do
      Port.close(port)
    end
  rescue
    ArgumentError -> :ok
  end

  defp parse_systemd_props(output) do
    output
    |> String.split("\n", trim: true)
    |> Enum.reduce(%{}, fn line, acc ->
      case String.split(line, "=", parts: 2) do
        [k, v] -> Map.put(acc, String.trim(k), String.trim(v))
        _ -> acc
      end
    end)
  end

  defp parse_int(str) do
    case Integer.parse(str) do
      {n, _} -> n
      :error -> 0
    end
  end

  defp sanitize_scope_unit(name) do
    String.replace(name, ~r/[^A-Za-z0-9._-]/, "-")
  end

  defp generate_execution_id do
    "sbx_#{System.unique_integer([:positive, :monotonic])}_#{:crypto.strong_rand_bytes(4) |> Base.encode16(case: :lower)}"
  end

  defp default_cmd_runner(bin, args, opts) do
    System.cmd(bin, args, opts)
  rescue
    _ -> {"", 127}
  end

  defp format_os({family, name}), do: "#{family}/#{name}"
  defp format_os(other), do: inspect(other)

  defp ex_sandbox_version do
    case Application.spec(:ex_sandbox, :vsn) do
      vsn when is_list(vsn) -> List.to_string(vsn)
      _ -> nil
    end
  end

  defp ensure_table do
    case :ets.whereis(@table) do
      :undefined ->
        try do
          :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
        rescue
          ArgumentError -> @table
        end

      tid ->
        tid
    end
  end
end
