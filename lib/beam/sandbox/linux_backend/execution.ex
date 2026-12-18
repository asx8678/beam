defmodule Beam.Sandbox.LinuxBackend.Execution do
  @moduledoc false
  alias Beam.Sandbox.LinuxBackend.Confinement
  alias Beam.Sandbox.LinuxBackend.HostProbes
  alias Beam.Sandbox.LinuxBackend.Isolation
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.CleanupReceipt
  alias Beam.Sandbox.Runner.RunSpec
  @profile "ex_sandbox_bwrap_offline"
  @table :beam_linux_backend_runs
  @execution_id_regex ~r/\A[A-Za-z0-9][A-Za-z0-9_-]{0,127}\z/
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

  def capabilities(opts \\ []) do
    os_type = Keyword.get(opts, :os_type, :os.type())
    host_os = Isolation.format_os(os_type)
    ex_sandbox_vsn = Isolation.ex_sandbox_version()

    cond do
      Isolation.docker_requested?(opts) ->
        {:ok,
         Isolation.blocked_report(
           host_os,
           ex_sandbox_vsn,
           :docker_explicitly_excluded,
           "Blocked: Docker is explicitly excluded from Beam sandbox execution."
         )}

      os_type != {:unix, :linux} ->
        {:ok,
         Isolation.blocked_report(
           host_os,
           ex_sandbox_vsn,
           :not_linux_host,
           "Blocked — Fail-Closed: LinuxBackend requires a Linux host (detected #{host_os})."
         )}

      true ->
        probe_linux_host(host_os, ex_sandbox_vsn, opts)
    end
  end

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

  def ensure_table do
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

  def valid_execution_id?(id) when is_binary(id), do: Regex.match?(@execution_id_regex, id)

  def valid_execution_id?(_), do: false

  def build_bwrap_args(%RunSpec{} = spec, paths, opts \\ []) when is_map(paths) do
    file_exists? = Keyword.get(opts, :file_exists?, &File.exists?/1)
    runtime_paths = Keyword.get(opts, :runtime_ro_paths, @runtime_ro_paths)

    with :ok <- Isolation.reject_docker_spec(spec),
         :ok <- Isolation.ensure_offline_network(spec),
         {:ok, {cmd, cmd_args}} <-
           Isolation.normalize_command(spec.command),
         {:ok, source_binds} <-
           Isolation.build_optional_ro_bind(
             spec.source_path,
             "/work/source",
             opts
           ),
         {:ok, deps_binds} <-
           Isolation.build_optional_ro_bind(
             spec.deps_path,
             "/work/deps",
             opts
           ),
         {:ok, fixture_args} <-
           Isolation.build_fixture_ro_binds(spec.fixtures || [], opts),
         {:ok, env_args} <- Isolation.build_sanitized_env_args(spec.env) do
      ro_runtime =
        runtime_paths
        |> Enum.filter(file_exists?)
        |> Enum.flat_map(&["--ro-bind", &1, &1])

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

  def build_execution_command(%RunSpec{} = spec, paths, opts \\ []) do
    bwrap_bin = Keyword.get(opts, :bwrap_bin, "/usr/bin/bwrap")
    systemd_run_bin = Keyword.get(opts, :systemd_run_bin, "/usr/bin/systemd-run")
    scope_mode = Keyword.get(opts, :scope_mode, :user)

    execution_id =
      spec.execution_id || Isolation.generate_execution_id()

    with :ok <- Isolation.validate_execution_id(execution_id),
         scope_unit =
           Isolation.sanitize_scope_unit("beam-sbx-#{execution_id}"),
         {:ok, bwrap_args} <- build_bwrap_args(spec, paths, opts) do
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

  def build_bounded_stderr_wrapper_args(stderr_path, max_stderr_bytes, cmd, args)
      when is_binary(stderr_path) and is_integer(max_stderr_bytes) and max_stderr_bytes > 0 and
             is_binary(cmd) and is_list(args) do
    rc_path = "#{stderr_path}.rc"

    script =
      ~S[err="$1"; cap="$2"; rcfile="$3"; shift 3; ] <>
        ~S[( exec 3>&1; ( "$@" 2>&1 1>&3; printf '%s' "$?" > "$rcfile" ) | ( head -c "$cap" > "$err"; cat > /dev/null ) ); ] <>
        ~S[rc=$(cat "$rcfile" 2>/dev/null || echo 1); rm -f "$rcfile"; exit "$rc"]

    ["-c", script, "_", stderr_path, Integer.to_string(max_stderr_bytes), rc_path, cmd | args]
  end

  # ---------------------------------------------------------------------------
  # Live Linux Execution, Cancellation & Confirmed Cleanup
  # ---------------------------------------------------------------------------

  def run_check(%RunSpec{} = spec, opts \\ []) do
    ensure_table()

    execution_id =
      spec.execution_id || Isolation.generate_execution_id()

    spec = %{spec | execution_id: execution_id}

    with :ok <- Isolation.validate_execution_id(execution_id),
         :ok <- Isolation.reject_docker_spec(spec),
         :ok <- Isolation.ensure_offline_network(spec),
         {:ok, %CapabilityReport{} = report} <- capabilities(opts),
         :ok <- Confinement.ensure_report_available(report, spec),
         :ok <- Confinement.verify_offline_egress_policy(),
         :ok <-
           Isolation.verify_fixture_digests(spec.fixtures || [], opts),
         {:ok, bins} <- Isolation.resolve_linux_binaries(opts),
         {:ok, paths} <-
           Isolation.create_ephemeral_workspace(execution_id, opts),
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
      Confinement.execute_confined(
        spec,
        report,
        paths,
        exec_cmd,
        bins,
        opts
      )
    end
  end

  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    ensure_table()

    cmd_runner =
      Keyword.get(opts, :cmd_runner, &Isolation.default_cmd_runner/3)

    case :ets.lookup(@table, execution_id) do
      [{^execution_id, entry}] ->
        :ets.insert(@table, {execution_id, Map.put(entry, :cancelled, true)})

        if is_pid(entry[:runner_pid]) and Process.alive?(entry[:runner_pid]) do
          send(entry[:runner_pid], {:cancel_execution, execution_id})
        end

        Confinement.kill_scope_and_pid(entry, cmd_runner)
        :ok

      [] ->
        {:error, :execution_not_found}
    end
  end

  def verify_cleanup(execution_id, opts \\ []) when is_binary(execution_id) do
    ensure_table()

    cmd_runner =
      Keyword.get(opts, :cmd_runner, &Isolation.default_cmd_runner/3)

    find_exe = Keyword.get(opts, :find_executable, &System.find_executable/1)

    case :ets.lookup(@table, execution_id) do
      [{^execution_id, entry}] ->
        work_dir = entry[:work_dir]
        stderr_path = entry[:stderr_path]
        work_dir_removed? = is_binary(work_dir) and not File.exists?(work_dir)
        stderr_removed? = is_nil(stderr_path) or not File.exists?(stderr_path)

        {cgroup_cleaned?, scope_pids, scope_reason} =
          Confinement.inspect_scope_cleanup(entry, cmd_runner, find_exe)

        os_pid = entry[:os_pid]

        os_pid_still_alive? =
          Confinement.os_pid_alive?(os_pid, cmd_runner, find_exe)

        remaining_pids =
          if os_pid_still_alive? and is_integer(os_pid) and os_pid > 0 do
            Enum.uniq([os_pid | scope_pids])
          else
            scope_pids
          end

        processes_terminated? =
          cgroup_cleaned? and remaining_pids == [] and not os_pid_still_alive?

        cleaned? = work_dir_removed? and stderr_removed? and processes_terminated?

        reason =
          cond do
            cleaned? -> nil
            not work_dir_removed? -> :work_dir_still_exists
            not stderr_removed? -> :stderr_file_still_exists
            os_pid_still_alive? -> {:os_pid_still_alive, os_pid}
            not is_nil(scope_reason) -> scope_reason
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
        # Fail closed: missing tracking record for a launched execution cannot prove cleanup
        {:ok,
         %CleanupReceipt{
           execution_id: execution_id,
           cleaned?: false,
           work_dir: nil,
           work_dir_removed?: false,
           processes_terminated?: false,
           remaining_pids: [],
           cgroup_cleaned?: false,
           reason: :missing_execution_tracking_record,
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

    cmd_runner =
      Keyword.get(opts, :cmd_runner, &Isolation.default_cmd_runner/3)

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

    {bwrap_ok, bwrap_version} =
      HostProbes.probe_bwrap_version(bwrap_bin, cmd_runner)

    userns_ok =
      bwrap_ok and HostProbes.probe_bwrap_userns(bwrap_bin, cmd_runner)

    netns_ok =
      userns_ok and
        HostProbes.probe_bwrap_offline_netns(bwrap_bin, cmd_runner)

    {cgroup_v2_ok, scope_mode} =
      HostProbes.probe_cgroup_v2(
        systemd_run_bin,
        file_exists?,
        cmd_runner
      )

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
          runner: inspect(Beam.Sandbox.LinuxBackend),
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
       runner: Beam.Sandbox.LinuxBackend,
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
           else:
             "Blocked — Fail-Closed: partial or missing Linux confinement (#{inspect(reason)})"
         ),
       checked_at: DateTime.utc_now()
     }}
  end
end
