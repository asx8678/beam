defmodule Beam.Sandbox.LinuxBackend.Isolation do
  @moduledoc false
  alias Beam.Sandbox.LinuxBackend.Execution
  alias Beam.Sandbox.LinuxBackend.HostProbes
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.RunSpec
  @profile "ex_sandbox_bwrap_offline"
  @default_work_root "/var/tmp/beam_runs"
  @allowed_env_keys MapSet.new([
                      "PATH",
                      "HOME",
                      "TMPDIR",
                      "MIX_ENV",
                      "MIX_OFFLINE",
                      "LANG",
                      "LC_ALL"
                    ])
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

  def resolve_linux_binaries(opts) do
    find_exe = Keyword.get(opts, :find_executable, &System.find_executable/1)
    file_exists? = Keyword.get(opts, :file_exists?, &File.exists?/1)
    cmd_runner = Keyword.get(opts, :cmd_runner, &default_cmd_runner/3)

    bwrap = find_exe.("bwrap")
    systemd_run = find_exe.("systemd-run")
    sh = find_exe.("sh") || "/bin/sh"

    {cgroup_ok, scope_mode} =
      HostProbes.probe_cgroup_v2(systemd_run, file_exists?, cmd_runner)

    cond do
      is_nil(bwrap) -> {:error, {:isolation_unavailable, :bwrap_unavailable}}
      not cgroup_ok -> {:error, {:isolation_unavailable, :cgroup_v2_unavailable}}
      true -> {:ok, %{bwrap: bwrap, systemd_run: systemd_run, sh: sh, scope_mode: scope_mode}}
    end
  end

  def create_ephemeral_workspace(execution_id, opts) do
    with :ok <- validate_execution_id(execution_id) do
      work_root = Keyword.get(opts, :work_root, @default_work_root) |> Path.expand()
      work_dir = Path.join(work_root, execution_id)
      expanded_work_dir = Path.expand(work_dir)

      if not String.starts_with?(expanded_work_dir, work_root <> "/") do
        {:error, :invalid_execution_id}
      else
        tmp_dir = Path.join(expanded_work_dir, "tmp")
        home_dir = Path.join(expanded_work_dir, "home")
        stderr_path = Path.join(work_root, "#{execution_id}.stderr")

        with :ok <- File.mkdir_p(work_root),
             :ok <- File.mkdir_p(tmp_dir),
             :ok <- File.mkdir_p(home_dir),
             :ok <- File.chmod(expanded_work_dir, 0o700),
             :ok <- File.write(stderr_path, ""),
             :ok <- File.chmod(stderr_path, 0o600) do
          {:ok,
           %{
             work_dir: expanded_work_dir,
             tmp_dir: tmp_dir,
             home_dir: home_dir,
             stderr_path: stderr_path
           }}
        end
      end
    end
  end

  def verify_fixture_digests(fixtures, opts) do
    Enum.reduce_while(fixtures, :ok, fn fixture, :ok ->
      host_path = Map.get(fixture, :host_path) || Map.get(fixture, "host_path")
      expected_sha = Map.get(fixture, :sha256) || Map.get(fixture, "sha256")

      cond do
        not is_binary(host_path) or host_path == "" ->
          {:halt, {:error, {:fixture_missing, host_path}}}

        not Policy.valid_sha256?(expected_sha) ->
          {:halt, {:error, {:missing_fixture_sha256, host_path}}}

        true ->
          with {:ok, canonical_path} <- Policy.validate_host_mount_path(host_path, opts),
               {:ok, %File.Stat{type: :regular}} <- File.lstat(canonical_path),
               {:ok, bytes} <- File.read(canonical_path) do
            actual = :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower)

            if actual == String.downcase(String.trim(expected_sha)) do
              {:cont, :ok}
            else
              {:halt, {:error, {:fixture_digest_mismatch, host_path}}}
            end
          else
            {:ok, %File.Stat{type: other}} ->
              {:halt, {:error, {:fixture_not_regular_file, host_path, other}}}

            {:error, :enoent} ->
              {:halt, {:error, {:fixture_missing, host_path}}}

            {:error, reason} ->
              {:halt, {:error, {:fixture_unreadable, host_path, reason}}}
          end
      end
    end)
  end

  def build_optional_ro_bind(nil, _mount_point, _opts), do: {:ok, []}

  def build_optional_ro_bind("", _mount_point, _opts), do: {:ok, []}

  def build_optional_ro_bind(path, mount_point, opts) when is_binary(path) do
    case Policy.validate_host_mount_path(path, opts) do
      {:ok, canonical} -> {:ok, ["--ro-bind", canonical, mount_point]}
      {:error, reason} -> {:error, reason}
    end
  end

  def build_optional_ro_bind(_, _mount_point, _opts), do: {:error, :invalid_host_mount_path}

  def build_fixture_ro_binds(fixtures, opts) do
    Enum.reduce_while(fixtures, {:ok, []}, fn fixture, {:ok, acc} ->
      host_path = Map.get(fixture, :host_path) || Map.get(fixture, "host_path")
      mount_as = Map.get(fixture, :mount_as) || Map.get(fixture, "mount_as")
      expected_sha = Map.get(fixture, :sha256) || Map.get(fixture, "sha256")

      cond do
        not is_binary(host_path) or host_path == "" ->
          {:halt, {:error, :invalid_fixture_host_path}}

        not Policy.valid_sha256?(expected_sha) ->
          {:halt, {:error, {:missing_fixture_sha256, host_path}}}

        not is_binary(mount_as) or not String.starts_with?(mount_as, "/work/fixtures/") or
            String.contains?(mount_as, ["..", "\0"]) ->
          {:halt, {:error, {:invalid_fixture_mount_path, mount_as}}}

        true ->
          case Policy.validate_host_mount_path(host_path, opts) do
            {:ok, canonical} ->
              {:cont, {:ok, acc ++ ["--ro-bind", canonical, mount_as]}}

            {:error, reason} ->
              {:halt, {:error, reason}}
          end
      end
    end)
  end

  def validate_execution_id(id) do
    if Execution.valid_execution_id?(id),
      do: :ok,
      else: {:error, :invalid_execution_id}
  end

  def build_sanitized_env_args(nil), do: build_sanitized_env_args([])

  def build_sanitized_env_args(env) when is_map(env) do
    env |> Enum.map(fn {k, v} -> {to_string(k), to_string(v)} end) |> build_sanitized_env_args()
  end

  def build_sanitized_env_args(env) when is_list(env) do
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

  def normalize_command({cmd, args}) when is_binary(cmd) and cmd != "" and is_list(args) do
    {:ok, {cmd, Enum.map(args, &to_string/1)}}
  end

  def normalize_command([cmd | args]) when is_binary(cmd) and cmd != "" do
    {:ok, {cmd, Enum.map(args, &to_string/1)}}
  end

  def normalize_command(_), do: {:error, :invalid_command}

  def reject_docker_spec(%RunSpec{profile: profile, metadata: meta}) do
    profile_str = to_string(profile || "") |> String.downcase()
    mech_str = to_string(Map.get(meta || %{}, :mechanism) || "") |> String.downcase()

    if String.contains?(profile_str, "docker") or String.contains?(mech_str, "docker") do
      {:error, :docker_explicitly_excluded}
    else
      :ok
    end
  end

  def ensure_offline_network(%RunSpec{network: network}) when network in [nil, :none], do: :ok

  def ensure_offline_network(_), do: {:error, :non_offline_network_prohibited}

  def docker_requested?(opts) do
    Enum.any?([opts[:profile], opts[:mechanism], opts[:backend]], fn
      nil -> false
      val -> val |> to_string() |> String.downcase() |> String.contains?("docker")
    end)
  end

  def blocked_report(host_os, ex_sandbox_vsn, reason, message) do
    digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{
          runner: inspect(Beam.Sandbox.LinuxBackend),
          profile: @profile,
          host_os: host_os,
          ex_sandbox_version: ex_sandbox_vsn,
          status: "blocked",
          reason: inspect(reason)
        })
      )
      |> Base.encode16(case: :lower)

    %CapabilityReport{
      runner: Beam.Sandbox.LinuxBackend,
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

  def read_bounded_file(path, max_bytes) do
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

  def safe_close_port(port) do
    if Port.info(port) != nil do
      Port.close(port)
    end
  rescue
    ArgumentError -> :ok
  end

  def parse_systemd_props(output) do
    output
    |> String.split("\n", trim: true)
    |> Enum.reduce(%{}, fn line, acc ->
      case String.split(line, "=", parts: 2) do
        [k, v] -> Map.put(acc, String.trim(k), String.trim(v))
        _ -> acc
      end
    end)
  end

  def parse_nonneg_int_strict(str) when is_binary(str) do
    trimmed = String.trim(str)

    case Integer.parse(trimmed) do
      {n, ""} when n >= 0 -> {:ok, n}
      _ -> :error
    end
  end

  def parse_nonneg_int_strict(_), do: :error

  def sanitize_scope_unit(name) do
    String.replace(name, ~r/[^A-Za-z0-9_-]/, "-")
  end

  def generate_execution_id do
    "sbx_#{System.unique_integer([:positive, :monotonic])}_#{:crypto.strong_rand_bytes(4) |> Base.encode16(case: :lower)}"
  end

  def default_cmd_runner(bin, args, opts) do
    System.cmd(bin, args, opts)
  rescue
    _ -> {"", 127}
  end

  def format_os({family, name}), do: "#{family}/#{name}"

  def format_os(other), do: inspect(other)

  def ex_sandbox_version do
    case Application.spec(:ex_sandbox, :vsn) do
      vsn when is_list(vsn) -> List.to_string(vsn)
      _ -> nil
    end
  end
end
