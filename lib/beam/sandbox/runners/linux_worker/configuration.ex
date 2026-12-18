defmodule Beam.Sandbox.Runners.LinuxWorker.Configuration do
  @moduledoc false

  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.RunSpec
  @profile "ex_sandbox_bwrap_offline"

  def resolve_config(opts) do
    app_cfg =
      Application.get_env(:beam, Beam.Sandbox.Runners.LinuxWorker, []) |> normalize_config_map()

    opt_cfg = opts |> Keyword.get(:config, []) |> normalize_config_map()
    direct_opts = opts |> Keyword.drop([:config, :runner, :adapter]) |> normalize_config_map()

    app_cfg
    |> Map.merge(opt_cfg)
    |> Map.merge(direct_opts)
  end

  def select_transport(config) do
    os_type = Map.get(config, :os_type, :os.type())

    cond do
      docker_in_config?(config) ->
        {:error, :docker_explicitly_excluded}

      Map.get(config, :transport) == :local_linux ->
        if os_type == {:unix, :linux}, do: {:ok, :local_linux}, else: {:error, :not_linux_host}

      is_function(Map.get(config, :transport_fun), 2) or is_binary(Map.get(config, :ssh_host)) ->
        {:ok, :ssh_force_command}

      os_type == {:unix, :linux} ->
        {:ok, :local_linux}

      true ->
        {:error, :linux_worker_not_configured}
    end
  end

  def reject_docker(%RunSpec{profile: profile, metadata: meta}, config) do
    if docker_in_config?(config) or
         String.contains?(String.downcase(to_string(profile || "")), "docker") or
         String.contains?(
           String.downcase(to_string(Map.get(meta || %{}, :mechanism) || "")),
           "docker"
         ) do
      {:error, :docker_explicitly_excluded}
    else
      :ok
    end
  end

  def docker_in_config?(config) do
    Enum.any?(
      [config[:transport], config[:profile], config[:backend], config[:mechanism]],
      fn
        nil -> false
        v -> v |> to_string() |> String.downcase() |> String.contains?("docker")
      end
    )
  end

  def docker_in_payload?(payload) do
    Enum.any?([payload["profile"], payload["mechanism"], payload["backend"]], fn
      nil -> false
      v -> v |> to_string() |> String.downcase() |> String.contains?("docker")
    end)
  end

  def hash_fixtures(fixtures) do
    Enum.reduce_while(fixtures, {:ok, []}, fn fixture, {:ok, acc} ->
      host_path = Map.get(fixture, :host_path) || Map.get(fixture, "host_path")
      mount_as = Map.get(fixture, :mount_as) || Map.get(fixture, "mount_as")
      provided_sha = Map.get(fixture, :sha256) || Map.get(fixture, "sha256")

      sha =
        cond do
          is_binary(provided_sha) and provided_sha != "" ->
            {:ok, String.downcase(provided_sha)}

          is_binary(host_path) and File.regular?(host_path) ->
            case File.read(host_path) do
              {:ok, bytes} -> {:ok, :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower)}
              {:error, reason} -> {:error, {:fixture_unreadable, host_path, reason}}
            end

          true ->
            {:error, {:fixture_missing, host_path}}
        end

      case sha do
        {:ok, digest} ->
          entry = %{
            "host_path" => host_path,
            "mount_as" => mount_as,
            "sha256" => digest,
            "read_only" => true
          }

          {:cont, {:ok, [entry | acc]}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      error -> error
    end
  end

  def normalize_command_list({cmd, args}) when is_binary(cmd) and is_list(args),
    do: {:ok, [cmd | Enum.map(args, &to_string/1)]}

  def normalize_command_list([cmd | _] = list) when is_binary(cmd),
    do: {:ok, Enum.map(list, &to_string/1)}

  def normalize_command_list(_), do: {:error, :invalid_command}

  def normalize_limits_map(limits) when is_map(limits) do
    Map.new(limits, fn {k, v} -> {to_string(k), v} end)
  end

  defp normalize_config_map(map) when is_map(map), do: map

  defp normalize_config_map(list) when is_list(list), do: Map.new(list)

  defp normalize_config_map(_), do: %{}

  def blocked_report(reason) do
    {family, name} = :os.type()
    host_os = "#{family}/#{name}"

    digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{
          runner: inspect(Beam.Sandbox.Runners.LinuxWorker),
          profile: @profile,
          host_os: host_os,
          status: "blocked",
          reason: inspect(reason)
        })
      )
      |> Base.encode16(case: :lower)

    %CapabilityReport{
      runner: Beam.Sandbox.Runners.LinuxWorker,
      available?: false,
      status: :blocked,
      profile: @profile,
      host_os: host_os,
      host_fallback_allowed: false,
      docker_excluded: true,
      userns_ok: false,
      netns_ok: false,
      cgroup_v2_ok: false,
      environment_digest: digest,
      reason: reason,
      message: "Blocked — Fail-Closed: LinuxWorker unavailable (#{inspect(reason)})",
      checked_at: DateTime.utc_now()
    }
  end

  def safe_close_port(port) do
    if Port.info(port) != nil, do: Port.close(port)
  rescue
    ArgumentError -> :ok
  end

  def safe_reason_atom(str) when is_binary(str) do
    String.to_existing_atom(str)
  rescue
    ArgumentError -> str
  end

  def truthy?(true), do: true

  def truthy?("true"), do: true

  def truthy?(_), do: false

  def generate_execution_id do
    "lw_#{System.unique_integer([:positive, :monotonic])}_#{:crypto.strong_rand_bytes(4) |> Base.encode16(case: :lower)}"
  end
end
