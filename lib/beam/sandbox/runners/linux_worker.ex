defmodule Beam.Sandbox.Runners.LinuxWorker do
  @moduledoc """
  Non-Docker Linux worker client implementing `Beam.Sandbox.Runner`.

  Supports two non-Docker topologies behind one uniform contract:
  1. **Local Linux (`:local_linux`)** — when running natively on Linux without a
     remote SSH worker configured, delegates directly to
     `Beam.Sandbox.LinuxBackend`.
  2. **Remote / VM Linux Worker over SSH `ForceCommand` (`:ssh_force_command`)**
     — connects to a dedicated Lima ARM64 Linux VM (zero Docker, `mounts: []`)
     or remote Linux host over hardened non-interactive SSH (`BatchMode=yes`,
     `IdentitiesOnly=yes`, `ForwardAgent=no`, `ClearAllForwardings=yes`,
     `PermitLocalCommand=no`) exchanging NDJSON JSON-RPC command envelopes
     (`preflight`, `run_check`, `cancel`, `verify_cleanup`).

  Fail-closed guarantees:
  - Docker is explicitly excluded (`{:error, :docker_explicitly_excluded}`).
  - Unconfigured on macOS/non-Linux returns a blocked capability report and
    refuses execution (`{:error, :linux_worker_not_configured}`) with zero host
    fallback.
  - On transport disconnect or timeout during `run_check/2`, forces a remote
    `cancel` + `verify_cleanup` round-trip before returning.
  """

  alias Beam.Redactor
  alias Beam.Sandbox.LinuxBackend
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunResult, RunSpec}

  @behaviour Beam.Sandbox.Runner

  @protocol "beam_linux_worker/v1"
  @profile "ex_sandbox_bwrap_offline"
  @max_envelope_bytes 4_194_304

  # ---------------------------------------------------------------------------
  # Beam.Sandbox.Runner Callbacks
  # ---------------------------------------------------------------------------

  @impl Runner
  def capabilities(opts \\ []) do
    config = resolve_config(opts)

    case select_transport(config) do
      {:error, reason} ->
        {:ok, blocked_report(reason)}

      {:ok, :local_linux} ->
        LinuxBackend.capabilities(opts)

      {:ok, :ssh_force_command} ->
        case send_worker_command("preflight", %{profile: @profile}, config) do
          {:ok, payload} when is_map(payload) ->
            {:ok, capability_report_from_payload(payload)}

          {:error, reason} ->
            {:ok, blocked_report(reason)}
        end
    end
  end

  @impl Runner
  def preflight(opts \\ []) do
    {:ok, %CapabilityReport{} = report} = capabilities(opts)

    if report.available? do
      {:ok, Map.from_struct(report)}
    else
      {:error, report.reason || :linux_isolation_unavailable}
    end
  end

  @impl Runner
  def run_check(%RunSpec{} = spec, opts \\ []) do
    config = resolve_config(opts)
    execution_id = spec.execution_id || generate_execution_id()
    spec = %{spec | execution_id: execution_id}

    with :ok <- reject_docker(spec, config),
         {:ok, transport} <- select_transport(config) do
      case transport do
        :local_linux ->
          LinuxBackend.run_check(spec, opts)

        :ssh_force_command ->
          run_remote_check(spec, config)
      end
    end
  end

  @impl Runner
  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    config = resolve_config(opts)

    with {:ok, transport} <- select_transport(config) do
      case transport do
        :local_linux ->
          LinuxBackend.cancel(execution_id, opts)

        :ssh_force_command ->
          case send_worker_command("cancel", %{"execution_id" => execution_id}, config) do
            {:ok, _payload} -> :ok
            {:error, reason} -> {:error, reason}
          end
      end
    end
  end

  @impl Runner
  def verify_cleanup(execution_id, opts \\ []) when is_binary(execution_id) do
    config = resolve_config(opts)

    with {:ok, transport} <- select_transport(config) do
      case transport do
        :local_linux ->
          LinuxBackend.verify_cleanup(execution_id, opts)

        :ssh_force_command ->
          case send_worker_command("verify_cleanup", %{"execution_id" => execution_id}, config) do
            {:ok, payload} when is_map(payload) ->
              {:ok, cleanup_receipt_from_payload(execution_id, payload)}

            {:error, reason} ->
              {:error, reason}
          end
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Pure SSH & Envelope Helpers (Unit-Testable on macOS)
  # ---------------------------------------------------------------------------

  @doc """
  Builds hardened, non-interactive OpenSSH argv for connecting to a
  `ForceCommand`-restricted Linux sandbox worker.
  """
  @spec build_ssh_args(map()) :: {:ok, {String.t(), [String.t()]}} | {:error, term()}
  def build_ssh_args(config) when is_map(config) do
    host = Map.get(config, :ssh_host)
    user = Map.get(config, :ssh_user, "beam_worker")
    port = Map.get(config, :ssh_port, 22)
    key_path = Map.get(config, :ssh_identity_file)
    known_hosts = Map.get(config, :ssh_known_hosts_file)
    strict_host_key = Map.get(config, :strict_host_key_checking, "yes")
    connect_timeout = Map.get(config, :connect_timeout_sec, 10)
    ssh_bin = Map.get(config, :ssh_executable) || System.find_executable("ssh") || "/usr/bin/ssh"

    cond do
      docker_in_config?(config) ->
        {:error, :docker_explicitly_excluded}

      not is_binary(host) or String.trim(host) == "" ->
        {:error, :missing_ssh_host}

      not is_binary(key_path) or String.trim(key_path) == "" ->
        {:error, :missing_ssh_identity_file}

      not is_integer(port) or port not in 1..65_535 ->
        {:error, :invalid_ssh_port}

      strict_host_key not in ["yes", "accept-new"] ->
        {:error, :insecure_strict_host_key_checking}

      true ->
        known_hosts_args =
          if is_binary(known_hosts) and known_hosts != "" do
            ["-o", "UserKnownHostsFile=#{known_hosts}"]
          else
            []
          end

        args =
          [
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "ForwardAgent=no",
            "-o",
            "ClearAllForwardings=yes",
            "-o",
            "PermitLocalCommand=no",
            "-o",
            "StrictHostKeyChecking=#{strict_host_key}",
            "-o",
            "ConnectTimeout=#{connect_timeout}",
            "-i",
            key_path,
            "-p",
            Integer.to_string(port)
          ] ++ known_hosts_args ++ ["#{user}@#{host}"]

        {:ok, {ssh_bin, args}}
    end
  end

  @doc """
  Encodes a single NDJSON JSON-RPC command envelope for the Linux worker.
  """
  @spec encode_envelope(String.t(), map(), String.t() | nil) :: String.t()
  def encode_envelope(action, payload, request_id \\ nil)
      when is_binary(action) and is_map(payload) do
    id = request_id || "req_#{System.unique_integer([:positive, :monotonic])}"

    Jason.encode!(%{
      "protocol" => @protocol,
      "id" => id,
      "action" => action,
      "payload" => payload
    }) <> "\n"
  end

  @doc """
  Decodes and validates a single NDJSON reply envelope from the Linux worker.
  """
  @spec decode_envelope(binary()) :: {:ok, map()} | {:error, term()}
  def decode_envelope(line) when is_binary(line) do
    trimmed = String.trim(line)

    cond do
      byte_size(trimmed) == 0 ->
        {:error, :empty_worker_reply}

      byte_size(trimmed) > @max_envelope_bytes ->
        {:error, :worker_reply_too_large}

      true ->
        case Jason.decode(trimmed) do
          {:ok, %{"protocol" => @protocol, "status" => "ok", "payload" => payload}}
          when is_map(payload) ->
            {:ok, payload}

          {:ok, %{"protocol" => @protocol, "status" => "error", "error" => err}} ->
            {:error, Redactor.redact(err)}

          {:ok, %{"protocol" => other}} ->
            {:error, {:protocol_mismatch, other}}

          {:ok, _other} ->
            {:error, :malformed_worker_envelope}

          {:error, _} ->
            {:error, {:corrupt_worker_reply, Redactor.redact(String.slice(trimmed, 0, 120))}}
        end
    end
  end

  @doc """
  Computes the content-addressed staging manifest for pinned source, deps, and
  read-only fixtures transferred to a remote Linux worker.
  """
  @spec stage_manifest(RunSpec.t()) :: {:ok, map()} | {:error, term()}
  def stage_manifest(%RunSpec{} = spec) do
    with {:ok, fixtures} <- hash_fixtures(spec.fixtures || []) do
      {:ok,
       %{
         "execution_id" => spec.execution_id,
         "profile" => spec.profile || @profile,
         "commit_sha" => spec.commit_sha,
         "source_path" => spec.source_path,
         "deps_path" => spec.deps_path,
         "working_dir" => spec.working_dir || "/work/source",
         "fixtures" => fixtures,
         "network" => "none",
         "limits" => normalize_limits_map(spec.limits || %{})
       }}
    end
  end

  # ---------------------------------------------------------------------------
  # Remote Execution & Forced Disconnect/Timeout Cleanup
  # ---------------------------------------------------------------------------

  defp run_remote_check(%RunSpec{} = spec, config) do
    with {:ok, manifest} <- stage_manifest(spec),
         {:ok, command_list} <- normalize_command_list(spec.command) do
      payload =
        Map.merge(manifest, %{
          "command" => command_list,
          "check_name" => spec.check_name,
          "inputs_digest" => spec.inputs_digest,
          "check_digest" => spec.check_digest,
          "policy_version" => spec.policy_version
        })

      max_output_bytes = get_in(spec.limits || %{}, [:max_output_bytes]) || 262_144

      case send_worker_command("run_check", payload, config) do
        {:ok, resp} ->
          result = build_remote_run_result(spec, resp, max_output_bytes)

          if match?(%CleanupReceipt{cleaned?: true}, result.cleanup_receipt) do
            {:ok, result}
          else
            case verify_cleanup(spec.execution_id, config: config) do
              {:ok, receipt} -> {:ok, %{result | cleanup_receipt: receipt}}
              {:error, _} -> {:ok, result}
            end
          end

        {:error, reason} when reason in [:timeout, :worker_timeout, :disconnected, :ssh_disconnected] ->
          # Forced cancel + cleanup verification after disconnect/timeout
          _ = send_worker_command("cancel", %{"execution_id" => spec.execution_id}, config)

          cleanup_receipt =
            case send_worker_command(
                   "verify_cleanup",
                   %{"execution_id" => spec.execution_id},
                   config
                 ) do
              {:ok, cleanup_payload} ->
                cleanup_receipt_from_payload(spec.execution_id, cleanup_payload)

              {:error, cleanup_err} ->
                %CleanupReceipt{
                  execution_id: spec.execution_id,
                  cleaned?: false,
                  reason: {:cleanup_after_disconnect_failed, cleanup_err},
                  verified_at: DateTime.utc_now()
                }
            end

          status = if reason in [:timeout, :worker_timeout], do: :timed_out, else: :error

          {:ok,
           %RunResult{
             execution_id: spec.execution_id,
             status: status,
             exit_code: nil,
             stdout: "",
             stderr: "",
             stdout_truncated: false,
             stderr_truncated: false,
             cleanup_receipt: cleanup_receipt,
             reason: reason,
             runner: __MODULE__,
             profile: @profile,
             finished_at: DateTime.utc_now()
           }}

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  defp send_worker_command(action, payload, config) do
    envelope = encode_envelope(action, payload)

    case Map.get(config, :transport_fun) do
      fun when is_function(fun, 2) ->
        case fun.(action, envelope) do
          {:ok, reply_line} when is_binary(reply_line) -> decode_envelope(reply_line)
          {:ok, reply_map} when is_map(reply_map) -> {:ok, reply_map}
          {:error, reason} -> {:error, reason}
        end

      _ ->
        execute_over_ssh(envelope, config)
    end
  end

  defp execute_over_ssh(envelope, config) do
    with {:ok, {ssh_bin, ssh_args}} <- build_ssh_args(config) do
      timeout_ms = Map.get(config, :rpc_timeout_ms, 130_000)

      port =
        Port.open({:spawn_executable, ssh_bin}, [
          :binary,
          :exit_status,
          :use_stdio,
          :hide,
          {:args, ssh_args}
        ])

      true = Port.command(port, envelope)
      collect_ssh_reply(port, [], timeout_ms)
    end
  end

  defp collect_ssh_reply(port, chunks, timeout_ms) do
    receive do
      {^port, {:data, chunk}} ->
        buffer = IO.iodata_to_binary(Enum.reverse([chunk | chunks]))

        case String.split(buffer, "\n", parts: 2) do
          [line, _rest] ->
            safe_close_port(port)
            decode_envelope(line)

          [_partial] ->
            if byte_size(buffer) > @max_envelope_bytes do
              safe_close_port(port)
              {:error, :worker_reply_too_large}
            else
              collect_ssh_reply(port, [chunk | chunks], timeout_ms)
            end
        end

      {^port, {:exit_status, 0}} ->
        buffer = IO.iodata_to_binary(Enum.reverse(chunks))
        decode_envelope(buffer)

      {^port, {:exit_status, _code}} ->
        {:error, :ssh_disconnected}
    after
      timeout_ms ->
        safe_close_port(port)
        {:error, :worker_timeout}
    end
  end

  # ---------------------------------------------------------------------------
  # Payload Conversion & Validation Helpers
  # ---------------------------------------------------------------------------

  defp capability_report_from_payload(payload) do
    available? =
      truthy?(payload["available?"]) and
        truthy?(payload["userns_ok"]) and
        truthy?(payload["netns_ok"]) and
        truthy?(payload["cgroup_v2_ok"]) and
        not docker_in_payload?(payload)

    reason =
      cond do
        docker_in_payload?(payload) -> :docker_explicitly_excluded
        available? -> nil
        is_binary(payload["reason"]) -> safe_reason_atom(payload["reason"])
        is_atom(payload["reason"]) and not is_nil(payload["reason"]) -> payload["reason"]
        true -> :linux_isolation_unavailable
      end

    %CapabilityReport{
      runner: __MODULE__,
      available?: available?,
      status: if(available?, do: :ok, else: :blocked),
      profile: @profile,
      host_os: payload["host_os"] || "unix/linux",
      host_fallback_allowed: false,
      docker_excluded: true,
      bwrap_version: payload["bwrap_version"],
      ex_sandbox_version: payload["ex_sandbox_version"],
      hardening_tier: payload["hardening_tier"],
      userns_ok: truthy?(payload["userns_ok"]),
      netns_ok: truthy?(payload["netns_ok"]),
      cgroup_v2_ok: truthy?(payload["cgroup_v2_ok"]),
      ex_sandbox_capabilities: payload["ex_sandbox_capabilities"] || [],
      environment_digest:
        payload["environment_digest"] ||
          :crypto.hash(:sha256, Jason.encode!(payload)) |> Base.encode16(case: :lower),
      reason: reason,
      message:
        payload["message"] ||
          if(available?,
            do: "Remote Linux worker verified",
            else: "Blocked — Fail-Closed: remote Linux worker failed confinement probe"
          ),
      checked_at: DateTime.utc_now()
    }
  end

  defp build_remote_run_result(spec, resp, max_output_bytes) do
    stdout_r = Redactor.redact_and_truncate(to_string(resp["stdout"] || ""), max_output_bytes)
    stderr_r = Redactor.redact_and_truncate(to_string(resp["stderr"] || ""), max_output_bytes)

    status =
      case resp["status"] do
        "passed" -> :passed
        "failed" -> :failed
        "timed_out" -> :timed_out
        "cancelled" -> :cancelled
        "blocked" -> :blocked
        _ -> :error
      end

    cleanup =
      case resp["cleanup_receipt"] do
        map when is_map(map) -> cleanup_receipt_from_payload(spec.execution_id, map)
        _ -> nil
      end

    %RunResult{
      execution_id: spec.execution_id,
      status: status,
      exit_code: resp["exit_code"],
      stdout: stdout_r.content,
      stderr: stderr_r.content,
      stdout_truncated: stdout_r.was_truncated or truthy?(resp["stdout_truncated"]),
      stderr_truncated: stderr_r.was_truncated or truthy?(resp["stderr_truncated"]),
      duration_ms: resp["duration_ms"] || 0,
      cleanup_receipt: cleanup,
      reason: resp["reason"],
      runner: __MODULE__,
      profile: @profile,
      environment_digest: resp["environment_digest"],
      finished_at: DateTime.utc_now(),
      metadata: resp["metadata"] || %{}
    }
  end

  defp cleanup_receipt_from_payload(execution_id, payload) do
    %CleanupReceipt{
      execution_id: execution_id,
      cleaned?: truthy?(payload["cleaned?"]),
      work_dir: payload["work_dir"],
      work_dir_removed?: truthy?(payload["work_dir_removed?"]),
      processes_terminated?: truthy?(payload["processes_terminated?"]),
      remaining_pids: payload["remaining_pids"] || [],
      cgroup_cleaned?: truthy?(payload["cgroup_cleaned?"]),
      reason: payload["reason"],
      verified_at: DateTime.utc_now()
    }
  end

  defp resolve_config(opts) do
    app_cfg = Application.get_env(:beam, __MODULE__, []) |> normalize_config_map()
    opt_cfg = opts |> Keyword.get(:config, []) |> normalize_config_map()
    direct_opts = opts |> Keyword.drop([:config, :runner, :adapter]) |> normalize_config_map()

    app_cfg
    |> Map.merge(opt_cfg)
    |> Map.merge(direct_opts)
  end

  defp select_transport(config) do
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

  defp reject_docker(%RunSpec{profile: profile, metadata: meta}, config) do
    if docker_in_config?(config) or
         String.contains?(String.downcase(to_string(profile || "")), "docker") or
         String.contains?(String.downcase(to_string(Map.get(meta || %{}, :mechanism) || "")), "docker") do
      {:error, :docker_explicitly_excluded}
    else
      :ok
    end
  end

  defp docker_in_config?(config) do
    Enum.any?(
      [config[:transport], config[:profile], config[:backend], config[:mechanism]],
      fn
        nil -> false
        v -> v |> to_string() |> String.downcase() |> String.contains?("docker")
      end
    )
  end

  defp docker_in_payload?(payload) do
    Enum.any?([payload["profile"], payload["mechanism"], payload["backend"]], fn
      nil -> false
      v -> v |> to_string() |> String.downcase() |> String.contains?("docker")
    end)
  end

  defp hash_fixtures(fixtures) do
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

  defp normalize_command_list({cmd, args}) when is_binary(cmd) and is_list(args),
    do: {:ok, [cmd | Enum.map(args, &to_string/1)]}

  defp normalize_command_list([cmd | _] = list) when is_binary(cmd),
    do: {:ok, Enum.map(list, &to_string/1)}

  defp normalize_command_list(_), do: {:error, :invalid_command}

  defp normalize_limits_map(limits) when is_map(limits) do
    Map.new(limits, fn {k, v} -> {to_string(k), v} end)
  end

  defp normalize_config_map(map) when is_map(map), do: map
  defp normalize_config_map(list) when is_list(list), do: Map.new(list)
  defp normalize_config_map(_), do: %{}

  defp blocked_report(reason) do
    {family, name} = :os.type()
    host_os = "#{family}/#{name}"

    digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{
          runner: inspect(__MODULE__),
          profile: @profile,
          host_os: host_os,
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
      userns_ok: false,
      netns_ok: false,
      cgroup_v2_ok: false,
      environment_digest: digest,
      reason: reason,
      message: "Blocked — Fail-Closed: LinuxWorker unavailable (#{inspect(reason)})",
      checked_at: DateTime.utc_now()
    }
  end

  defp safe_close_port(port) do
    if Port.info(port) != nil, do: Port.close(port)
  rescue
    ArgumentError -> :ok
  end

  defp safe_reason_atom(str) when is_binary(str) do
    String.to_existing_atom(str)
  rescue
    ArgumentError -> str
  end

  defp truthy?(true), do: true
  defp truthy?("true"), do: true
  defp truthy?(_), do: false

  defp generate_execution_id do
    "lw_#{System.unique_integer([:positive, :monotonic])}_#{:crypto.strong_rand_bytes(4) |> Base.encode16(case: :lower)}"
  end
end
