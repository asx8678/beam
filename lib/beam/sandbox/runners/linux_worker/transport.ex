defmodule Beam.Sandbox.Runners.LinuxWorker.Transport do
  @moduledoc false
  alias Beam.Sandbox.Runners.LinuxWorker.Configuration
  alias Beam.Sandbox.Runners.LinuxWorker.Responses
  alias Beam.Redactor
  alias Beam.Sandbox.LinuxBackend
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.CleanupReceipt
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Sandbox.Runner.RunSpec
  @protocol "beam_linux_worker/v1"
  @profile "ex_sandbox_bwrap_offline"
  @max_envelope_bytes 4_194_304
  @ssh_user_regex ~r/\A[A-Za-z0-9_][A-Za-z0-9._-]{0,63}\z/
  @ssh_host_regex ~r/\A[A-Za-z0-9:][A-Za-z0-9.:-]{0,252}\z/

  # ---------------------------------------------------------------------------
  # Beam.Sandbox.Runner Callbacks
  # ---------------------------------------------------------------------------

  def capabilities(opts \\ []) do
    config = Configuration.resolve_config(opts)

    case Configuration.select_transport(config) do
      {:error, reason} ->
        {:ok, Configuration.blocked_report(reason)}

      {:ok, :local_linux} ->
        LinuxBackend.capabilities(opts)

      {:ok, :ssh_force_command} ->
        case send_worker_command("preflight", %{profile: @profile}, config) do
          {:ok, payload} when is_map(payload) ->
            {:ok, Responses.capability_report_from_payload(payload)}

          {:error, reason} ->
            {:ok, Configuration.blocked_report(reason)}
        end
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

  def run_check(%RunSpec{} = spec, opts \\ []) do
    config = Configuration.resolve_config(opts)

    execution_id =
      spec.execution_id || Configuration.generate_execution_id()

    spec = %{spec | execution_id: execution_id}

    with :ok <- validate_execution_id(execution_id),
         :ok <- Configuration.reject_docker(spec, config),
         :ok <- ensure_offline_network(spec),
         {:ok, transport} <-
           Configuration.select_transport(config) do
      case transport do
        :local_linux ->
          LinuxBackend.run_check(spec, opts)

        :ssh_force_command ->
          run_remote_check(spec, config)
      end
    end
  end

  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    config = Configuration.resolve_config(opts)

    with {:ok, transport} <-
           Configuration.select_transport(config) do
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

  def verify_cleanup(execution_id, opts \\ []) when is_binary(execution_id) do
    config = Configuration.resolve_config(opts)

    with {:ok, transport} <-
           Configuration.select_transport(config) do
      case transport do
        :local_linux ->
          LinuxBackend.verify_cleanup(execution_id, opts)

        :ssh_force_command ->
          case send_worker_command("verify_cleanup", %{"execution_id" => execution_id}, config) do
            {:ok, payload} when is_map(payload) ->
              {:ok,
               Responses.cleanup_receipt_from_payload(
                 execution_id,
                 payload
               )}

            {:error, reason} ->
              {:error, reason}
          end
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Pure SSH & Envelope Helpers (Unit-Testable on macOS)
  # ---------------------------------------------------------------------------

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
      Configuration.docker_in_config?(config) ->
        {:error, :docker_explicitly_excluded}

      not is_binary(host) or String.trim(host) == "" ->
        {:error, :missing_ssh_host}

      not valid_ssh_host?(host) ->
        {:error, :invalid_ssh_host}

      not valid_ssh_user?(user) ->
        {:error, :invalid_ssh_user}

      not is_binary(key_path) or String.trim(key_path) == "" ->
        {:error, :missing_ssh_identity_file}

      not valid_ssh_path?(key_path) ->
        {:error, :invalid_ssh_identity_file}

      not is_nil(known_hosts) and known_hosts != "" and not valid_ssh_path?(known_hosts) ->
        {:error, :invalid_ssh_known_hosts_file}

      not is_integer(port) or port not in 1..65_535 ->
        {:error, :invalid_ssh_port}

      not is_integer(connect_timeout) or connect_timeout <= 0 ->
        {:error, :invalid_ssh_connect_timeout}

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
            "-F",
            "/dev/null",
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
          ] ++ known_hosts_args ++ ["--", "#{user}@#{host}"]

        {:ok, {ssh_bin, args}}
    end
  end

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

  def stage_manifest(%RunSpec{} = spec) do
    with {:ok, fixtures} <-
           Configuration.hash_fixtures(spec.fixtures || []) do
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
         "limits" => Configuration.normalize_limits_map(spec.limits || %{})
       }}
    end
  end

  # ---------------------------------------------------------------------------
  # Remote Execution & Forced Disconnect/Timeout Cleanup
  # ---------------------------------------------------------------------------

  defp run_remote_check(%RunSpec{} = spec, config) do
    with :ok <- verify_remote_preflight(config),
         {:ok, manifest} <- stage_manifest(spec),
         {:ok, command_list} <-
           Configuration.normalize_command_list(spec.command) do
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
          result =
            Responses.build_remote_run_result(
              spec,
              resp,
              max_output_bytes
            )

          if match?(%CleanupReceipt{cleaned?: true}, result.cleanup_receipt) do
            {:ok, result}
          else
            case verify_cleanup(spec.execution_id, config: config) do
              {:ok, receipt} -> {:ok, %{result | cleanup_receipt: receipt}}
              {:error, _} -> {:ok, result}
            end
          end

        {:error, reason}
        when reason in [:timeout, :worker_timeout, :disconnected, :ssh_disconnected] ->
          # Forced cancel + cleanup verification after disconnect/timeout
          _ = send_worker_command("cancel", %{"execution_id" => spec.execution_id}, config)

          cleanup_receipt =
            case send_worker_command(
                   "verify_cleanup",
                   %{"execution_id" => spec.execution_id},
                   config
                 ) do
              {:ok, cleanup_payload} ->
                Responses.cleanup_receipt_from_payload(
                  spec.execution_id,
                  cleanup_payload
                )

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
             runner: Beam.Sandbox.Runners.LinuxWorker,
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
      deadline_ms = System.monotonic_time(:millisecond) + max(timeout_ms, 0)
      collect_ssh_reply(port, [], deadline_ms)
    end
  end

  defp collect_ssh_reply(port, chunks, deadline_ms) do
    remaining_ms = deadline_ms - System.monotonic_time(:millisecond)

    if remaining_ms <= 0 do
      Configuration.safe_close_port(port)
      {:error, :worker_timeout}
    else
      receive do
        {^port, {:data, chunk}} ->
          buffer = IO.iodata_to_binary(Enum.reverse([chunk | chunks]))

          case String.split(buffer, "\n", parts: 2) do
            [line, _rest] ->
              Configuration.safe_close_port(port)
              decode_envelope(line)

            [_partial] ->
              if byte_size(buffer) > @max_envelope_bytes do
                Configuration.safe_close_port(port)
                {:error, :worker_reply_too_large}
              else
                collect_ssh_reply(port, [chunk | chunks], deadline_ms)
              end
          end

        {^port, {:exit_status, 0}} ->
          buffer = IO.iodata_to_binary(Enum.reverse(chunks))
          decode_envelope(buffer)

        {^port, {:exit_status, _code}} ->
          {:error, :ssh_disconnected}
      after
        remaining_ms ->
          Configuration.safe_close_port(port)
          {:error, :worker_timeout}
      end
    end
  end

  defp verify_remote_preflight(config) do
    case send_worker_command("preflight", %{profile: @profile}, config) do
      {:ok, payload} when is_map(payload) ->
        report =
          Responses.capability_report_from_payload(payload)

        if report.available? do
          :ok
        else
          {:error, {:isolation_unavailable, report.reason || :linux_isolation_unavailable}}
        end

      {:error, reason} ->
        {:error, {:isolation_unavailable, reason}}
    end
  end

  defp ensure_offline_network(%RunSpec{network: network}) when network in [nil, :none], do: :ok

  defp ensure_offline_network(_), do: {:error, :non_offline_network_prohibited}

  defp validate_execution_id(id) do
    if LinuxBackend.valid_execution_id?(id), do: :ok, else: {:error, :invalid_execution_id}
  end

  defp valid_ssh_user?(user) when is_binary(user) do
    not String.starts_with?(user, "-") and Regex.match?(@ssh_user_regex, user)
  end

  defp valid_ssh_user?(_), do: false

  defp valid_ssh_host?(host) when is_binary(host) do
    not String.starts_with?(host, "-") and Regex.match?(@ssh_host_regex, host)
  end

  defp valid_ssh_path?(path) when is_binary(path) do
    path != "" and not String.starts_with?(path, "-") and
      not String.contains?(path, ["\0", "\n", "\r"])
  end

  defp valid_ssh_path?(_), do: false
end
