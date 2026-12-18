defmodule Beam.ACP.Preflight do
  @moduledoc """
  Probes local `kiro-cli` / `kiro` presence, version, ACP protocol version
  (v2 vs v3), advertised models, and reasoning effort options without ever
  logging or returning secrets.
  """

  alias Beam.ACP.Client.{Capabilities, SessionSpec}
  alias Beam.ACP.KiroPort
  alias Beam.Redactor

  @default_probe_timeout_ms 10_000

  @doc """
  Locates a Kiro CLI executable on configuration or `PATH`.
  Returns `{:ok, executable_path}` or `:not_installed`.
  """
  @spec find_executable(keyword()) :: {:ok, String.t()} | :not_installed
  def find_executable(opts \\ []) when is_list(opts) do
    explicit = Keyword.get(opts, :executable)

    candidate =
      cond do
        is_binary(explicit) and explicit != "" ->
          if File.exists?(explicit), do: explicit, else: System.find_executable(explicit)

        Keyword.has_key?(opts, :executable) ->
          nil

        true ->
          Application.get_env(:beam, :kiro_executable) ||
            System.find_executable("kiro-cli") ||
            System.find_executable("kiro")
      end

    case candidate do
      path when is_binary(path) and path != "" ->
        if File.exists?(path), do: {:ok, path}, else: :not_installed

      _ ->
        :not_installed
    end
  end

  @doc """
  Probes Kiro CLI version and (optionally) runs a short-lived read-only ACP
  capability probe over `Beam.ACP.KiroPort`.

  Options:
  - `:executable` - override path to `kiro-cli` or test harness executable
  - `:args` - override ACP launch args (defaults to `["acp", "--agent-engine=v3"]`)
  - `:version_args` - override version probe args (defaults to `["--version"]`)
  - `:probe_session` - whether to run an ACP `initialize`/`session/new` probe (default `true`)
  - `:timeout_ms` - probe timeout in ms (default `10_000`)
  """
  @spec probe(keyword()) :: map()
  def probe(opts \\ []) when is_list(opts) do
    case find_executable(opts) do
      :not_installed ->
        %{
          status: :not_installed,
          executable: nil,
          version: nil,
          protocol_version: nil,
          auth_status: :unavailable,
          capabilities: nil,
          models: [],
          efforts: [],
          effort_config_id: nil,
          message: "kiro-cli / kiro not found on PATH"
        }

      {:ok, exe} ->
        version_result = probe_version(exe, opts)

        if Keyword.get(opts, :probe_session, true) do
          probe_acp_session(exe, version_result, opts)
        else
          build_version_only_report(exe, version_result)
        end
    end
  end

  defp probe_version(exe, opts) do
    version_args = Keyword.get(opts, :version_args, ["--version"])

    # Explicitly unset all parent secrets/proxies/git-config overrides via {key, nil}
    env = KiroPort.scrubbed_cmd_env([{"NO_COLOR", "1"}, {"GIT_TERMINAL_PROMPT", "0"}])

    try do
      case System.cmd(exe, version_args, env: env, stderr_to_stdout: true) do
        {output, 0} ->
          {:ok,
           output |> String.trim() |> Redactor.redact_and_truncate(512) |> Map.fetch!(:content)}

        {output, code} ->
          msg =
            output |> String.trim() |> Redactor.redact_and_truncate(512) |> Map.fetch!(:content)

          {:error, {:exit_status, code, msg}}
      end
    rescue
      error ->
        {:error, Exception.message(error) |> Redactor.redact()}
    end
  end

  defp probe_acp_session(exe, version_result, opts) do
    timeout_ms = Keyword.get(opts, :timeout_ms, @default_probe_timeout_ms)
    args = Keyword.get(opts, :args, ["acp", "--agent-engine=v3"])

    version =
      case version_result do
        {:ok, v} -> v
        _ -> nil
      end

    spec = %SessionSpec{
      role: :preflight,
      executable: exe,
      args: args,
      allow_workspace_write: false,
      initialize_timeout_ms: timeout_ms,
      cancel_grace_ms: 1_000,
      sigterm_grace_ms: 1_000
    }

    case KiroPort.start_session(spec,
           use_default_supervisor: false,
           initialize_timeout_ms: timeout_ms
         ) do
      {:ok, pid, %Capabilities{} = caps} ->
        KiroPort.stop_session(pid, :preflight_complete)

        %{
          status: :ok,
          executable: exe,
          version: version || caps.agent_version,
          protocol_version: caps.protocol_version,
          auth_status: :authenticated,
          capabilities: caps,
          models: caps.available_models,
          efforts: caps.available_efforts,
          effort_config_id: caps.effort_config_id,
          message:
            Redactor.redact(
              "Kiro ACP #{caps.protocol_version} ready (#{length(caps.available_models)} models)"
            )
        }

      {:error, reason} ->
        redacted_reason =
          reason
          |> inspect()
          |> Redactor.redact_and_truncate(512)
          |> Map.fetch!(:content)

        auth_status =
          if String.contains?(String.downcase(redacted_reason), [
               "unauthenticated",
               "unauthorized",
               "not logged in",
               "login",
               "sign in",
               "401"
             ]) do
            :unauthenticated
          else
            :probe_failed
          end

        %{
          status: :degraded,
          executable: exe,
          version: version,
          protocol_version: nil,
          auth_status: auth_status,
          capabilities: nil,
          models: [],
          efforts: [],
          effort_config_id: nil,
          message: "Kiro binary found but ACP session probe failed: #{redacted_reason}"
        }
    end
  end

  defp build_version_only_report(exe, {:ok, version}) do
    %{
      status: :ok,
      executable: exe,
      version: version,
      protocol_version: nil,
      auth_status: :unknown_until_session_probe,
      capabilities: nil,
      models: [],
      efforts: [],
      effort_config_id: nil,
      message: "#{version} detected (session probe skipped)"
    }
  end

  defp build_version_only_report(exe, {:error, reason}) do
    %{
      status: :error,
      executable: exe,
      version: nil,
      protocol_version: nil,
      auth_status: :error,
      capabilities: nil,
      models: [],
      efforts: [],
      effort_config_id: nil,
      message:
        "Kiro version probe failed: #{reason |> inspect() |> Redactor.redact_and_truncate(512) |> Map.fetch!(:content)}"
    }
  end
end
