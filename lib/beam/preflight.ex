defmodule Beam.Preflight.Report do
  @moduledoc """
  Structured, secret-free diagnostic report produced by `Beam.Preflight`.
  """

  defstruct [
    :checked_at,
    :environment_digest,
    :git,
    :kiro,
    :sandbox,
    :preapproved_checks,
    :permitted_connectors,
    :host_os
  ]

  @type t :: %__MODULE__{
          checked_at: DateTime.t(),
          environment_digest: String.t(),
          git: map(),
          kiro: map(),
          sandbox: map(),
          preapproved_checks: [map()],
          permitted_connectors: [map()],
          host_os: String.t()
        }
end

defmodule Beam.Preflight do
  @moduledoc """
  Runs local environment preflight diagnostics without ever printing or storing
  secrets, and broadcasts updates on PubSub topic `"system:preflight"`.

  Checks:
  1. Git binary + worktree support.
  2. Kiro CLI binary / adapter availability & status (secret-free).
  3. Linux sandbox worker status (fail-closed `:blocked_fail_closed` on macOS
     when no Linux worker is configured; zero host-execution fallback).
  4. Summary of preapproved offline checks.
  5. Summary of permitted read-only connectors (allowlists only, zero credentials).
  """

  alias Beam.ACP.Client, as: ACPClient
  alias Beam.ACP.Preflight, as: ACPPreflight
  alias Beam.Preflight.Report
  alias Beam.Redactor
  alias Beam.Sandbox.Runner, as: SandboxRunner

  @topic "system:preflight"
  @macos_clt_git "/Library/Developer/CommandLineTools/usr/bin/git"
  @sensitive_env_regex ~r/(TOKEN|SECRET|PASSWORD|PASSWD|(^|_)PAT$|AZURE|ADO_|GITHUB_|GITLAB_|BITBUCKET_|GIT_ASKPASS|SSH_ASKPASS|GIT_CREDENTIAL|GIT_SSH|SSH_AUTH_SOCK|SSH_AGENT_PID|OPERATOR_|BEAM_|DATABASE_URL|API_KEY|PRIVATE_KEY|COOKIE|^AWS_|^GOOGLE_APPLICATION_CREDENTIALS$|^KUBECONFIG$|^(?:HTTP|HTTPS|ALL)_PROXY$|AUTHORIZATION|^GIT_CONFIG_|NETRC)/i

  @doc """
  PubSub topic receiving `{:preflight_updated, %Beam.Preflight.Report{}}`.
  """
  @spec topic() :: String.t()
  def topic, do: @topic

  @doc """
  Executes all preflight checks, computes `environment_digest`, and broadcasts
  the resulting `%Report{}` on `"system:preflight"` (unless `broadcast: false`).
  """
  @spec run(keyword()) :: Report.t()
  def run(opts \\ []) do
    checked_at = DateTime.utc_now()
    git = check_git()
    kiro = check_kiro(opts)
    sandbox = check_sandbox()
    preapproved_checks = summarize_preapproved_checks(opts)
    permitted_connectors = summarize_permitted_connectors(opts)
    host_os = host_os_label()

    digest_input =
      Jason.encode!(%{
        host_os: host_os,
        git_status: git.status,
        git_version: git.version,
        kiro_status: kiro.status,
        kiro_adapter: inspect(kiro.adapter),
        kiro_protocol_version: kiro[:protocol_version],
        sandbox_status: sandbox.status,
        sandbox_profile: sandbox.profile,
        sandbox_runner: inspect(sandbox.runner)
      })

    environment_digest =
      :crypto.hash(:sha256, digest_input)
      |> Base.encode16(case: :lower)

    report = %Report{
      checked_at: checked_at,
      environment_digest: environment_digest,
      git: git,
      kiro: kiro,
      sandbox: sandbox,
      preapproved_checks: preapproved_checks,
      permitted_connectors: permitted_connectors,
      host_os: host_os
    }

    if Keyword.get(opts, :broadcast, true) do
      broadcast_report(report)
    end

    report
  end

  @doc """
  Resolves a working `git` executable path.

  Prefers `:beam, :git_executable`, then `PATH`, falling back on macOS to
  `/Library/Developer/CommandLineTools/usr/bin/git` if the `/usr/bin/git` xcrun
  shim is unavailable in a restricted environment.
  """
  @spec git_executable() :: {:ok, String.t()} | {:error, :git_not_found}
  def git_executable do
    candidates =
      [
        Application.get_env(:beam, :git_executable),
        System.find_executable("git"),
        @macos_clt_git
      ]
      |> Enum.filter(&(is_binary(&1) and &1 != "" and File.exists?(&1)))
      |> Enum.uniq()

    case Enum.find(candidates, &git_works?/1) do
      nil -> {:error, :git_not_found}
      path -> {:ok, path}
    end
  end

  # ---------------------------------------------------------------------------
  # Individual Checks
  # ---------------------------------------------------------------------------

  @doc false
  def check_git do
    case git_executable() do
      {:ok, exe} ->
        case System.cmd(exe, ["--version"], env: git_env(), stderr_to_stdout: true) do
          {output, 0} ->
            version = output |> String.trim() |> Redactor.redact()
            worktree_ok = git_worktree_supported?(exe)

            %{
              status: if(worktree_ok, do: :ok, else: :degraded),
              executable: exe,
              version: version,
              worktree_supported: worktree_ok,
              message:
                if(worktree_ok,
                  do: "#{version} (worktree ready)",
                  else: "#{version} (worktree check failed)"
                )
            }

          {output, code} ->
            %{
              status: :error,
              executable: exe,
              version: nil,
              worktree_supported: false,
              message: "git exited with #{code}: #{output |> String.trim() |> Redactor.redact()}"
            }
        end

      {:error, :git_not_found} ->
        %{
          status: :error,
          executable: nil,
          version: nil,
          worktree_supported: false,
          message: "git executable not found on PATH"
        }
    end
  end

  @doc false
  def check_kiro(opts \\ []) do
    adapter = ACPClient.adapter(opts)

    cond do
      adapter == Beam.ACP.FakePeer ->
        %{
          status: :fake_peer,
          adapter: adapter,
          executable: nil,
          version: "simulated",
          protocol_version: :v3,
          auth_status: :simulated,
          models: ["haiku_5_5", "haiku_max", "opus_5_5"],
          efforts: ["default", "low", "medium", "high", "max"],
          effort_config_id: "reasoning_effort",
          message: "Deterministic FakePeer active (no live Kiro CLI required)"
        }

      true ->
        probe_opts = Keyword.get(opts, :acp_probe_opts, [])

        case find_kiro_executable(probe_opts) do
          nil ->
            %{
              status: :not_installed,
              adapter: adapter,
              executable: nil,
              version: nil,
              protocol_version: nil,
              auth_status: :unavailable,
              models: [],
              efforts: [],
              effort_config_id: nil,
              message: "kiro-cli not found on PATH"
            }

          exe ->
            if should_probe_acp?(opts) do
              probe_kiro_via_acp(exe, adapter, probe_opts)
            else
              probe_kiro_binary(exe, adapter)
            end
        end
    end
  end

  @doc false
  def check_sandbox do
    runner = SandboxRunner.adapter()

    ex_sandbox_vsn =
      case Application.spec(:ex_sandbox, :vsn) do
        vsn when is_list(vsn) -> List.to_string(vsn)
        _ -> nil
      end

    cond do
      runner == Beam.Sandbox.Runners.FakeRunner ->
        %{
          status: :fake_runner,
          profile: "ex_sandbox_bwrap_offline",
          runner: runner,
          ex_sandbox_version: ex_sandbox_vsn,
          host_fallback_allowed: false,
          reason: nil,
          message: "Test FakeRunner active (host execution still prohibited)"
        }

      runner == Beam.Sandbox.Runners.BlockedLocal ->
        %{
          status: :blocked_fail_closed,
          profile: "ex_sandbox_bwrap_offline",
          runner: runner,
          ex_sandbox_version: ex_sandbox_vsn,
          host_fallback_allowed: false,
          reason: :macos_host_lacks_linux_bwrap,
          message:
            "Blocked — Fail-Closed (No Linux Worker configured). Direct host execution is prohibited."
        }

      Code.ensure_loaded?(runner) and function_exported?(runner, :preflight, 1) ->
        case runner.preflight([]) do
          {:ok, info} when is_map(info) ->
            Map.merge(
              %{
                status: :ok,
                profile: "ex_sandbox_bwrap_offline",
                runner: runner,
                ex_sandbox_version: ex_sandbox_vsn,
                host_fallback_allowed: false,
                reason: nil,
                message: "Linux ExSandbox + Bubblewrap worker verified"
              },
              info
            )

          {:error, reason} ->
            %{
              status: :blocked_fail_closed,
              profile: "ex_sandbox_bwrap_offline",
              runner: runner,
              ex_sandbox_version: ex_sandbox_vsn,
              host_fallback_allowed: false,
              reason: reason,
              message: "Blocked — Fail-Closed (Linux worker preflight failed: #{inspect(reason)})"
            }
        end

      true ->
        %{
          status: :blocked_fail_closed,
          profile: "ex_sandbox_bwrap_offline",
          runner: runner,
          ex_sandbox_version: ex_sandbox_vsn,
          host_fallback_allowed: false,
          reason: :unconfigured_linux_worker,
          message: "Blocked — Fail-Closed (No verified Linux sandbox runner available)"
        }
    end
  end

  defp summarize_preapproved_checks(opts) do
    opts
    |> Keyword.get(
      :preapproved_checks,
      Application.get_env(:beam, :preapproved_checks, [])
    )
    |> Enum.map(fn check ->
      %{
        name: Map.get(check, :name) || Map.get(check, "name") || "unnamed",
        runner_profile:
          Map.get(check, :runner_profile) ||
            Map.get(check, "runner_profile") ||
            "ex_sandbox_bwrap_offline",
        preapproved_offline:
          Map.get(check, :preapproved_offline) ||
            Map.get(check, "preapproved_offline") ||
            false
      }
    end)
  end

  defp summarize_permitted_connectors(opts) do
    opts
    |> Keyword.get(
      :permitted_connectors,
      Application.get_env(:beam, :permitted_connectors, [])
    )
    |> Enum.map(fn conn_cfg ->
      # Never expose secrets, tokens, or credentials in preflight summaries.
      %{
        connector: Map.get(conn_cfg, :connector) || Map.get(conn_cfg, "connector") || "unknown",
        scope:
          (Map.get(conn_cfg, :scope) || Map.get(conn_cfg, "scope") || "read_only")
          |> to_string()
          |> Redactor.redact(),
        enabled: Map.get(conn_cfg, :enabled) || Map.get(conn_cfg, "enabled") || false
      }
    end)
  end

  defp should_probe_acp?(opts) do
    case Keyword.fetch(opts, :probe_acp) do
      {:ok, val} ->
        val == true

      :error ->
        Keyword.get(opts, :broadcast, false) == true or
          Application.get_env(:beam, :preflight_probe_acp_default, true) == true
    end
  end

  defp find_kiro_executable(probe_opts) do
    explicit = Keyword.get(probe_opts, :executable)

    cond do
      is_binary(explicit) and explicit != "" ->
        if File.exists?(explicit), do: explicit, else: System.find_executable(explicit)

      Keyword.has_key?(probe_opts, :executable) ->
        nil

      true ->
        Application.get_env(:beam, :kiro_executable) ||
          System.find_executable("kiro-cli") ||
          System.find_executable("kiro")
    end
  end

  defp probe_kiro_via_acp(exe, adapter, probe_opts) do
    acp_report =
      probe_opts
      |> Keyword.put_new(:executable, exe)
      |> Keyword.put_new(:probe_session, true)
      |> ACPPreflight.probe()

    %{
      status: acp_report.status,
      adapter: adapter,
      executable: acp_report.executable || exe,
      version: acp_report.version,
      protocol_version: acp_report.protocol_version,
      auth_status: acp_report.auth_status,
      models: acp_report.models || [],
      efforts: acp_report.efforts || [],
      effort_config_id: acp_report.effort_config_id,
      capabilities: acp_report.capabilities,
      message: acp_report.message
    }
  rescue
    error ->
      %{
        status: :error,
        adapter: adapter,
        executable: exe,
        version: nil,
        protocol_version: nil,
        auth_status: :error,
        models: [],
        efforts: [],
        effort_config_id: nil,
        message: "kiro ACP probe failed: #{Exception.message(error) |> Redactor.redact()}"
      }
  end

  defp probe_kiro_binary(exe, adapter) do
    case System.cmd(exe, ["--version"], env: kiro_env(), stderr_to_stdout: true) do
      {output, 0} ->
        version = output |> String.trim() |> Redactor.redact()

        %{
          status: :ok,
          adapter: adapter,
          executable: exe,
          version: version,
          protocol_version: nil,
          auth_status: :unknown_until_session_probe,
          models: [],
          efforts: [],
          effort_config_id: nil,
          message: "#{version} detected (capabilities verified at ACP session init)"
        }

      {output, code} ->
        %{
          status: :error,
          adapter: adapter,
          executable: exe,
          version: nil,
          protocol_version: nil,
          auth_status: :error,
          models: [],
          efforts: [],
          effort_config_id: nil,
          message: "kiro-cli exited with #{code}: #{output |> String.trim() |> Redactor.redact()}"
        }
    end
  rescue
    error ->
      %{
        status: :error,
        adapter: adapter,
        executable: exe,
        version: nil,
        protocol_version: nil,
        auth_status: :error,
        models: [],
        efforts: [],
        effort_config_id: nil,
        message: "kiro-cli probe failed: #{Exception.message(error) |> Redactor.redact()}"
      }
  end

  defp git_works?(exe) do
    case System.cmd(exe, ["--version"], env: git_env(), stderr_to_stdout: true) do
      {_out, 0} -> true
      _ -> false
    end
  rescue
    _ -> false
  end

  defp git_worktree_supported?(exe) do
    case System.cmd(exe, ["worktree", "-h"], env: git_env(), stderr_to_stdout: true) do
      {output, status} when status in [0, 129] ->
        String.contains?(output, "git worktree")

      _ ->
        false
    end
  rescue
    _ -> false
  end

  defp git_env do
    scrubbed_env([
      {"GIT_TERMINAL_PROMPT", "0"},
      {"GIT_CONFIG_NOSYSTEM", "1"},
      {"GIT_CONFIG_GLOBAL", "/dev/null"},
      {"LC_ALL", "C"}
    ])
  end

  defp kiro_env do
    scrubbed_env([
      {"NO_COLOR", "1"},
      {"GIT_TERMINAL_PROMPT", "0"}
    ])
  end

  defp scrubbed_env(extra) do
    unsets =
      System.get_env()
      |> Map.keys()
      |> Enum.filter(&Regex.match?(@sensitive_env_regex, &1))
      |> Enum.map(&{&1, nil})

    unsets ++ extra
  end

  defp host_os_label do
    {family, name} = :os.type()
    "#{family}/#{name}"
  end

  defp broadcast_report(report) do
    if Process.whereis(Beam.PubSub) do
      Phoenix.PubSub.broadcast(Beam.PubSub, @topic, {:preflight_updated, report})
    end

    :ok
  end
end
