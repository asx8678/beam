defmodule Beam.Sandbox.Runners.BlockedLocal do
  @moduledoc """
  Fail-closed default sandbox runner used on macOS (or any non-Linux host) when
  no approved Linux worker is configured.

  Guarantees:
  - Always refuses execution with `{:error, :linux_isolation_unavailable}`.
  - Reports a blocked `CapabilityReport` (`available?: false`,
    `host_fallback_allowed: false`, `docker_excluded: true`).
  - Executes ZERO host OS commands (`System.cmd`, `Port.open`, `:os.cmd`, or
    subprocess probes are never called).
  """

  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunSpec}

  @behaviour Beam.Sandbox.Runner

  @profile "ex_sandbox_bwrap_offline"

  @impl Runner
  def capabilities(_opts \\ []) do
    host_os = host_os_label()
    ex_sandbox_vsn = ex_sandbox_version()

    digest =
      :crypto.hash(
        :sha256,
        Jason.encode!(%{
          runner: inspect(__MODULE__),
          profile: @profile,
          host_os: host_os,
          ex_sandbox_version: ex_sandbox_vsn,
          status: "blocked",
          reason: "linux_isolation_unavailable"
        })
      )
      |> Base.encode16(case: :lower)

    {:ok,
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
       reason: :linux_isolation_unavailable,
       message:
         "Blocked — Fail-Closed: Linux isolation is unavailable (no non-Docker Linux worker configured). Direct host execution is prohibited.",
       checked_at: DateTime.utc_now()
     }}
  end

  @impl Runner
  def preflight(_opts \\ []) do
    {:error, :linux_isolation_unavailable}
  end

  @impl Runner
  def run_check(%RunSpec{}, _opts \\ []) do
    {:error, :linux_isolation_unavailable}
  end

  @impl Runner
  def cancel(_execution_id, _opts \\ []) do
    {:error, :linux_isolation_unavailable}
  end

  @impl Runner
  def verify_cleanup(execution_id, _opts \\ []) when is_binary(execution_id) do
    {:ok,
     %CleanupReceipt{
       execution_id: execution_id,
       cleaned?: true,
       work_dir: nil,
       work_dir_removed?: true,
       processes_terminated?: true,
       remaining_pids: [],
       cgroup_cleaned?: true,
       reason: :no_execution_started,
       verified_at: DateTime.utc_now()
     }}
  end

  defp host_os_label do
    {family, name} = :os.type()
    "#{family}/#{name}"
  end

  defp ex_sandbox_version do
    case Application.spec(:ex_sandbox, :vsn) do
      vsn when is_list(vsn) -> List.to_string(vsn)
      _ -> nil
    end
  end
end
