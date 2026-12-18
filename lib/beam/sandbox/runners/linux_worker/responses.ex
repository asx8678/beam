defmodule Beam.Sandbox.Runners.LinuxWorker.Responses do
  @moduledoc false
  alias Beam.Sandbox.Runners.LinuxWorker.Configuration
  alias Beam.Redactor
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.CleanupReceipt
  alias Beam.Sandbox.Runner.RunResult
  @profile "ex_sandbox_bwrap_offline"

  def capability_report_from_payload(payload) do
    available? =
      Configuration.truthy?(payload["available?"]) and
        Configuration.truthy?(payload["userns_ok"]) and
        Configuration.truthy?(payload["netns_ok"]) and
        Configuration.truthy?(payload["cgroup_v2_ok"]) and
        not Configuration.docker_in_payload?(payload)

    reason =
      cond do
        Configuration.docker_in_payload?(payload) ->
          :docker_explicitly_excluded

        available? ->
          nil

        is_binary(payload["reason"]) ->
          Configuration.safe_reason_atom(payload["reason"])

        is_atom(payload["reason"]) and not is_nil(payload["reason"]) ->
          payload["reason"]

        true ->
          :linux_isolation_unavailable
      end

    %CapabilityReport{
      runner: Beam.Sandbox.Runners.LinuxWorker,
      available?: available?,
      status: if(available?, do: :ok, else: :blocked),
      profile: @profile,
      host_os: payload["host_os"] || "unix/linux",
      host_fallback_allowed: false,
      docker_excluded: true,
      bwrap_version: payload["bwrap_version"],
      ex_sandbox_version: payload["ex_sandbox_version"],
      hardening_tier: payload["hardening_tier"],
      userns_ok: Configuration.truthy?(payload["userns_ok"]),
      netns_ok: Configuration.truthy?(payload["netns_ok"]),
      cgroup_v2_ok: Configuration.truthy?(payload["cgroup_v2_ok"]),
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

  def build_remote_run_result(spec, resp, max_output_bytes) do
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
      stdout_truncated:
        stdout_r.was_truncated or
          Configuration.truthy?(resp["stdout_truncated"]),
      stderr_truncated:
        stderr_r.was_truncated or
          Configuration.truthy?(resp["stderr_truncated"]),
      duration_ms: resp["duration_ms"] || 0,
      cleanup_receipt: cleanup,
      reason: resp["reason"],
      runner: Beam.Sandbox.Runners.LinuxWorker,
      profile: @profile,
      environment_digest: resp["environment_digest"],
      finished_at: DateTime.utc_now(),
      metadata: resp["metadata"] || %{}
    }
  end

  def cleanup_receipt_from_payload(execution_id, payload) do
    %CleanupReceipt{
      execution_id: execution_id,
      cleaned?: Configuration.truthy?(payload["cleaned?"]),
      work_dir: payload["work_dir"],
      work_dir_removed?: Configuration.truthy?(payload["work_dir_removed?"]),
      processes_terminated?: Configuration.truthy?(payload["processes_terminated?"]),
      remaining_pids: payload["remaining_pids"] || [],
      cgroup_cleaned?: Configuration.truthy?(payload["cgroup_cleaned?"]),
      reason: payload["reason"],
      verified_at: DateTime.utc_now()
    }
  end
end
