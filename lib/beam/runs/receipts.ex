defmodule Beam.Runs.Receipts do
  @moduledoc false
  alias Beam.Runs.Parameters
  alias Beam.Events
  alias Beam.Schemas.Run

  def precheck_receipt_before_git(repo, scope_key, request_id, payload_digest) do
    case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
      :miss ->
        :ok

      {:replayed, receipt} ->
        case load_replayed_run(repo, receipt) do
          {:ok, {:replayed, run}} -> {:replayed_early, run}
          {:error, reason} -> {:error, reason}
        end

      {:error, :request_id_conflict} ->
        {:error, :request_id_conflict}
    end
  end

  def load_replayed_run(repo, receipt) do
    with {:ok, %{"run_id" => run_id}} <- Events.decode_receipt_response(receipt),
         %Run{} = run <- repo.get(Run, run_id) do
      {:ok, {:replayed, run}}
    else
      _ -> {:error, :replayed_run_not_found}
    end
  end

  def build_creation_digest(project_id, mode, goal, params) do
    Events.payload_digest(%{
      command: "create_and_start_run",
      project_id: project_id,
      mode: mode,
      goal: String.trim(goal),
      pr_url: Parameters.fetch_val(params, :pr_url),
      pr_ref: Parameters.fetch_val(params, :pr_ref),
      base_ref: Parameters.fetch_val(params, :base_ref),
      head_ref: Parameters.fetch_val(params, :head_ref),
      base_commit_sha: Parameters.fetch_val(params, :base_commit_sha),
      head_commit_sha: Parameters.fetch_val(params, :head_commit_sha),
      credit_limit_micros: Parameters.fetch_val(params, :credit_limit_micros),
      credit_stop_threshold_bps: Parameters.fetch_val(params, :credit_stop_threshold_bps),
      time_limit_sec: Parameters.fetch_val(params, :time_limit_sec),
      data_sources: Parameters.fetch_list(params, :data_sources),
      effort_fallback_policy: Parameters.fetch_val(params, :effort_fallback_policy),
      risk_category: Parameters.fetch_val(params, :risk_category),
      paths: Parameters.fetch_list(params, :paths),
      affected_systems: Parameters.fetch_list(params, :affected_systems),
      read_only_mode: mode == "pr_review" or Parameters.fetch_bool(params, :read_only_mode)
    })
  end

  def check_optional_receipt(_repo, _scope, nil, _payload), do: :ok

  def check_optional_receipt(_repo, _scope, "", _payload), do: :ok

  def check_optional_receipt(repo, scope_key, request_id, payload) do
    digest = Events.payload_digest(payload)

    case Events.check_command_receipt(scope_key, request_id, digest, repo: repo) do
      :miss -> :ok
      {:replayed, receipt} -> {:ok, {:replayed, receipt}}
      {:error, :request_id_conflict} -> {:error, :request_id_conflict}
    end
  end

  def record_optional_receipt!(_repo, _scope, nil, _cmd, _payload, _resp, _run_id, _actor),
    do: :ok

  def record_optional_receipt!(_repo, _scope, "", _cmd, _payload, _resp, _run_id, _actor),
    do: :ok

  def record_optional_receipt!(repo, scope_key, request_id, cmd, payload, resp, run_id, actor_id) do
    digest = Events.payload_digest(payload)

    {:ok, _} =
      Events.record_command_receipt(scope_key, request_id, cmd, resp,
        repo: repo,
        run_id: run_id,
        actor: actor_id,
        payload_digest: digest
      )

    :ok
  end
end
