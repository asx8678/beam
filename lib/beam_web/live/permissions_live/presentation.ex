defmodule BeamWeb.PermissionsLive.Presentation do
  @moduledoc false

  import BeamWeb.RunComponents, only: [short_sha: 1, short_id: 1, format_utc: 1]
  alias Beam.Schemas.PendingDecision

  use BeamWeb, :html

  def decision_title(%PendingDecision{decision_kind: "test_access_fetch"} = decision) do
    resource = decode_json_map(decision.resource_canonical)

    case resource["connector"] do
      "azure_devops" -> "Read one Azure DevOps file?"
      nil -> "Read one external test file?"
      other -> "Read one #{other} file?"
    end
  end

  def decision_title(%PendingDecision{decision_kind: "git_publish_pr"}),
    do: "Publish Draft Pull Request?"

  def decision_title(%PendingDecision{decision_kind: "human_critical_review"}),
    do: "Record human Critical review?"

  def decision_title(%PendingDecision{decision_kind: "budget_increase"}),
    do: "Increase Opus turn budget?"

  def decision_title(%PendingDecision{decision_kind: "scope_expansion"}),
    do: "Approve scope expansion?"

  def decision_title(%PendingDecision{decision_kind: "effort_mismatch_fallback"}),
    do: "Confirm planner effort fallback?"

  def decision_title(%PendingDecision{decision_kind: kind}),
    do: "Approve #{kind}?"

  def test_summary_line(decision, run, task) do
    run_label =
      cond do
        run && non_blank(run.pr_ref) -> run.pr_ref
        run && non_blank(run.pr_url) -> run.pr_url
        run -> "Run #{short_id(run.id)}"
        true -> "Run #{short_id(decision.run_id)}"
      end

    check_label = decision.check_name || (task && task.logical_key) || decision.decision_kind

    worker_label =
      case task && task.worker_profile do
        "haiku_read_only" -> "Haiku"
        "haiku_edit" -> "Haiku"
        "haiku_reviewer" -> "Haiku Reviewer"
        "haiku_max_planner" -> "Haiku Max"
        "opus_planner" -> "Opus"
        "opus_reviewer" -> "Opus Reviewer"
        "deterministic_sandbox" -> "Offline Sandbox"
        "deterministic_git" -> "Git Publisher"
        _ -> "Orchestrator / Policy"
      end

    "#{run_label} · #{check_label} · #{worker_label} · revision #{short_sha(decision.candidate_commit_sha)}"
  end

  def format_runner_profile("ex_sandbox_bwrap_offline"),
    do: "ExSandbox · Bubblewrap on Linux · Offline"

  def format_runner_profile(nil), do: "ExSandbox · Bubblewrap on Linux · Offline"

  def format_runner_profile(other), do: other

  def validity_statement(%PendingDecision{decision_kind: "test_access_fetch"} = decision) do
    "One fetch for this run and check. Expires at #{format_utc(decision.expires_at)}."
  end

  def validity_statement(decision) do
    "Single-use grant bound to this run and revision. Expires at #{format_utc(decision.expires_at)}."
  end

  def policy_rule_for(decision) do
    resource = decode_json_map(decision.resource_canonical)
    resource["policy_rule"] || decision.action_type || "policy_prohibited"
  end

  def blocked_explanation(decision) do
    resource = decode_json_map(decision.resource_canonical)
    non_blank(decision.exact_operation) || non_blank(resource["reason"]) || "Blocked by policy."
  end

  def remaining_seconds(%DateTime{} = expires_at, %DateTime{} = now_utc) do
    DateTime.diff(expires_at, now_utc, :second)
  end

  def remaining_seconds(_, _), do: 0

  def iso8601_or_blank(%DateTime{} = dt), do: DateTime.to_iso8601(dt)

  def iso8601_or_blank(_), do: ""

  def history_status_tone("approved_consumed"), do: :ok

  def history_status_tone("denied"), do: :warn

  def history_status_tone("expired"), do: :danger

  def history_status_tone("invalidated"), do: :danger

  def history_status_tone(_), do: :neutral

  defp decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp decode_json_map(map) when is_map(map), do: map

  defp decode_json_map(_), do: %{}

  def default_snapshot_form do
    %{"name" => "", "path" => "", "sha256" => "", "notes" => ""}
  end

  def parse_optional_int(val) when is_integer(val), do: val

  def parse_optional_int(val) when is_binary(val) do
    case Integer.parse(String.trim(val)) do
      {n, ""} -> n
      _ -> nil
    end
  end

  def parse_optional_int(_), do: nil

  def non_blank(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  def non_blank(_), do: nil

  def maybe_put_non_blank(map, _key, nil), do: map

  def maybe_put_non_blank(map, _key, ""), do: map

  def maybe_put_non_blank(map, key, val), do: Map.put(map, key, val)

  def maybe_put_int(map, _key, nil), do: map

  def maybe_put_int(map, key, val) when is_integer(val), do: Map.put(map, key, val)
end
