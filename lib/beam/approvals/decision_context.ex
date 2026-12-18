defmodule Beam.Approvals.DecisionContext do
  @moduledoc false
  alias Beam.Approvals.Expiry
  alias Beam.Approvals.Resources
  import Ecto.Query
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  @max_budget_increase_delta 10
  @approve_once_kinds ~w(
    scope_expansion
    effort_mismatch_fallback
    budget_increase
    human_critical_review
    git_publish_pr
  )

  # ---------------------------------------------------------------------------
  # Query API
  # ---------------------------------------------------------------------------

  def load_fetch_external_action(
        repo,
        %PendingDecision{consumed_external_action_id: ext_id} = decision
      ) do
    if is_binary(ext_id) do
      repo.get(ExternalAction, ext_id)
    else
      ExternalAction
      |> where(
        [ea],
        ea.pending_decision_id == ^decision.id and ea.action_kind == "connector_fetch"
      )
      |> limit(1)
      |> repo.one()
    end
  end

  def record_receipt!(
        repo,
        scope_key,
        request_id,
        run_id,
        actor,
        command_name,
        payload_digest,
        outcome,
        result_map
      ) do
    case Events.record_command_receipt(
           scope_key,
           request_id,
           command_name,
           result_map,
           repo: repo,
           run_id: run_id,
           actor: actor.id,
           payload_digest: payload_digest,
           outcome: outcome
         ) do
      {:ok, receipt} -> receipt
      {:replayed, receipt} -> receipt
      {:error, reason} -> repo.rollback(reason)
    end
  end

  def current_inputs_digest(%Run{} = run, nil) do
    run.data_sources_json
    |> Resources.decode_json_list()
    |> Policy.compute_inputs_digest()
  end

  def current_inputs_digest(_run, %Task{} = task) do
    task.input_refs_json
    |> Resources.decode_json_list()
    |> Policy.compute_inputs_digest()
  end

  def active_commit_sha(%Run{candidate_commit_sha: sha}) when is_binary(sha) and sha != "",
    do: sha

  def active_commit_sha(%Run{head_commit_sha: sha}), do: sha

  def server_descriptions_for_kind("human_critical_review", run, _task, _res, _attrs) do
    sha = active_commit_sha(run)
    short = String.slice(sha, 0, 7)

    {
      "Record explicit human Critical review approval for candidate commit `#{short}` (#{sha}).",
      "Nothing leaves the machine. Decision is persisted locally in SQLite.",
      "Unlocks Critical review gate for exact candidate commit `#{short}`.",
      "Review candidate changes in ReviewLive, record human approval, or increase Opus budget (+1 turn)."
    }
  end

  def server_descriptions_for_kind("budget_increase", run, _task, res, _attrs) do
    delta = Resources.fetch_int(res, :delta) || 1

    {
      "Increase root run Opus turn allowance by +#{delta} turn(s) (from #{run.opus_turn_allowance} to #{run.opus_turn_allowance + delta}).",
      "Nothing leaves the machine immediately. Future Opus turns remain explicitly gated.",
      "Permits #{delta} additional Opus turn(s) for this run.",
      "Approve to grant +#{delta} Opus turn(s), or Deny to proceed without extra Opus spend."
    }
  end

  def server_descriptions_for_kind("git_publish_pr", run, _task, res, _attrs) do
    sha = active_commit_sha(run)
    short = String.slice(sha, 0, 7)

    branch =
      Resources.fetch_str(res, :target_branch) ||
        Resources.fetch_str(res, :head_branch) || "safe draft branch"

    {
      "Push verified candidate commit `#{short}` (#{sha}) to `#{branch}` and open one Draft Pull Request.",
      "Commits for candidate `#{short}` are pushed to the configured remote draft branch only after Git.Safety verification.",
      "Creates one Draft PR bound by deterministic idempotency key.",
      "Deliver locally to a local branch instead if remote push is not desired."
    }
  end

  def server_descriptions_for_kind("scope_expansion", _run, task, res, _attrs) do
    target =
      (task && task.logical_key) || Resources.fetch_str(res, :scope) ||
        "proposed scope"

    {
      "Expand authorized execution scope for `#{target}`.",
      "Nothing leaves the machine.",
      "Unblocks scoped task execution under existing sandbox and write-path guardrails.",
      "Deny to keep original scope; independent tasks continue undisturbed."
    }
  end

  def server_descriptions_for_kind("effort_mismatch_fallback", run, _task, _res, _attrs) do
    {
      "Authorize effort fallback for planner `#{run.active_planner}` (requested effort `#{run.requested_effort}`, active `#{run.active_effort}`).",
      "Nothing leaves the machine. Zero Opus turns are spent silently.",
      "Resumes planning with the explicitly chosen fallback policy.",
      "Deny to keep run paused until ACP effort support is available."
    }
  end

  def server_descriptions_for_kind(_kind, _run, _task, _res, _attrs) do
    {
      "Authorize scoped run operation.",
      "Nothing leaves the machine.",
      "Unblocks the dependent task.",
      "Deny to leave dependent work blocked while independent tasks continue."
    }
  end

  def default_action_type("test_access_fetch"), do: "read_file"

  def default_action_type("git_publish_pr"), do: "git_create_pr"

  def default_action_type("human_critical_review"), do: "human_critical_review"

  def default_action_type("budget_increase"), do: "budget_increase"

  def default_action_type("scope_expansion"), do: "scope_expansion"

  def default_action_type("effort_mismatch_fallback"), do: "effort_mismatch_fallback"

  def default_action_type(_), do: "approve_once"

  def resolve_decision_kind(attrs) do
    case Resources.fetch_any(attrs, :decision_kind) do
      nil ->
        if not is_nil(
             Resources.fetch_any(attrs, :resource) ||
               Resources.fetch_any(attrs, :external_resource)
           ) do
          "test_access_fetch"
        else
          "scope_expansion"
        end

      kind when is_atom(kind) ->
        Atom.to_string(kind)

      kind when is_binary(kind) ->
        String.trim(kind)

      other ->
        to_string(other)
    end
  end

  def normalize_action(action) when is_atom(action), do: action

  def normalize_action("fetch_once"), do: :fetch_once

  def normalize_action("approve_once"), do: :approve_once

  def normalize_action("deny"), do: :deny

  def normalize_action(other), do: other

  def action_allowed_for_kind?(:deny, _kind), do: true

  def action_allowed_for_kind?(:fetch_once, "test_access_fetch"), do: true

  def action_allowed_for_kind?(:approve_once, kind), do: kind in @approve_once_kinds

  def action_allowed_for_kind?(_, _), do: false

  def decode_rejected_reason(%{"error" => "policy_blocked_no_override"}),
    do: :policy_blocked_no_override

  def decode_rejected_reason(%{"error" => "already_decided", "status" => s}),
    do: {:already_decided, s}

  def decode_rejected_reason(%{"error" => "decision_expired"}), do: :decision_expired

  def decode_rejected_reason(%{"error" => "decision_invalidated_drift"}),
    do: :decision_invalidated_drift

  def decode_rejected_reason(%{"error" => "reconcile_uncertain_fetch_first"}),
    do: :reconcile_uncertain_fetch_first

  def decode_rejected_reason(%{"error" => "invalid_action_for_decision_kind"}),
    do: :invalid_action_for_decision_kind

  def decode_rejected_reason(%{"error" => "budget_delta_mismatch"}), do: :budget_delta_mismatch

  def decode_rejected_reason(%{"error" => "invalid_budget_delta"}), do: :invalid_budget_delta

  def decode_rejected_reason(%{"error" => "silent_opus_fallback_forbidden"}),
    do: :silent_opus_fallback_forbidden

  def decode_rejected_reason(%{"error" => err}), do: {:rejected, err}

  def decode_rejected_reason(_), do: :rejected

  def sanitize_agent_rationale(nil), do: "No rationale provided by agent."

  def sanitize_agent_rationale(str) when is_binary(str) do
    trimmed = str |> Redactor.redact() |> String.trim()
    if trimmed == "", do: "No rationale provided by agent.", else: trimmed
  end

  def sanitize_agent_rationale(_), do: "No rationale provided by agent."

  def fixture_mount_as(%{"path" => path}) when is_binary(path) do
    "/work/fixtures/" <> String.trim_leading(path, "/")
  end

  def fixture_mount_as(_), do: "/work/fixtures/fetched_fixture"

  def content_type_for_format(:json), do: "application/json"

  def content_type_for_format("json"), do: "application/json"

  def content_type_for_format(_), do: "text/plain"

  defp extract_delta_from_resource(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) ->
        cond do
          Map.has_key?(map, "delta") -> Map.get(map, "delta")
          Map.has_key?(map, "opus_turns_delta") -> Map.get(map, "opus_turns_delta")
          true -> nil
        end

      _ ->
        nil
    end
  end

  defp extract_delta_from_resource(map) when is_map(map) do
    cond do
      Map.has_key?(map, :delta) -> Map.get(map, :delta)
      Map.has_key?(map, "delta") -> Map.get(map, "delta")
      Map.has_key?(map, :opus_turns_delta) -> Map.get(map, :opus_turns_delta)
      Map.has_key?(map, "opus_turns_delta") -> Map.get(map, "opus_turns_delta")
      true -> nil
    end
  end

  defp extract_delta_from_resource(_), do: nil

  def canonicalize_general_resource("budget_increase", _project, _run, raw_resource, attrs) do
    attr_delta = Resources.fetch_any(attrs, :delta)
    attr_opus_delta = Resources.fetch_any(attrs, :opus_turns_delta)
    res_delta = extract_delta_from_resource(raw_resource)

    raw_delta =
      cond do
        not is_nil(attr_delta) -> attr_delta
        not is_nil(attr_opus_delta) -> attr_opus_delta
        not is_nil(res_delta) -> res_delta
        true -> 1
      end

    if is_integer(raw_delta) and raw_delta >= 1 and raw_delta <= @max_budget_increase_delta do
      canonical =
        raw_resource
        |> Expiry.stringify_map_keys()
        |> Map.delete("opus_turns_delta")
        |> Map.put("delta", raw_delta)

      {:ok, canonical}
    else
      {:error, :invalid_budget_delta}
    end
  end

  def canonicalize_general_resource("git_publish_pr", project, run, raw_resource, _attrs) do
    str_res = Expiry.stringify_map_keys(raw_resource)

    repo_val =
      Resources.fetch_str(str_res, :repo) ||
        Resources.fetch_str(str_res, :target_repo) || project.repo_url

    target_branch =
      Resources.fetch_str(str_res, :target_branch) ||
        Resources.fetch_str(str_res, :head_branch) ||
        "#{project.safe_publish_branch_prefix || "beam/"}run-#{String.slice(run.id, 0, 8)}"

    base_branch =
      Resources.fetch_str(str_res, :base_branch) || project.default_branch

    canonical =
      str_res
      |> Map.put("repo", repo_val)
      |> Map.put("target_branch", target_branch)
      |> Map.put("base_branch", base_branch)

    {:ok, canonical}
  end

  def canonicalize_general_resource(_kind, _project, _run, raw_resource, _attrs) do
    {:ok, Expiry.stringify_map_keys(raw_resource)}
  end

  def validate_budget_increase_params(decision, params) do
    raw_bound = extract_delta_from_resource(decision.resource_canonical)
    bound_delta = if is_nil(raw_bound), do: 1, else: raw_bound

    client_delta = Resources.fetch_any(params, :delta)
    client_opus_delta = Resources.fetch_any(params, :opus_turns_delta)

    cond do
      not (is_integer(bound_delta) and bound_delta >= 1 and
               bound_delta <= @max_budget_increase_delta) ->
        {:error, :invalid_budget_delta}

      not is_nil(client_delta) and not is_nil(client_opus_delta) and
          client_delta != client_opus_delta ->
        {:error, :budget_delta_mismatch}

      true ->
        supplied = if not is_nil(client_delta), do: client_delta, else: client_opus_delta

        cond do
          is_nil(supplied) ->
            {:ok, bound_delta}

          not is_integer(supplied) or supplied < 1 ->
            {:error, :invalid_budget_delta}

          supplied != bound_delta ->
            {:error, :budget_delta_mismatch}

          supplied > @max_budget_increase_delta ->
            {:error, :invalid_budget_delta}

          true ->
            {:ok, bound_delta}
        end
    end
  end

  def invalid_effort_fallback_param?(params) when is_map(params) do
    case Resources.fetch_str(params, :effort_fallback_policy) ||
           Resources.fetch_str(params, :fallback_policy) do
      nil -> false
      "downgrade_to_haiku_standard" -> false
      _other -> true
    end
  end

  def invalid_effort_fallback_param?(_), do: false
end
