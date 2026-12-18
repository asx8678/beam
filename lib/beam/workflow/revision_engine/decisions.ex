defmodule Beam.Workflow.RevisionEngine.Decisions do
  @moduledoc false
  alias Beam.Workflow.RevisionEngine.Admission
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations
  @default_decision_ttl_sec 300

  def insert_policy_pending_decision!(
        repo,
        run,
        project,
        task_id,
        decision_kind,
        outcome,
        status,
        pd,
        op,
        active_sha,
        now_utc
      ) do
    inputs_digest =
      pd.inputs_digest || SandboxPolicy.compute_inputs_digest(op["pinned_inputs"] || [])

    resource_canonical = pd.resource_canonical || op["resource"] || %{}
    policy_version = pd.policy_version || project.policy_version || run.policy_version_snapshot

    binding_digest =
      pd.binding_digest ||
        SandboxPolicy.compute_request_binding_digest(%{
          run_id: run.id,
          task_id: task_id,
          attempt_id: nil,
          check_name: op["check_name"],
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: active_sha,
          target_revision_sha: pd.target_revision_sha,
          inputs_digest: inputs_digest,
          policy_version: policy_version,
          runner_profile: pd.profile || SandboxPolicy.default_profile(),
          action_type: pd.action_type || op["operation"] || "read_file",
          resource_canonical: resource_canonical
        })

    existing =
      if status == "pending" do
        Admission.find_existing_pending_decision(
          repo,
          run.id,
          binding_digest
        )
      else
        nil
      end

    case existing do
      %PendingDecision{} = found ->
        {found, false}

      nil ->
        dec =
          %PendingDecision{}
          |> PendingDecision.changeset(%{
            id: Validations.uuid7(),
            run_id: run.id,
            task_id: task_id,
            decision_kind: decision_kind,
            policy_outcome: outcome,
            check_name: op["check_name"],
            runner_profile: pd.profile || SandboxPolicy.default_profile(),
            policy_version: policy_version,
            base_commit_sha: pd.base_commit_sha || run.base_commit_sha,
            candidate_commit_sha: pd.candidate_commit_sha || active_sha,
            target_revision_sha: pd.target_revision_sha,
            inputs_digest: inputs_digest,
            request_binding_digest: binding_digest,
            action_type: pd.action_type || op["operation"] || "read_file",
            resource_canonical: resource_canonical,
            exact_operation:
              pd.exact_operation || pd.reason || "Policy evaluation for #{op["check_name"]}",
            what_leaves_machine: pd.what_leaves_machine || "None (blocked by policy)",
            what_test_receives: pd.what_test_receives || "None (blocked by policy)",
            agent_rationale: Redactor.redact(op["purpose"] || ""),
            blocker_remediation: pd.remediation,
            status: status,
            expires_at:
              pd.expires_at ||
                DateTime.add(now_utc, op["ttl_sec"] || @default_decision_ttl_sec, :second)
          })
          |> repo.insert!()

        {dec, true}
    end
  end

  def apply_escalate_ops!(_repo, _run, [], _actor, _now_utc), do: {[], []}

  def apply_escalate_ops!(repo, run, ops, actor, now_utc) do
    Enum.reduce(ops, {[], []}, fn op, {res_acc, ev_acc} ->
      case op["target"] do
        target when target in ["opus_strategy", "opus_final_review"] ->
          purpose = if target == "opus_final_review", do: "final_review", else: "strategy"

          case check_opus_escalation_eligibility(repo, run, purpose) do
            :ok ->
              # Defer actual Budget.reserve_opus_turn/4 until RunServer dispatches Opus
              # so no orphaned 'reserved' rows leak if RunServer never dispatches it.
              ev =
                Events.append_event!(
                  run.id,
                  %{
                    event_type: "escalation_requested",
                    entity_type: "run",
                    entity_id: run.id,
                    actor: actor,
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: op["decision_id"],
                      target: target,
                      purpose: purpose,
                      reason: op["reason"],
                      question: op["decision_question"]
                    }
                  },
                  repo: repo
                )

              {res_acc ++
                 [
                   %{
                     decision_id: op["decision_id"],
                     target: target,
                     purpose: purpose,
                     status: :requested,
                     reason: op["reason"],
                     question: op["decision_question"]
                   }
                 ], ev_acc ++ [ev]}

            {:error, reason} ->
              ev =
                Events.append_event!(
                  run.id,
                  %{
                    event_type: "escalation_blocked",
                    entity_type: "run",
                    entity_id: run.id,
                    actor: actor,
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: op["decision_id"],
                      target: target,
                      reason: to_string(reason),
                      question: op["decision_question"]
                    }
                  },
                  repo: repo
                )

              {res_acc ++
                 [
                   %{
                     decision_id: op["decision_id"],
                     target: target,
                     status: :blocked,
                     reason: reason
                   }
                 ], ev_acc ++ [ev]}
          end

        "human_blocker" ->
          ev =
            Events.append_event!(
              run.id,
              %{
                event_type: "human_escalation_requested",
                entity_type: "run",
                entity_id: run.id,
                actor: actor,
                occurred_at: now_utc,
                payload: %{
                  decision_id: op["decision_id"],
                  reason: op["reason"],
                  question: op["decision_question"],
                  alternatives: op["alternatives"] || []
                }
              },
              repo: repo
            )

          {res_acc ++ [%{decision_id: op["decision_id"], status: :human_blocker}], ev_acc ++ [ev]}
      end
    end)
  end

  defp check_opus_escalation_eligibility(repo, run, purpose) do
    case Budget.summary(run.id, repo: repo) do
      {:ok, summary} ->
        cond do
          summary.has_uncertain_reconciling? ->
            {:error, :reconciliation_required}

          Budget.exceeds_credit_stop_cap?(run, 200_000) ->
            {:error, :credit_threshold_reached}

          summary.opus_turns_remaining <= 0 ->
            {:error, :opus_allowance_exhausted}

          run.risk_category == "critical" and purpose != "final_review" and
            not summary.final_review_satisfied? and summary.opus_turns_remaining <= 1 ->
            {:error, :reserved_for_final_review}

          true ->
            :ok
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  def apply_complete_task_ops!(_repo, [], _actor, _now_utc, _now_iso, _opts), do: {[], []}

  def apply_complete_task_ops!(repo, ops, actor, now_utc, now_iso, opts) do
    Enum.reduce(ops, {[], []}, fn op, {res_acc, ev_acc} ->
      task = op["resolved_task"]

      case Beam.Workflow.RevisionEngine.Completion.do_record_task_completion(
             repo,
             task.id,
             op["attempt_id"],
             op,
             actor,
             now_utc,
             now_iso,
             opts
           ) do
        {:ok, {:late_ignored, attempt, evs}} ->
          {res_acc ++ [%{task_id: task.id, status: :late_ignored, attempt: attempt}],
           ev_acc ++ evs}

        {:ok, {:recorded, rec, evs}} ->
          {res_acc ++ [rec], ev_acc ++ evs}

        {:error, reason} ->
          {res_acc ++ [%{task_id: task.id, status: :error, reason: reason}], ev_acc}
      end
    end)
  end
end
