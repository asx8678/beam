defmodule Beam.Approvals.Evaluation do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Drift
  alias Beam.Approvals.Resources
  alias Beam.Approvals.Transitions
  alias Beam.Events
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  @supported_actions [:fetch_once, :approve_once, :deny]

  def evaluate_and_apply_decision(
        repo,
        actor,
        decision,
        normalized_action,
        raw_action,
        params,
        scope_key,
        request_id,
        payload_digest,
        now_utc,
        opts
      ) do
    run_id = decision.run_id
    now_iso = Validations.iso8601_usec(now_utc)

    cond do
      # 1. Unconditional blocked_no_override guard — NO override permitted under any action
      decision.policy_outcome == "blocked" or decision.status == "blocked_no_override" ->
        DecisionContext.record_receipt!(
          repo,
          scope_key,
          request_id,
          run_id,
          actor,
          "decision_override_attempt",
          payload_digest,
          "rejected",
          %{
            "error" => "policy_blocked_no_override",
            "decision_id" => decision.id,
            "attempted_action" => to_string(raw_action)
          }
        )

        event =
          Events.append_event!(
            run_id,
            %{
              event_type: "decision_override_rejected",
              entity_type: "pending_decision",
              entity_id: decision.id,
              actor: actor.id,
              occurred_at: now_utc,
              payload: %{
                decision_id: decision.id,
                attempted_action: to_string(raw_action),
                reason: "policy_blocked_no_override"
              }
            },
            repo: repo
          )

        {:ok, {:rejected, :policy_blocked_no_override, [event]}}

      # 2. Validate action is known & valid for decision_kind
      normalized_action not in @supported_actions ->
        DecisionContext.record_receipt!(
          repo,
          scope_key,
          request_id,
          run_id,
          actor,
          "decision_decide",
          payload_digest,
          "rejected",
          %{
            "error" => "invalid_action",
            "action" => to_string(raw_action)
          }
        )

        {:ok, {:rejected, {:invalid_action, raw_action}, []}}

      not DecisionContext.action_allowed_for_kind?(
        normalized_action,
        decision.decision_kind
      ) ->
        DecisionContext.record_receipt!(
          repo,
          scope_key,
          request_id,
          run_id,
          actor,
          "decision_decide",
          payload_digest,
          "rejected",
          %{
            "error" => "invalid_action_for_decision_kind",
            "action" => Atom.to_string(normalized_action),
            "decision_kind" => decision.decision_kind
          }
        )

        {:ok, {:rejected, :invalid_action_for_decision_kind, []}}

      # 3. Single-use barrier
      decision.status != "pending" ->
        DecisionContext.record_receipt!(
          repo,
          scope_key,
          request_id,
          run_id,
          actor,
          "decision_#{normalized_action}",
          payload_digest,
          "rejected",
          %{
            "error" => "already_decided",
            "status" => decision.status
          }
        )

        {:ok, {:rejected, {:already_decided, decision.status}, []}}

      true ->
        run = repo.get!(Run, run_id)
        project = repo.get!(Project, run.project_id)
        task = if decision.task_id, do: repo.get(Task, decision.task_id), else: nil

        drift =
          Drift.detect_drift(
            decision,
            run,
            project,
            task,
            params,
            normalized_action,
            opts
          )

        cond do
          # 4. Expiry check (handles both task-scoped and nullable task_id decisions!)
          DateTime.compare(now_utc, decision.expires_at) != :lt ->
            %{num_rows: _} =
              repo.query!(
                "UPDATE pending_decisions SET status = 'expired', updated_at = ?1 WHERE id = ?2 AND status = 'pending'",
                [now_iso, decision.id]
              )

            if task do
              repo.query!(
                """
                UPDATE tasks
                SET status = 'blocked',
                    finding_status = 'unverified',
                    updated_at = ?1
                WHERE id = ?2
                """,
                [now_iso, task.id]
              )
            end

            event =
              Events.append_event!(
                run_id,
                %{
                  event_type: "decision_expired",
                  entity_type: "pending_decision",
                  entity_id: decision.id,
                  actor: actor.id,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision.id,
                    task_id: decision.task_id,
                    expires_at: Validations.iso8601_usec(decision.expires_at)
                  }
                },
                repo: repo
              )

            DecisionContext.record_receipt!(
              repo,
              scope_key,
              request_id,
              run_id,
              actor,
              "decision_#{normalized_action}",
              payload_digest,
              "rejected",
              %{
                "error" => "decision_expired",
                "decision_id" => decision.id
              }
            )

            {:ok, {:rejected, :decision_expired, [event]}}

          # 5. Live cryptographic binding & drift check
          drift != :ok ->
            {:drift, drift_reason} = drift
            drift_reason_str = Resources.format_drift_reason(drift_reason)

            repo.query!(
              "UPDATE pending_decisions SET status = 'invalidated', updated_at = ?1 WHERE id = ?2 AND status = 'pending'",
              [now_iso, decision.id]
            )

            event =
              Events.append_event!(
                run_id,
                %{
                  event_type: "decision_invalidated",
                  entity_type: "pending_decision",
                  entity_id: decision.id,
                  actor: actor.id,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision.id,
                    task_id: decision.task_id,
                    reason: drift_reason_str
                  }
                },
                repo: repo
              )

            DecisionContext.record_receipt!(
              repo,
              scope_key,
              request_id,
              run_id,
              actor,
              "decision_#{normalized_action}",
              payload_digest,
              "rejected",
              %{
                "error" => "decision_invalidated_drift",
                "reason" => drift_reason_str
              }
            )

            {:ok, {:rejected, :decision_invalidated_drift, [event]}}

          # 6. Restart reconciliation barrier (blocks on both in_flight and uncertain_needs_reconcile)
          Drift.has_uncertain_external_action?(
            repo,
            run_id,
            decision.task_id,
            decision.id,
            decision.decision_kind
          ) ->
            DecisionContext.record_receipt!(
              repo,
              scope_key,
              request_id,
              run_id,
              actor,
              "decision_#{normalized_action}",
              payload_digest,
              "rejected",
              %{
                "error" => "reconcile_uncertain_fetch_first",
                "decision_id" => decision.id
              }
            )

            {:ok, {:rejected, :reconcile_uncertain_fetch_first, []}}

          # 6b. Immutable budget_increase delta binding check
          normalized_action == :approve_once and decision.decision_kind == "budget_increase" and
              match?(
                {:error, _},
                DecisionContext.validate_budget_increase_params(decision, params)
              ) ->
            {:error, budget_err} =
              DecisionContext.validate_budget_increase_params(decision, params)

            DecisionContext.record_receipt!(
              repo,
              scope_key,
              request_id,
              run_id,
              actor,
              "decision_approve_once",
              payload_digest,
              "rejected",
              %{
                "error" => Atom.to_string(budget_err),
                "decision_id" => decision.id
              }
            )

            {:ok, {:rejected, budget_err, []}}

          # 6c. Guard effort_mismatch_fallback against silent Opus requests
          normalized_action == :approve_once and
            decision.decision_kind == "effort_mismatch_fallback" and
              DecisionContext.invalid_effort_fallback_param?(params) ->
            DecisionContext.record_receipt!(
              repo,
              scope_key,
              request_id,
              run_id,
              actor,
              "decision_approve_once",
              payload_digest,
              "rejected",
              %{
                "error" => "silent_opus_fallback_forbidden",
                "decision_id" => decision.id
              }
            )

            {:ok, {:rejected, :silent_opus_fallback_forbidden, []}}

          # 7. Atomic consumption / denial
          true ->
            Transitions.apply_decision_transition(
              repo,
              actor,
              decision,
              run,
              task,
              normalized_action,
              params,
              scope_key,
              request_id,
              payload_digest,
              now_utc,
              now_iso
            )
        end
    end
  end
end
