defmodule Beam.Approvals.Transitions do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Effects
  alias Beam.Approvals.Resources
  alias Beam.Events
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations

  def apply_decision_transition(
        repo,
        actor,
        decision,
        _run,
        _task,
        :fetch_once,
        params,
        scope_key,
        request_id,
        payload_digest,
        now_utc,
        now_iso
      ) do
    run_id = decision.run_id

    note =
      Resources.fetch_str(params, :decision_note) ||
        Resources.fetch_str(params, :note)

    idem_key =
      Validations.sha256_hex(
        "connector_fetch:#{run_id}:#{decision.id}:#{decision.request_binding_digest}"
      )

    ext_id = Validations.uuid7()

    ext_changeset =
      ExternalAction.changeset(%ExternalAction{}, %{
        id: ext_id,
        run_id: run_id,
        task_id: decision.task_id,
        attempt_id: decision.attempt_id,
        pending_decision_id: decision.id,
        action_kind: "connector_fetch",
        idempotency_key: idem_key,
        candidate_commit_sha: decision.candidate_commit_sha,
        target_params_json: decision.resource_canonical,
        status: "planned"
      })

    case repo.insert(ext_changeset) do
      {:ok, %ExternalAction{} = ext_action} ->
        %{num_rows: changed} =
          repo.query!(
            """
            UPDATE pending_decisions
            SET status = 'approved_consumed',
                decided_by = ?1,
                decided_at = ?2,
                decision_request_id = ?3,
                decision_note = ?4,
                consumed_external_action_id = ?5,
                updated_at = ?2
            WHERE id = ?6 AND status = 'pending'
            """,
            [actor.id, now_iso, request_id, note, ext_action.id, decision.id]
          )

        if changed != 1 do
          repo.rollback({:already_decided, "approved_consumed"})
        end

        updated_decision = repo.get!(PendingDecision, decision.id)

        event =
          Events.append_event!(
            run_id,
            %{
              event_type: "decision_approved",
              entity_type: "pending_decision",
              entity_id: decision.id,
              actor: actor.id,
              occurred_at: now_utc,
              payload: %{
                decision_id: decision.id,
                decision_kind: decision.decision_kind,
                action: "fetch_once",
                task_id: decision.task_id,
                external_action_id: ext_action.id,
                idempotency_key: idem_key,
                request_binding_digest: decision.request_binding_digest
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
          "decision_fetch_once",
          payload_digest,
          "accepted",
          %{
            "decision_id" => decision.id,
            "status" => "approved_consumed",
            "external_action_id" => ext_action.id
          }
        )

        {:ok, {:fetch_once_approved, updated_decision, ext_action, event}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def apply_decision_transition(
        repo,
        actor,
        decision,
        run,
        task,
        :approve_once,
        params,
        scope_key,
        request_id,
        payload_digest,
        now_utc,
        now_iso
      ) do
    run_id = decision.run_id

    note =
      Resources.fetch_str(params, :decision_note) ||
        Resources.fetch_str(params, :note)

    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE pending_decisions
        SET status = 'approved_consumed',
            decided_by = ?1,
            decided_at = ?2,
            decision_request_id = ?3,
            decision_note = ?4,
            updated_at = ?2
        WHERE id = ?5 AND status = 'pending'
        """,
        [actor.id, now_iso, request_id, note, decision.id]
      )

    if changed != 1 do
      repo.rollback({:already_decided, "approved_consumed"})
    end

    extra_events =
      Effects.apply_approve_once_effect!(
        repo,
        decision,
        run,
        task,
        params,
        actor,
        now_utc,
        now_iso
      )

    updated_decision = repo.get!(PendingDecision, decision.id)

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "decision_approved",
          entity_type: "pending_decision",
          entity_id: decision.id,
          actor: actor.id,
          occurred_at: now_utc,
          payload: %{
            decision_id: decision.id,
            decision_kind: decision.decision_kind,
            action: "approve_once",
            task_id: decision.task_id,
            candidate_commit_sha: decision.candidate_commit_sha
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
      "decision_approve_once",
      payload_digest,
      "accepted",
      %{
        "decision_id" => decision.id,
        "status" => "approved_consumed"
      }
    )

    {:ok, {:decided, updated_decision, [event | extra_events], true}}
  end

  def apply_decision_transition(
        repo,
        actor,
        decision,
        _run,
        task,
        :deny,
        params,
        scope_key,
        request_id,
        payload_digest,
        now_utc,
        now_iso
      ) do
    run_id = decision.run_id

    note =
      Resources.fetch_str(params, :decision_note) ||
        Resources.fetch_str(params, :note)

    remediation =
      decision.blocker_remediation ||
        "Access denied. Dependent check left unverified while independent work continues; attach an approved local sanitized snapshot to verify offline."

    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE pending_decisions
        SET status = 'denied',
            decided_by = ?1,
            decided_at = ?2,
            decision_request_id = ?3,
            decision_note = ?4,
            blocker_remediation = ?5,
            updated_at = ?2
        WHERE id = ?6 AND status = 'pending'
        """,
        [actor.id, now_iso, request_id, note, remediation, decision.id]
      )

    if changed != 1 do
      repo.rollback({:already_decided, "denied"})
    end

    # Only block the dependent task; leave all independent tasks untouched!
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

    updated_decision = repo.get!(PendingDecision, decision.id)

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "decision_denied",
          entity_type: "pending_decision",
          entity_id: decision.id,
          actor: actor.id,
          occurred_at: now_utc,
          payload: %{
            decision_id: decision.id,
            decision_kind: decision.decision_kind,
            action: "deny",
            task_id: decision.task_id,
            blocker_remediation: remediation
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
      "decision_deny",
      payload_digest,
      "accepted",
      %{
        "decision_id" => decision.id,
        "status" => "denied"
      }
    )

    {:ok, {:decided, updated_decision, [event], true}}
  end
end
