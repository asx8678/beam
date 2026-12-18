defmodule Beam.Approvals.Receipts do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Drift
  alias Beam.Approvals.Evaluation
  alias Beam.Approvals.Persistence
  alias Beam.Approvals.Resources
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations

  def persist_blocked_decision(
        repo,
        run,
        project,
        task,
        attempt_id,
        attrs,
        policy_decision,
        now_utc,
        opts,
        broadcast?
      ) do
    active_sha = DecisionContext.active_commit_sha(run)
    inputs_digest = DecisionContext.current_inputs_digest(run, task)
    actor = Keyword.get(opts, :actor, "system") |> to_string()
    now_iso = Validations.iso8601_usec(now_utc)

    decision_kind =
      case DecisionContext.resolve_decision_kind(attrs) do
        kind when is_binary(kind) -> kind
        _ -> "test_access_fetch"
      end

    pd = if match?(%PolicyDecision{}, policy_decision), do: policy_decision, else: nil

    policy_rule =
      (pd && pd.policy_rule) ||
        Resources.fetch_any(attrs, :policy_rule) ||
        :policy_prohibited

    reason =
      (pd && Resources.non_blank(pd.reason)) ||
        Resources.fetch_str(attrs, :reason) ||
        Resources.fetch_str(attrs, :exact_operation) ||
        "Action blocked unconditionally by policy (#{policy_rule})."

    remediation =
      (pd && Resources.non_blank(pd.remediation)) ||
        Resources.fetch_str(attrs, :blocker_remediation) ||
        Resources.fetch_str(attrs, :remediation) ||
        "Attach an approved sanitized local snapshot or adjust project policy in Setup."

    check_name =
      (pd && pd.check_name) || Resources.fetch_str(attrs, :check_name) ||
        (task && task.check_name)

    runner_profile =
      (pd && pd.profile) || Resources.fetch_str(attrs, :runner_profile) ||
        Policy.default_profile()

    action_type =
      Resources.fetch_str(attrs, :action_type) || "blocked_policy_request"

    resource_canonical =
      attrs
      |> Resources.fetch_any(:resource_canonical)
      |> case do
        nil ->
          Resources.fetch_any(attrs, :resource) ||
            Resources.fetch_any(attrs, :external_resource) || %{}

        other ->
          other
      end
      |> Resources.normalize_resource_map()
      |> Map.put_new("policy_rule", to_string(policy_rule))
      |> Map.put_new("reason", Redactor.redact(reason))

    agent_rationale =
      DecisionContext.sanitize_agent_rationale(
        (pd && pd.agent_rationale) ||
          Resources.fetch_str(attrs, :agent_rationale) ||
          Resources.fetch_str(attrs, :purpose)
      )

    # Blocked records carry a unique binding digest incorporating a nonce if needed,
    # though idx_decisions_dedup_pending only indexes status = 'pending'.
    binding_digest =
      Policy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: task && task.id,
        attempt_id: attempt_id,
        check_name: check_name,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: active_sha,
        target_revision_sha: nil,
        inputs_digest: inputs_digest,
        policy_version: project.policy_version,
        runner_profile: runner_profile,
        action_type: action_type,
        resource_canonical: resource_canonical
      })

    decision_attrs = %{
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt_id,
      decision_kind: decision_kind,
      policy_outcome: "blocked",
      check_name: check_name,
      runner_profile: runner_profile,
      policy_version: project.policy_version,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: active_sha,
      target_revision_sha: nil,
      inputs_digest: inputs_digest,
      request_binding_digest: binding_digest,
      action_type: action_type,
      resource_canonical: resource_canonical,
      exact_operation: "Blocked by policy (`#{policy_rule}`): #{Redactor.redact(reason)}",
      what_leaves_machine:
        "Nothing leaves the machine. Action is prohibited by policy and cannot be overridden.",
      what_test_receives: "Nothing. Execution is blocked by policy.",
      agent_rationale: agent_rationale,
      blocker_remediation: Redactor.redact(remediation),
      status: "blocked_no_override",
      expires_at: now_utc
    }

    tx_result =
      Persistence.run_in_immediate_tx(repo, fn ->
        changeset = PendingDecision.changeset(%PendingDecision{}, decision_attrs)

        case repo.insert(changeset) do
          {:ok, %PendingDecision{} = decision} ->
            if task do
              Drift.transition_task_for_decision!(
                repo,
                task,
                attempt_id,
                "blocked",
                "unverified",
                now_iso,
                now_utc
              )
            end

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "decision_blocked",
                  entity_type: "pending_decision",
                  entity_id: decision.id,
                  actor: actor,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision.id,
                    decision_kind: decision.decision_kind,
                    task_id: decision.task_id,
                    policy_rule: to_string(policy_rule),
                    reason: Redactor.redact(reason),
                    blocker_remediation: Redactor.redact(remediation)
                  }
                },
                repo: repo
              )

            {:ok, {decision, event}}

          {:error, cs} ->
            {:error, cs}
        end
      end)

    case tx_result do
      {:ok, {decision, event}} ->
        if broadcast? and not repo.in_transaction?() do
          Events.broadcast_after_commit(event)
        end

        {:ok, decision}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Decide Transaction Internals (§3.4(c))
  # ---------------------------------------------------------------------------

  def do_decide_tx(
        repo,
        actor,
        decision_id,
        normalized_action,
        raw_action,
        params,
        now_utc,
        opts
      ) do
    case repo.get(PendingDecision, decision_id) do
      nil ->
        {:error, :not_found}

      %PendingDecision{} = decision ->
        param_run_id = Resources.fetch_str(params, :run_id)

        if is_binary(param_run_id) and param_run_id != decision.run_id do
          {:error, :not_found}
        else
          run_id = decision.run_id
          scope_key = "run:#{run_id}"

          request_id =
            Resources.fetch_str(params, :request_id) ||
              "req_#{Validations.uuid7()}"

          payload_digest =
            Events.payload_digest(%{
              decision_id: decision_id,
              action: to_string(raw_action),
              expected_binding_digest: Resources.fetch_str(params, :expected_binding_digest),
              expected_policy_version: Resources.fetch_int(params, :expected_policy_version),
              note:
                Resources.fetch_str(params, :decision_note) ||
                  Resources.fetch_str(params, :note),
              delta:
                Resources.fetch_any(params, :delta) ||
                  Resources.fetch_any(params, :opus_turns_delta)
            })

          case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
            {:error, :request_id_conflict} ->
              {:error, :request_id_conflict}

            {:replayed, existing_receipt} ->
              handle_receipt_replay(repo, decision, existing_receipt)

            :miss ->
              Evaluation.evaluate_and_apply_decision(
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
              )
          end
        end
    end
  end

  defp handle_receipt_replay(repo, decision, receipt) do
    decoded =
      case Events.decode_receipt_response(receipt) do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    if receipt.outcome == "accepted" do
      ext_action =
        if decision.consumed_external_action_id do
          repo.get(ExternalAction, decision.consumed_external_action_id)
        else
          nil
        end

      {:ok,
       {:replayed_ok,
        %{
          decision: decision,
          external_action: ext_action,
          response: decoded
        }}}
    else
      reason = DecisionContext.decode_rejected_reason(decoded)
      {:ok, {:replayed_error, reason}}
    end
  end
end
