defmodule Beam.Approvals.Requests do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Drift
  alias Beam.Approvals.Expiry
  alias Beam.Approvals.Persistence
  alias Beam.Approvals.Receipts
  alias Beam.Approvals.Resources
  import Ecto.Query
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations
  @default_ttl_sec 300

  def invalidate_for_drift(run_id, reason, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    actor = Keyword.get(opts, :actor, "system") |> to_string()
    reason_str = to_string(reason)

    tx_result =
      Persistence.run_in_immediate_tx(repo, fn ->
        query =
          PendingDecision
          |> where([d], d.run_id == ^run_id and d.status == "pending")
          |> Persistence.maybe_filter_field(:task_id, Keyword.get(opts, :task_id))
          |> Persistence.maybe_filter_candidate_not(Keyword.get(opts, :candidate_commit_sha_not))
          |> Persistence.maybe_filter_policy_lt(Keyword.get(opts, :policy_version_lt))
          |> order_by([d], asc: d.inserted_at, asc: d.id)

        decisions = repo.all(query)
        now_iso = Validations.iso8601_usec(now_utc)

        {invalidated_ids, events} =
          Enum.reduce(decisions, {[], []}, fn decision, {ids_acc, ev_acc} ->
            %{num_rows: changed} =
              repo.query!(
                """
                UPDATE pending_decisions
                SET status = 'invalidated',
                    updated_at = ?1
                WHERE id = ?2 AND status = 'pending'
                """,
                [now_iso, decision.id]
              )

            if changed == 1 do
              event =
                Events.append_event!(
                  run_id,
                  %{
                    event_type: "decision_invalidated",
                    entity_type: "pending_decision",
                    entity_id: decision.id,
                    actor: actor,
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: decision.id,
                      decision_kind: decision.decision_kind,
                      task_id: decision.task_id,
                      reason: reason_str
                    }
                  },
                  repo: repo
                )

              {[decision.id | ids_acc], [event | ev_acc]}
            else
              {ids_acc, ev_acc}
            end
          end)

        {:ok,
         %{
           invalidated_ids: Enum.reverse(invalidated_ids),
           count: length(invalidated_ids),
           events: Enum.reverse(events)
         }}
      end)

    case tx_result do
      {:ok, %{events: events} = result} ->
        if broadcast? and events != [] and not repo.in_transaction?() do
          Events.broadcast_after_commit(events)
        end

        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Request Creation Internals
  # ---------------------------------------------------------------------------

  def create_test_access_request(
        repo,
        run,
        project,
        task,
        attempt_id,
        attrs,
        opts,
        now_utc,
        broadcast?
      ) do
    active_sha = DecisionContext.active_commit_sha(run)
    inputs_digest = DecisionContext.current_inputs_digest(run, task)

    check_name =
      Resources.fetch_str(attrs, :check_name) || (task && task.check_name)

    raw_resource =
      Resources.fetch_any(attrs, :resource) ||
        Resources.fetch_any(attrs, :external_resource)

    agent_rationale =
      DecisionContext.sanitize_agent_rationale(
        Resources.fetch_str(attrs, :agent_rationale) ||
          Resources.fetch_str(attrs, :purpose)
      )

    policy_request =
      attrs
      |> Map.put(:run_id, run.id)
      |> Map.put(:task_id, task && task.id)
      |> Map.put(:attempt_id, attempt_id)
      |> Map.put(:check_name, check_name)
      |> Map.put(:base_commit_sha, run.base_commit_sha)
      |> Map.put(:candidate_commit_sha, active_sha)
      |> Map.put(:inputs_digest, inputs_digest)
      |> Map.put(:policy_version, project.policy_version)
      |> Map.put(:agent_rationale, agent_rationale)
      |> Resources.maybe_put_resource(raw_resource)

    policy_ctx = %{
      project: project,
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt_id,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: active_sha,
      environment_digest: run.environment_digest,
      policy_version: project.policy_version,
      now: now_utc,
      runner_capabilities: Keyword.get(opts, :runner_capabilities),
      runner_opts: Keyword.get(opts, :runner_opts, []),
      connector_opts: Keyword.get(opts, :connector_opts, [])
    }

    case Policy.evaluate(policy_request, policy_ctx) do
      {:blocked, %PolicyDecision{} = pd} ->
        case Receipts.persist_blocked_decision(
               repo,
               run,
               project,
               task,
               attempt_id,
               attrs,
               pd,
               now_utc,
               opts,
               broadcast?
             ) do
          {:ok, blocked_decision} -> {:blocked, blocked_decision}
          {:error, reason} -> {:error, reason}
        end

      {:automatic, %PolicyDecision{} = pd} ->
        {:automatic, pd}

      {:approval_needed, %PolicyDecision{} = pd} ->
        expires_at =
          if Resources.fetch_any(attrs, :expires_at) do
            Expiry.resolve_expires_at(attrs, now_utc, @default_ttl_sec)
          else
            pd.expires_at
            |> Expiry.clamp_expires_at(now_utc)
            |> Expiry.normalize_usec()
          end

        binding_digest =
          Policy.compute_request_binding_digest(%{
            run_id: run.id,
            task_id: task && task.id,
            attempt_id: attempt_id,
            check_name: pd.check_name,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: active_sha,
            target_revision_sha: pd.target_revision_sha,
            inputs_digest: inputs_digest,
            policy_version: project.policy_version,
            runner_profile: pd.profile,
            action_type: pd.action_type || "read_file",
            resource_canonical: pd.resource_canonical
          })

        decision_attrs = %{
          run_id: run.id,
          task_id: task && task.id,
          attempt_id: attempt_id,
          decision_kind: "test_access_fetch",
          policy_outcome: "approval_needed",
          check_name: pd.check_name,
          runner_profile: pd.profile,
          policy_version: project.policy_version,
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: active_sha,
          target_revision_sha: pd.target_revision_sha,
          inputs_digest: inputs_digest,
          request_binding_digest: binding_digest,
          action_type: pd.action_type || "read_file",
          resource_canonical: pd.resource_canonical || %{},
          exact_operation: pd.exact_operation,
          what_leaves_machine: pd.what_leaves_machine,
          what_test_receives: pd.what_test_receives,
          agent_rationale: agent_rationale,
          blocker_remediation: pd.remediation,
          status: "pending",
          expires_at: expires_at
        }

        persist_pending_decision(
          repo,
          run,
          task,
          attempt_id,
          decision_attrs,
          now_utc,
          opts,
          broadcast?
        )
    end
  end

  def create_general_request(
        repo,
        run,
        project,
        task,
        attempt_id,
        decision_kind,
        attrs,
        opts,
        now_utc,
        broadcast?
      ) do
    active_sha = DecisionContext.active_commit_sha(run)
    inputs_digest = DecisionContext.current_inputs_digest(run, task)

    check_name =
      Resources.fetch_str(attrs, :check_name) || (task && task.check_name)

    runner_profile =
      Resources.fetch_str(attrs, :runner_profile) || Policy.default_profile()

    ttl_sec =
      Expiry.clamp_ttl(Resources.fetch_int(attrs, :ttl_sec) || Keyword.get(opts, :ttl_sec))

    expires_at = Expiry.resolve_expires_at(attrs, now_utc, ttl_sec)

    action_type =
      Resources.fetch_str(attrs, :action_type) ||
        DecisionContext.default_action_type(decision_kind)

    raw_resource =
      Resources.normalize_resource_map(
        Resources.fetch_any(attrs, :resource_canonical) ||
          Resources.fetch_any(attrs, :resource)
      )

    target_revision_sha = Resources.fetch_str(attrs, :target_revision_sha)

    agent_rationale =
      DecisionContext.sanitize_agent_rationale(
        Resources.fetch_str(attrs, :agent_rationale) ||
          Resources.fetch_str(attrs, :reason)
      )

    with {:ok, resource_canonical} <-
           DecisionContext.canonicalize_general_resource(
             decision_kind,
             project,
             run,
             raw_resource,
             attrs
           ) do
      {exact_op, leaves_machine, test_receives, default_remediation} =
        DecisionContext.server_descriptions_for_kind(
          decision_kind,
          run,
          task,
          resource_canonical,
          attrs
        )

      binding_digest =
        Policy.compute_request_binding_digest(%{
          run_id: run.id,
          task_id: task && task.id,
          attempt_id: attempt_id,
          check_name: check_name,
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: active_sha,
          target_revision_sha: target_revision_sha,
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
        policy_outcome: "approval_needed",
        check_name: check_name,
        runner_profile: runner_profile,
        policy_version: project.policy_version,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: active_sha,
        target_revision_sha: target_revision_sha,
        inputs_digest: inputs_digest,
        request_binding_digest: binding_digest,
        action_type: action_type,
        resource_canonical: resource_canonical,
        exact_operation: exact_op,
        what_leaves_machine: leaves_machine,
        what_test_receives: test_receives,
        agent_rationale: agent_rationale,
        blocker_remediation:
          Resources.fetch_str(attrs, :blocker_remediation) || default_remediation,
        status: "pending",
        expires_at: expires_at
      }

      persist_pending_decision(
        repo,
        run,
        task,
        attempt_id,
        decision_attrs,
        now_utc,
        opts,
        broadcast?
      )
    end
  end

  defp persist_pending_decision(
         repo,
         run,
         task,
         attempt_id,
         decision_attrs,
         now_utc,
         opts,
         broadcast?
       ) do
    actor = Keyword.get(opts, :actor, "system") |> to_string()
    now_iso = Validations.iso8601_usec(now_utc)

    tx_result =
      Persistence.run_in_immediate_tx(repo, fn ->
        if Drift.has_uncertain_external_action?(
             repo,
             run.id,
             task && task.id,
             nil,
             decision_attrs.decision_kind
           ) do
          {:error, :reconcile_uncertain_fetch_first}
        else
          # Deduplicate pending decision by (run_id, request_binding_digest)
          existing =
            PendingDecision
            |> where(
              [d],
              d.run_id == ^run.id and
                d.request_binding_digest == ^decision_attrs.request_binding_digest and
                d.status == "pending"
            )
            |> repo.one()

          case existing do
            %PendingDecision{} = found ->
              {:ok, {:deduped, found}}

            nil ->
              changeset = PendingDecision.changeset(%PendingDecision{}, decision_attrs)

              case repo.insert(changeset) do
                {:ok, %PendingDecision{} = decision} ->
                  if task do
                    Drift.transition_task_for_decision!(
                      repo,
                      task,
                      attempt_id,
                      "awaiting_approval",
                      nil,
                      now_iso,
                      now_utc
                    )
                  end

                  event =
                    Events.append_event!(
                      run.id,
                      %{
                        event_type: "decision_requested",
                        entity_type: "pending_decision",
                        entity_id: decision.id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          decision_id: decision.id,
                          decision_kind: decision.decision_kind,
                          task_id: decision.task_id,
                          check_name: decision.check_name,
                          request_binding_digest: decision.request_binding_digest,
                          expires_at: Validations.iso8601_usec(decision.expires_at)
                        }
                      },
                      repo: repo
                    )

                  {:ok, {:created, decision, event}}

                {:error, cs} ->
                  {:error, cs}
              end
          end
        end
      end)

    case tx_result do
      {:ok, {:deduped, decision}} ->
        {:ok, decision}

      {:ok, {:created, decision, event}} ->
        if broadcast? and not repo.in_transaction?() do
          Events.broadcast_after_commit(event)
        end

        {:ok, decision}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
