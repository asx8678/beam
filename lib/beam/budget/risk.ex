defmodule Beam.Budget.Risk do
  @moduledoc false
  alias Beam.Budget.Accounting
  alias Beam.Budget.Persistence
  import Ecto.Query
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Routing.Policy
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  @default_review_decision_ttl_sec 900

  def reclassify_risk(run_id, new_category, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        actor = opts |> Keyword.get(:actor, "risk_engine") |> to_string()
        reason = Keyword.get(opts, :reason)
        target_cat = Policy.normalize_risk(new_category)

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{} = run ->
                effective_cat = Policy.max_risk(run.risk_category, target_cat)

                new_allowance =
                  max(run.opus_turn_allowance, Policy.base_opus_allowance(effective_cat))

                final_req =
                  run.opus_final_review_required or
                    Policy.opus_final_review_required?(effective_cat)

                new_reason = reason || run.risk_reason || "Reclassified to #{effective_cat}"

                with {:ok, updated} <-
                       run
                       |> Run.changeset(%{
                         risk_category: effective_cat,
                         risk_reason: new_reason,
                         opus_turn_allowance: new_allowance,
                         opus_final_review_required: final_req
                       })
                       |> repo.update() do
                  event =
                    Events.append_event!(
                      run_id,
                      %{
                        event_type: "risk_reclassified",
                        entity_type: "run",
                        entity_id: run_id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          previous_risk_category: run.risk_category,
                          risk_category: effective_cat,
                          reason: new_reason,
                          previous_opus_turn_allowance: run.opus_turn_allowance,
                          opus_turn_allowance: new_allowance,
                          opus_turns_spent: run.opus_turns_spent,
                          opus_turns_reserved: run.opus_turns_reserved,
                          opus_final_review_required: final_req
                        }
                      },
                      repo: repo
                    )

                  {:ok, {updated, [event]}}
                end
            end
          end)

        Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
      end
    )
  end

  # ---------------------------------------------------------------------------
  # 5. Candidate Commit & PR Head Commit Drift Invalidation (Cross-Worker Contract)
  # ---------------------------------------------------------------------------

  def on_candidate_commit_changed(run_id, new_commit_sha, opts \\ [])
      when is_binary(run_id) and is_binary(new_commit_sha) do
    handle_commit_changed(:candidate, run_id, new_commit_sha, opts)
  end

  def on_pr_head_changed(run_id, new_head_sha, opts \\ [])
      when is_binary(run_id) and is_binary(new_head_sha) do
    handle_commit_changed(:pr_head, run_id, new_head_sha, opts)
  end

  defp handle_commit_changed(target_kind, run_id, raw_sha, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    new_sha = raw_sha |> String.trim() |> String.downcase()

    if not SandboxPolicy.valid_commit_sha?(new_sha) do
      {:error, {:invalid_commit_sha, raw_sha}}
    else
      Persistence.with_optional_dynamic_repo(
        repo,
        Keyword.get(opts, :dynamic_repo),
        fn ->
          now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
          now_iso = Validations.iso8601_usec(now_utc)

          preserve_ids =
            Keyword.get(opts, :preserve_evidence_ids, []) |> Enum.filter(&is_binary/1)

          default_actor = if target_kind == :candidate, do: "git_integrator", else: "pr_sync"
          actor = opts |> Keyword.get(:actor, default_actor) |> to_string()

          tx_res =
            Persistence.run_in_immediate_tx(repo, fn ->
              case repo.get(Run, run_id) do
                nil ->
                  {:error, :run_not_found}

                %Run{} = run ->
                  project = repo.get!(Project, run.project_id)

                  {old_sha, inv_reason, change_event_type} =
                    if target_kind == :candidate do
                      {run.candidate_commit_sha || run.head_commit_sha,
                       "candidate_commit_changed", "candidate_changed"}
                    else
                      {run.head_commit_sha, "pr_head_changed", "pr_head_changed"}
                    end

                  # 1. Update active commit SHA and clear review approvals bound to previous SHA
                  if target_kind == :candidate do
                    repo.query!(
                      """
                      UPDATE runs
                      SET candidate_commit_sha = ?1,
                          opus_final_review_candidate_sha = NULL,
                          human_critical_review_candidate_sha = NULL,
                          updated_at = ?2
                      WHERE id = ?3
                      """,
                      [new_sha, now_iso, run_id]
                    )
                  else
                    repo.query!(
                      """
                      UPDATE runs
                      SET head_commit_sha = ?1,
                          opus_final_review_candidate_sha = NULL,
                          human_critical_review_candidate_sha = NULL,
                          updated_at = ?2
                      WHERE id = ?3
                      """,
                      [new_sha, now_iso, run_id]
                    )
                  end

                  # 2. Invalidate stale evidence_items where commit_sha != new_sha (excluding preserve_evidence_ids)
                  invalidated_evidence_count =
                    invalidate_evidence_for_commit_change!(
                      repo,
                      run_id,
                      new_sha,
                      preserve_ids,
                      now_iso,
                      inv_reason
                    )

                  # 3. Expire prior Critical Opus final review(s) — NEVER refund spent turns!
                  %{num_rows: expired_reviews_count} =
                    repo.query!(
                      """
                      UPDATE budget_reservations
                      SET status = 'expired_candidate_changed',
                          expired_at = ?1,
                          updated_at = ?1
                      WHERE run_id = ?2
                        AND purpose = 'final_review'
                        AND status = 'spent'
                        AND (candidate_commit_sha IS NULL OR candidate_commit_sha != ?3)
                      """,
                      [now_iso, run_id, new_sha]
                    )

                  # 4. Invalidate stale 'pending' pending_decisions bound to previous commit SHA
                  %{num_rows: invalidated_decisions_count} =
                    repo.query!(
                      """
                      UPDATE pending_decisions
                      SET status = 'invalidated',
                          updated_at = ?1
                      WHERE run_id = ?2
                        AND status = 'pending'
                        AND candidate_commit_sha != ?3
                      """,
                      [now_iso, run_id, new_sha]
                    )

                  # 5. If Critical & 0 Opus turns remain, create human_critical_review pending decision
                  consumed = Accounting.count_consumed_opus_turns(repo, run_id)
                  remaining = run.opus_turn_allowance - consumed

                  {human_review_decision, expiry_events} =
                    if run.opus_final_review_required and remaining <= 0 do
                      decision =
                        ensure_human_critical_review_decision!(
                          repo,
                          run,
                          project,
                          new_sha,
                          now_utc
                        )

                      ev =
                        Events.append_event!(
                          run_id,
                          %{
                            event_type: "opus_review_expired_no_turns_remaining",
                            entity_type: "pending_decision",
                            entity_id: decision.id,
                            actor: actor,
                            occurred_at: now_utc,
                            payload: %{
                              decision_id: decision.id,
                              old_commit_sha: old_sha,
                              new_commit_sha: new_sha,
                              expired_reviews_count: expired_reviews_count,
                              opus_turn_allowance: run.opus_turn_allowance,
                              opus_turns_consumed: consumed
                            }
                          },
                          repo: repo
                        )

                      {decision, [ev]}
                    else
                      {nil, []}
                    end

                  # 6. Emit commit-changed + evidence-invalidated events
                  change_event =
                    Events.append_event!(
                      run_id,
                      %{
                        event_type: change_event_type,
                        entity_type: "run",
                        entity_id: run_id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          old_commit_sha: old_sha,
                          new_commit_sha: new_sha,
                          invalidated_evidence_count: invalidated_evidence_count,
                          expired_reviews_count: expired_reviews_count,
                          invalidated_decisions_count: invalidated_decisions_count
                        }
                      },
                      repo: repo
                    )

                  inv_events =
                    if invalidated_evidence_count > 0 do
                      [
                        Events.append_event!(
                          run_id,
                          %{
                            event_type: "evidence_invalidated",
                            entity_type: "run",
                            entity_id: run_id,
                            actor: actor,
                            occurred_at: now_utc,
                            payload: %{
                              reason: inv_reason,
                              new_commit_sha: new_sha,
                              invalidated_count: invalidated_evidence_count,
                              preserved_evidence_ids: preserve_ids
                            }
                          },
                          repo: repo
                        )
                      ]
                    else
                      []
                    end

                  events = [change_event] ++ inv_events ++ expiry_events
                  updated_run = repo.get!(Run, run_id)

                  {:ok,
                   {%{
                      run: updated_run,
                      old_commit_sha: old_sha,
                      new_commit_sha: new_sha,
                      invalidated_evidence_count: invalidated_evidence_count,
                      expired_reviews_count: expired_reviews_count,
                      invalidated_decisions_count: invalidated_decisions_count,
                      human_review_decision: human_review_decision,
                      events: events
                    }, events}}
              end
            end)

          case tx_res do
            {:ok, {result, events}} ->
              Persistence.maybe_broadcast(repo, broadcast?, events)
              {:ok, result}

            {:error, reason} ->
              {:error, reason}
          end
        end
      )
    end
  end

  defp invalidate_evidence_for_commit_change!(repo, run_id, new_sha, [], now_iso, inv_reason) do
    %{num_rows: count} =
      repo.query!(
        """
        UPDATE evidence_items
        SET applicability_status = 'invalidated_commit_changed',
            invalidated_at = ?1,
            invalidation_reason = ?2
        WHERE run_id = ?3
          AND evidence_kind IN ('verification_check', 'reviewer_verdict', 'diff_measurement')
          AND applicability_status = 'valid'
          AND commit_sha != ?4
        """,
        [now_iso, inv_reason, run_id, new_sha]
      )

    count
  end

  defp invalidate_evidence_for_commit_change!(
         repo,
         run_id,
         new_sha,
         preserve_ids,
         now_iso,
         inv_reason
       ) do
    placeholders =
      preserve_ids
      |> Enum.with_index(5)
      |> Enum.map_join(", ", fn {_, idx} -> "?#{idx}" end)

    %{num_rows: count} =
      repo.query!(
        """
        UPDATE evidence_items
        SET applicability_status = 'invalidated_commit_changed',
            invalidated_at = ?1,
            invalidation_reason = ?2
        WHERE run_id = ?3
          AND evidence_kind IN ('verification_check', 'reviewer_verdict', 'diff_measurement')
          AND applicability_status = 'valid'
          AND commit_sha != ?4
          AND id NOT IN (#{placeholders})
        """,
        [now_iso, inv_reason, run_id, new_sha | preserve_ids]
      )

    count
  end

  defp ensure_human_critical_review_decision!(
         repo,
         %Run{} = run,
         %Project{} = project,
         new_sha,
         now_utc
       ) do
    data_sources =
      case Jason.decode(run.data_sources_json || "[]") do
        {:ok, list} when is_list(list) -> list
        _ -> []
      end

    inputs_digest = SandboxPolicy.compute_inputs_digest(data_sources)
    policy_version = project.policy_version || run.policy_version_snapshot

    resource_canonical = %{
      "kind" => "human_critical_review",
      "run_id" => run.id,
      "candidate_commit_sha" => new_sha
    }

    binding_digest =
      SandboxPolicy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: nil,
        attempt_id: nil,
        check_name: nil,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: new_sha,
        target_revision_sha: nil,
        inputs_digest: inputs_digest,
        policy_version: policy_version,
        runner_profile: SandboxPolicy.default_profile(),
        action_type: "human_critical_review",
        resource_canonical: resource_canonical
      })

    case repo.one(
           from d in PendingDecision,
             where:
               d.run_id == ^run.id and
                 d.request_binding_digest == ^binding_digest and
                 d.status == "pending"
         ) do
      %PendingDecision{} = existing ->
        existing

      nil ->
        attrs = %{
          id: Validations.uuid7(),
          run_id: run.id,
          task_id: nil,
          attempt_id: nil,
          decision_kind: "human_critical_review",
          policy_outcome: "approval_needed",
          runner_profile: SandboxPolicy.default_profile(),
          policy_version: policy_version,
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: new_sha,
          inputs_digest: inputs_digest,
          request_binding_digest: binding_digest,
          action_type: "human_critical_review",
          resource_canonical: resource_canonical,
          exact_operation:
            "Record explicit human Critical final review for commit #{new_sha} (or increase Opus budget by +1 turn)",
          what_leaves_machine:
            "Nothing leaves the local machine; this records local operator sign-off for Critical review gating.",
          what_test_receives:
            "No test execution is triggered; sets human_critical_review_candidate_sha on the run.",
          agent_rationale:
            "Previous Critical final review expired after commit changed to #{new_sha} and 0 Opus turns remain.",
          blocker_remediation:
            "Inspect valid verification evidence for #{new_sha} and record human Critical review, or approve +1 Opus turn.",
          status: "pending",
          expires_at: DateTime.add(now_utc, @default_review_decision_ttl_sec, :second)
        }

        %PendingDecision{}
        |> PendingDecision.changeset(attrs)
        |> repo.insert!()
    end
  end
end
