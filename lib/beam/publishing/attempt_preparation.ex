defmodule Beam.Publishing.AttemptPreparation do
  @moduledoc false
  alias Beam.Publishing.Authorization
  alias Beam.Publishing.Gates
  alias Beam.Publishing.PublicationContext
  alias Beam.Publishing.Receipts
  alias Beam.Publishing.TaskState
  import Ecto.Query
  alias Beam.Events
  alias Beam.Git.Publisher
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def prepare_publish_attempt_tx(repo, attempt_id, now_utc, opts) do
    with %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Task{} = task <- repo.get(Task, attempt.task_id),
         %Run{} = run <- repo.get(Run, attempt.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      now_iso = Validations.iso8601_usec(now_utc)

      cond do
        task.kind != "publish" ->
          {:error, :not_a_publish_task}

        not is_nil(attempt.superseded_at) or
            attempt.outcome_status in ["superseded", "late_ignored"] ->
          {:error, :attempt_superseded}

        true ->
          perms = PublicationContext.decode_json_map(task.permissions_json)

          target_branch =
            PublicationContext.resolve_target_branch(project, run, perms)

          base_branch =
            PublicationContext.fetch_str(perms, :base_branch) ||
              project.default_branch

          target_repo =
            PublicationContext.fetch_str(perms, :target_repo) || project.repo_url

          gate_opts = Keyword.merge(opts, target_branch: target_branch, draft: true)
          gates = Gates.evaluate_gates(repo, run, project, now_utc, gate_opts)

          consumed_decision =
            if gates.has_candidate? do
              PendingDecision
              |> where(
                [d],
                d.run_id == ^run.id and
                  d.task_id == ^task.id and
                  d.decision_kind == "git_publish_pr" and
                  d.status == "approved_consumed" and
                  d.candidate_commit_sha == ^gates.candidate_commit_sha
              )
              |> order_by([d], desc: d.decided_at)
              |> repo.all()
              |> Enum.find(
                &Authorization.publish_decision_matches_target?(
                  &1,
                  project,
                  target_repo,
                  target_branch,
                  base_branch
                )
              )
            else
              nil
            end

          cond do
            not gates.writable? ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "read_only_review_run",
                now_iso
              )

              {:ok, {:rejected, :read_only_review_run, []}}

            not gates.has_candidate? ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "no_candidate_commit",
                now_iso
              )

              {:ok, {:rejected, :no_candidate_commit, []}}

            not Authorization.allowed_target_repo?(target_repo, project) ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "unauthorized_target_repo",
                now_iso
              )

              {:ok, {:rejected, :unauthorized_target_repo, []}}

            not gates.checks_valid? ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "verification_checks_not_valid",
                now_iso
              )

              {:ok, {:rejected, :verification_checks_not_valid, []}}

            not gates.critical_review_satisfied? ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "critical_review_required",
                now_iso
              )

              {:ok, {:rejected, :critical_review_required, []}}

            gates.publisher == Beam.UnconfiguredProvider ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "publisher_not_configured",
                now_iso
              )

              {:ok, {:rejected, :publisher_not_configured, []}}

            not gates.safety_allowed? ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                to_string(gates.safety_decision.blocker_code),
                now_iso
              )

              event =
                Events.append_event!(
                  run.id,
                  %{
                    event_type: "publish_blocked_safety",
                    entity_type: "task",
                    entity_id: task.id,
                    actor: "publisher",
                    occurred_at: now_utc,
                    payload: %{
                      task_id: task.id,
                      blocker_code: to_string(gates.safety_decision.blocker_code),
                      local_branch: gates.safety_decision.local_branch
                    }
                  },
                  repo: repo
                )

              {:ok, {:rejected, {:local_branch_only, gates.safety_decision}, [event]}}

            is_nil(consumed_decision) ->
              TaskState.fail_publish_attempt!(
                repo,
                task,
                attempt,
                "missing_publish_approval",
                now_iso
              )

              {:ok, {:rejected, :missing_publish_approval, []}}

            true ->
              candidate_sha = gates.candidate_commit_sha

              idem_key =
                Publisher.idempotency_key(
                  run.id,
                  candidate_sha,
                  target_repo,
                  base_branch,
                  "draft_pr",
                  target_branch
                )

              target_params = %{
                "repo" => target_repo,
                "head_branch" => target_branch,
                "base_branch" => base_branch,
                "head_sha" => candidate_sha,
                "title" =>
                  PublicationContext.fetch_str(perms, :title) ||
                    "Beam: #{String.slice(run.goal, 0, 72)}",
                "body" =>
                  PublicationContext.fetch_str(perms, :body) ||
                    PublicationContext.default_pr_body(run, candidate_sha),
                "draft" => true
              }

              case repo.get_by(ExternalAction, idempotency_key: idem_key) do
                %ExternalAction{status: "succeeded"} = existing ->
                  pr = Receipts.pr_identity_from_external_action(existing)

                  TaskState.complete_publish_task_in_tx!(
                    repo,
                    run.id,
                    task.id,
                    attempt.id,
                    candidate_sha,
                    false,
                    now_utc,
                    now_iso
                  )

                  event =
                    Events.append_event!(
                      run.id,
                      %{
                        event_type: "draft_pr_published",
                        entity_type: "external_action",
                        entity_id: existing.id,
                        actor: "publisher",
                        occurred_at: now_utc,
                        payload: %{
                          pr_number: pr.number,
                          pr_id: pr.id,
                          pr_url: pr.url,
                          head_branch: pr.head_branch,
                          candidate_commit_sha: candidate_sha,
                          restored: true
                        }
                      },
                      repo: repo
                    )

                  {:ok,
                   {:already_published, existing, pr, repo.get!(Task, task.id),
                    repo.get!(TaskAttempt, attempt.id), event}}

                %ExternalAction{status: "in_flight"} ->
                  {:error, :publish_in_flight}

                %ExternalAction{status: "uncertain_needs_reconcile"} ->
                  {:error, :publish_uncertain_needs_reconcile}

                %ExternalAction{status: status} = existing
                when status in ["planned", "failed", "aborted"] ->
                  cond do
                    consumed_decision.consumed_external_action_id not in [nil, existing.id] ->
                      TaskState.fail_publish_attempt!(
                        repo,
                        task,
                        attempt,
                        "invalid_publish_decision",
                        now_iso
                      )

                      {:ok, {:rejected, :invalid_publish_decision, []}}

                    true ->
                      case Authorization.check_active_candidate_publish_conflict(
                             repo,
                             run.id,
                             candidate_sha,
                             existing.id
                           ) do
                        {:error, reason} ->
                          {:error, reason}

                        :ok ->
                          refreshed_params =
                            existing.target_params_json
                            |> PublicationContext.decode_json_map()
                            |> Map.merge(target_params)

                          %{num_rows: changed} =
                            repo.query!(
                              """
                              UPDATE external_actions
                              SET status = 'in_flight',
                                  target_params_json = ?1,
                                  error_summary = NULL,
                                  task_id = COALESCE(task_id, ?2),
                                  attempt_id = COALESCE(attempt_id, ?3),
                                  dispatched_at = COALESCE(dispatched_at, ?4),
                                  updated_at = ?4
                              WHERE id = ?5 AND status IN ('planned', 'failed', 'aborted')
                              """,
                              [
                                Jason.encode!(refreshed_params),
                                task.id,
                                attempt.id,
                                now_iso,
                                existing.id
                              ]
                            )

                          if changed != 1 do
                            {:error, :publish_in_flight}
                          else
                            {:ok,
                             {:dispatch, run, project, repo.get!(ExternalAction, existing.id),
                              task.id, attempt.id}}
                          end
                      end
                  end

                nil ->
                  cond do
                    not is_nil(consumed_decision.consumed_external_action_id) ->
                      TaskState.fail_publish_attempt!(
                        repo,
                        task,
                        attempt,
                        "invalid_publish_decision",
                        now_iso
                      )

                      {:ok, {:rejected, :invalid_publish_decision, []}}

                    true ->
                      case Authorization.check_active_candidate_publish_conflict(
                             repo,
                             run.id,
                             candidate_sha,
                             nil
                           ) do
                        {:error, reason} ->
                          {:error, reason}

                        :ok ->
                          ext_cs =
                            ExternalAction.changeset(%ExternalAction{}, %{
                              id: Validations.uuid7(),
                              run_id: run.id,
                              task_id: task.id,
                              attempt_id: attempt.id,
                              pending_decision_id: consumed_decision.id,
                              action_kind: "git_create_pr",
                              idempotency_key: idem_key,
                              candidate_commit_sha: candidate_sha,
                              target_params_json: target_params,
                              status: "in_flight",
                              dispatched_at: now_utc
                            })

                          case repo.insert(ext_cs) do
                            {:ok, %ExternalAction{} = ext_action} ->
                              repo.query!(
                                "UPDATE pending_decisions SET consumed_external_action_id = ?1, updated_at = ?2 WHERE id = ?3",
                                [ext_action.id, now_iso, consumed_decision.id]
                              )

                              {:ok, {:dispatch, run, project, ext_action, task.id, attempt.id}}

                            {:error, reason} ->
                              {:error, reason}
                          end
                      end
                  end
              end
          end
      end
    else
      nil -> {:error, :attempt_not_found}
    end
  end
end
