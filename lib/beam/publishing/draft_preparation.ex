defmodule Beam.Publishing.DraftPreparation do
  @moduledoc false
  alias Beam.Publishing.Authorization
  alias Beam.Publishing.Gates
  alias Beam.Publishing.PublicationContext
  alias Beam.Publishing.Receipts
  alias Beam.Events
  alias Beam.Git.Publisher
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def prepare_draft_pr_tx(
        repo,
        actor,
        run_id,
        params,
        scope_key,
        request_id,
        payload_digest,
        now_utc,
        opts
      ) do
    case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
      {:error, :request_id_conflict} ->
        {:error, :request_id_conflict}

      {:replayed, receipt} ->
        {:ok, {:replayed, receipt}}

      :miss ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            project = repo.get!(Project, run.project_id)

            target_branch =
              PublicationContext.resolve_target_branch(project, run, params)

            base_branch =
              PublicationContext.fetch_str(params, :base_branch) ||
                project.default_branch

            draft? = Map.get(params, :draft, Map.get(params, "draft", true))

            gate_opts = Keyword.merge(opts, target_branch: target_branch, draft: draft?)
            gates = Gates.evaluate_gates(repo, run, project, now_utc, gate_opts)

            expected_sha =
              PublicationContext.fetch_str(params, :candidate_commit_sha)

            cond do
              not gates.writable? ->
                PublicationContext.record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "publish_draft_pr",
                  payload_digest,
                  "rejected",
                  %{
                    "error" => "read_only_review_run"
                  }
                )

                {:ok, {:rejected, :read_only_review_run, []}}

              not gates.has_candidate? ->
                PublicationContext.record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "publish_draft_pr",
                  payload_digest,
                  "rejected",
                  %{
                    "error" => "no_candidate_commit"
                  }
                )

                {:ok, {:rejected, :no_candidate_commit, []}}

              is_binary(expected_sha) and expected_sha != gates.candidate_commit_sha ->
                PublicationContext.record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "publish_draft_pr",
                  payload_digest,
                  "rejected",
                  %{
                    "error" => "candidate_commit_mismatch"
                  }
                )

                {:ok, {:rejected, :candidate_commit_mismatch, []}}

              not gates.checks_valid? ->
                PublicationContext.record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "publish_draft_pr",
                  payload_digest,
                  "rejected",
                  %{
                    "error" => "verification_checks_not_valid"
                  }
                )

                {:ok, {:rejected, :verification_checks_not_valid, []}}

              not gates.critical_review_satisfied? ->
                PublicationContext.record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "publish_draft_pr",
                  payload_digest,
                  "rejected",
                  %{
                    "error" => "critical_review_required"
                  }
                )

                {:ok, {:rejected, :critical_review_required, []}}

              gates.publisher == Beam.UnconfiguredProvider ->
                {:ok, {:rejected, :publisher_not_configured, []}}

              not gates.safety_allowed? ->
                safety = gates.safety_decision

                event =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "publish_blocked_safety",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{
                        blocker_code: to_string(safety.blocker_code),
                        delivery_mode: Atom.to_string(safety.delivery_mode),
                        local_branch: safety.local_branch,
                        target_branch: safety.target_branch,
                        message: safety.message
                      }
                    },
                    repo: repo
                  )

                PublicationContext.record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "publish_draft_pr",
                  payload_digest,
                  "rejected",
                  %{
                    "error" => "local_branch_only",
                    "blocker_code" => to_string(safety.blocker_code),
                    "local_branch" => safety.local_branch
                  }
                )

                {:ok, {:rejected, {:local_branch_only, safety}, [event]}}

              true ->
                candidate_sha = gates.candidate_commit_sha

                target_repo =
                  PublicationContext.fetch_str(params, :target_repo) ||
                    project.repo_url

                if not Authorization.allowed_target_repo?(target_repo, project) do
                  PublicationContext.record_receipt!(
                    repo,
                    scope_key,
                    request_id,
                    run.id,
                    actor,
                    "publish_draft_pr",
                    payload_digest,
                    "rejected",
                    %{
                      "error" => "unauthorized_target_repo"
                    }
                  )

                  {:ok, {:rejected, :unauthorized_target_repo, []}}
                else
                  idem_key =
                    Publisher.idempotency_key(
                      run.id,
                      candidate_sha,
                      target_repo,
                      base_branch,
                      "draft_pr",
                      target_branch
                    )

                  task_id = PublicationContext.fetch_str(params, :task_id)
                  attempt_id = PublicationContext.fetch_str(params, :attempt_id)

                  target_params = %{
                    "repo" => target_repo,
                    "head_branch" => target_branch,
                    "base_branch" => base_branch,
                    "head_sha" => candidate_sha,
                    "title" =>
                      PublicationContext.fetch_str(params, :title) ||
                        "Beam: #{String.slice(run.goal, 0, 72)}",
                    "body" =>
                      PublicationContext.fetch_str(params, :body) ||
                        PublicationContext.default_pr_body(run, candidate_sha),
                    "draft" => true
                  }

                  case repo.get_by(ExternalAction, idempotency_key: idem_key) do
                    %ExternalAction{status: "succeeded"} = existing ->
                      pr_identity =
                        Receipts.pr_identity_from_external_action(existing)

                      PublicationContext.record_receipt!(
                        repo,
                        scope_key,
                        request_id,
                        run.id,
                        actor,
                        "publish_draft_pr",
                        payload_digest,
                        "accepted",
                        %{
                          "pr_url" => pr_identity.url,
                          "pr_number" => pr_identity.number,
                          "pr_id" => pr_identity.id,
                          "head_branch" => pr_identity.head_branch,
                          "head_sha" => pr_identity.head_sha,
                          "external_action_id" => existing.id
                        }
                      )

                      {:ok, {:already_published, existing, pr_identity}}

                    %ExternalAction{status: "in_flight"} ->
                      {:error, :publish_in_flight}

                    %ExternalAction{status: "uncertain_needs_reconcile"} ->
                      {:error, :publish_uncertain_needs_reconcile}

                    %ExternalAction{status: status} = existing
                    when status in ["planned", "failed", "aborted"] ->
                      case Authorization.check_active_candidate_publish_conflict(
                             repo,
                             run.id,
                             candidate_sha,
                             existing.id
                           ) do
                        {:error, reason} ->
                          {:error, reason}

                        :ok ->
                          if pd_id =
                               PublicationContext.fetch_str(
                                 params,
                                 :pending_decision_id
                               ) do
                            Authorization.validate_existing_publish_decision!(
                              repo,
                              pd_id,
                              run,
                              project,
                              candidate_sha,
                              target_repo,
                              target_branch,
                              base_branch,
                              existing.id
                            )
                          end

                          now_iso = Validations.iso8601_usec(now_utc)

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
                                  dispatched_at = COALESCE(dispatched_at, ?2),
                                  updated_at = ?2
                              WHERE id = ?3 AND status IN ('planned', 'failed', 'aborted')
                              """,
                              [Jason.encode!(refreshed_params), now_iso, existing.id]
                            )

                          if changed != 1 do
                            {:error, :publish_in_flight}
                          else
                            {:ok,
                             {:dispatch, run, project, repo.get!(ExternalAction, existing.id),
                              task_id || existing.task_id, attempt_id || existing.attempt_id}}
                          end
                      end

                    nil ->
                      case Authorization.check_active_candidate_publish_conflict(
                             repo,
                             run.id,
                             candidate_sha,
                             nil
                           ) do
                        {:error, reason} ->
                          {:error, reason}

                        :ok ->
                          decision =
                            Authorization.ensure_publish_decision!(
                              repo,
                              run,
                              project,
                              actor.id,
                              request_id,
                              candidate_sha,
                              target_repo,
                              target_branch,
                              base_branch,
                              task_id,
                              attempt_id,
                              PublicationContext.fetch_str(
                                params,
                                :pending_decision_id
                              ),
                              now_utc
                            )

                          ext_cs =
                            ExternalAction.changeset(%ExternalAction{}, %{
                              id: Validations.uuid7(),
                              run_id: run.id,
                              task_id: task_id,
                              attempt_id: attempt_id,
                              pending_decision_id: decision.id,
                              action_kind: "git_create_pr",
                              idempotency_key: idem_key,
                              candidate_commit_sha: candidate_sha,
                              target_params_json: target_params,
                              status: "in_flight",
                              dispatched_at: now_utc
                            })

                          case repo.insert(ext_cs) do
                            {:ok, %ExternalAction{} = ext_action} ->
                              now_iso = Validations.iso8601_usec(now_utc)

                              repo.query!(
                                "UPDATE pending_decisions SET consumed_external_action_id = ?1, updated_at = ?2 WHERE id = ?3",
                                [ext_action.id, now_iso, decision.id]
                              )

                              {:ok, {:dispatch, run, project, ext_action, task_id, attempt_id}}

                            {:error, reason} ->
                              {:error, reason}
                          end
                      end
                  end
                end
            end
        end
    end
  end
end
