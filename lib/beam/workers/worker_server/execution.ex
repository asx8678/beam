defmodule Beam.Workers.WorkerServer.Execution do
  @moduledoc false
  alias Beam.Workers.WorkerServer.Attempts
  alias Beam.Workers.WorkerServer.EditSteps
  alias Beam.Workers.WorkerServer.Lifecycle
  alias Beam.Workers.WorkerServer.Notifications
  alias Beam.Workers.WorkerServer.TaskExecution
  alias Beam.Redactor
  alias Beam.ACP.BriefBuilder
  alias Beam.ACP.Client
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Client.SessionSpec
  alias Beam.Git.Integrator
  alias Beam.Git.Worktree
  alias Beam.Routing.Policy
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.Task
  alias Beam.Workflow.RevisionEngine

  def guard_non_opus_or_verified_reservation(
        repo,
        run_id,
        %Task{worker_profile: profile},
        res_id
      )
      when profile in ["opus_planner", "opus_reviewer"] do
    if is_binary(res_id) and res_id != "" do
      case repo.get(BudgetReservation, res_id) do
        %BudgetReservation{run_id: ^run_id, status: "reserved", model_id: "opus_5_5"} ->
          :ok

        _ ->
          {:error, :unbudgeted_opus_forbidden}
      end
    else
      {:error, :unbudgeted_opus_forbidden}
    end
  end

  def guard_non_opus_or_verified_reservation(_repo, _run_id, _task, _res_id), do: :ok

  def run_investigate_acp(worker_pid, state, attempt, task, run, workdir) do
    repo = state.repo

    {requested_planner, config_target} =
      TaskExecution.target_for_task(task)

    is_public? = TaskExecution.public_research_task?(task)
    role = if is_public?, do: :public_research, else: :investigate

    spec = %SessionSpec{
      session_id: "worker_#{attempt.id}",
      run_id: run.id,
      task_id: task.id,
      attempt_id: attempt.id,
      cwd: workdir,
      role: role,
      allow_workspace_write: false,
      metadata: %{task_logical_key: task.logical_key, task_kind: task.kind}
    }

    case Client.start_session(spec, state.acp_opts) do
      {:ok, acp_pid, _caps} ->
        Lifecycle.report_progress(worker_pid, %{acp_pid: acp_pid})

        try do
          case configure_with_mismatch_handling(
                 acp_pid,
                 requested_planner,
                 config_target,
                 run,
                 attempt,
                 task,
                 state
               ) do
            {:ok, active_cfg} ->
              Attempts.update_attempt_verified_effort!(
                repo,
                attempt.id,
                active_cfg.effort
              )

              {:ok, prompt_info} =
                BriefBuilder.build_haiku_assignment(%{
                  kind: if(is_public?, do: "public_research", else: "investigate"),
                  objective: task.objective,
                  question: task.objective,
                  deliverable: task.expected_deliverable,
                  commit_sha: attempt.base_commit_sha,
                  acceptance_criteria:
                    Notifications.decode_json_list(task.acceptance_criteria_json),
                  input_refs: Notifications.decode_json_list(task.input_refs_json),
                  write_paths: []
                })

              turn_id = "turn_#{attempt.id}"

              Lifecycle.report_progress(worker_pid, %{
                current_turn_id: turn_id
              })

              req = %PromptRequest{
                turn_id: turn_id,
                prompt: prompt_info.text,
                metadata: %{run_id: run.id, task_id: task.id, attempt_id: attempt.id}
              }

              case Client.send_prompt(acp_pid, req, state.acp_opts) do
                {:ok, %PromptResult{} = res} ->
                  handle_investigate_prompt_result(state, attempt, task, run, active_cfg, res)

                {:error, {:throttled, retry_after_ms, _err}} ->
                  TaskExecution.handle_throttle!(
                    state,
                    attempt,
                    task,
                    run,
                    retry_after_ms
                  )

                {:error, reason} when reason in [:cancelled, :session_stopped, :session_closed] ->
                  Attempts.mark_attempt_cancelled!(
                    repo,
                    run.id,
                    attempt,
                    task
                  )

                  {:ok, :cancelled}

                {:error, reason} ->
                  Attempts.release_attempt_estimate!(
                    repo,
                    run.id,
                    attempt
                  )

                  Attempts.fail_attempt!(
                    repo,
                    attempt,
                    task,
                    "acp_prompt_error",
                    Redactor.redact(inspect(reason))
                  )

                  {:error, reason}
              end

            {:blocked_mismatch, decision} ->
              {:ok, {:effort_mismatch_blocked, decision}}

            {:error, reason} ->
              Attempts.release_attempt_estimate!(repo, run.id, attempt)

              Attempts.fail_attempt!(
                repo,
                attempt,
                task,
                "acp_config_error",
                Redactor.redact(inspect(reason))
              )

              {:error, reason}
          end
        after
          _ =
            Lifecycle.safe_acp_call(fn ->
              Client.stop_session(acp_pid, :normal, state.acp_opts)
            end)

          Lifecycle.report_progress(worker_pid, %{
            acp_pid: nil,
            current_turn_id: nil
          })
        end

      {:error, reason} ->
        Attempts.release_attempt_estimate!(repo, run.id, attempt)

        Attempts.fail_attempt!(
          repo,
          attempt,
          task,
          "acp_start_failed",
          Redactor.redact(inspect(reason))
        )

        {:error, reason}
    end
  end

  def configure_with_mismatch_handling(
        acp_pid,
        requested_planner,
        config_target,
        run,
        attempt,
        task,
        state
      ) do
    case Client.configure_session(acp_pid, config_target, 10_000, state.acp_opts) do
      {:ok, active_cfg} ->
        {:ok, active_cfg}

      {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
        # Hard invariant: NEVER silently spend Opus on any capability/effort mismatch!
        case Policy.handle_effort_mismatch(
               requested_planner,
               mismatch,
               run.effort_fallback_policy
             ) do
          {:downgrade, decision} ->
            Attempts.record_effort_mismatch!(
              state.repo,
              run.id,
              decision.mismatch_payload,
              :downgraded,
              decision.badge
            )

            case Client.configure_session(acp_pid, decision.acp_target, 10_000, state.acp_opts) do
              {:ok, downgraded_cfg} -> {:ok, downgraded_cfg}
              {:error, err} -> {:error, err}
            end

          {:block_and_ask, decision} ->
            Attempts.record_effort_mismatch!(
              state.repo,
              run.id,
              decision.mismatch_payload,
              :blocked,
              nil
            )

            Attempts.release_attempt_estimate!(
              state.repo,
              run.id,
              attempt
            )

            Attempts.mark_attempt_effort_mismatch_blocked!(
              state.repo,
              attempt,
              task,
              decision.message
            )

            _ =
              Attempts.create_effort_mismatch_decision!(
                state.repo,
                run.id,
                task,
                attempt.id,
                requested_planner,
                decision
              )

            {:blocked_mismatch, decision}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp handle_investigate_prompt_result(
         state,
         attempt,
         task,
         run,
         active_cfg,
         %PromptResult{} = res
       ) do
    repo = state.repo

    Attempts.settle_attempt_credits!(
      repo,
      run.id,
      attempt,
      task,
      active_cfg,
      res.usage
    )

    completion = TaskExecution.extract_completion_payload(res, task)

    case RevisionEngine.record_task_completion(
           task.id,
           attempt.id,
           completion,
           repo: repo,
           dynamic_repo: state.dynamic_repo,
           actor: "worker:#{task.worker_profile}"
         ) do
      {:ok, :late_ignored, _att} ->
        {:ok, :late_ignored}

      {:ok, recorded} ->
        Notifications.notify_scheduler_completion(state.scheduler_server)

        {:ok, recorded}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # 2. Edit (Dedicated Detached Worktree -> ACP Edit -> Git.Integrator)
  # ---------------------------------------------------------------------------

  def execute_edit(worker_pid, state, attempt, task, run, project) do
    repo = state.repo

    cond do
      run.read_only_mode ->
        Attempts.release_attempt_estimate!(repo, run.id, attempt)

        Attempts.fail_attempt!(
          repo,
          attempt,
          task,
          "read_only_mode",
          "Edit task rejected on read-only run"
        )

        {:error, :read_only_review_run}

      not task.requires_worktree ->
        Attempts.release_attempt_estimate!(repo, run.id, attempt)

        Attempts.fail_attempt!(
          repo,
          attempt,
          task,
          "missing_worktree_flag",
          "Edit task requires_worktree must be true"
        )

        {:error, :missing_worktree_flag}

      true ->
        reserved_paths = Attempts.load_reserved_paths(repo, task)
        mirror_path = Attempts.resolve_mirror_path(project)

        case Worktree.create(mirror_path,
               task_kind: :edit,
               read_only_mode: run.read_only_mode,
               base_commit_sha: attempt.base_commit_sha,
               reserved_paths: reserved_paths,
               run_id: run.id,
               attempt_id: attempt.id,
               state_dir: state.state_dir
             ) do
          {:ok, wt} ->
            Lifecycle.report_progress(worker_pid, %{
              worktree_path: wt.worktree_path
            })

            Attempts.update_attempt_worktree!(
              repo,
              attempt.id,
              wt.worktree_path
            )

            case EditSteps.run_edit_step(
                   worker_pid,
                   state,
                   attempt,
                   task,
                   run,
                   wt,
                   reserved_paths
                 ) do
              {:ok, _edit_info} ->
                Attempts.mark_task_awaiting_integration!(repo, task.id)

                integrator_opts =
                  state.integrator_opts
                  |> Keyword.put_new(:repo, repo)
                  |> Notifications.maybe_put_kw(
                    :dynamic_repo,
                    state.dynamic_repo
                  )

                case Integrator.integrate_attempt(attempt.id, integrator_opts) do
                  {:ok, result} ->
                    Notifications.notify_scheduler_completion(state.scheduler_server)

                    {:ok, result}

                  {:approval_needed, decision} ->
                    # Candidate ref & worktree preserved cleanly while awaiting operator approval
                    Attempts.mark_attempt_awaiting_approval_for_integration!(
                      repo,
                      attempt,
                      task
                    )

                    {:ok, {:approval_needed, decision}}

                  {:error, reason} ->
                    Attempts.mark_edit_needs_reconciliation!(
                      repo,
                      attempt,
                      task,
                      Redactor.redact(inspect(reason))
                    )

                    _ =
                      Lifecycle.safe_reconcile_crashed_attempt(
                        repo,
                        state.dynamic_repo,
                        attempt.id
                      )

                    {:error, reason}
                end

              {:blocked_mismatch, decision} ->
                _ = Worktree.remove(mirror_path, wt.worktree_path)
                {:ok, {:effort_mismatch_blocked, decision}}

              {:error, {:throttled, retry_after_ms, _err}} ->
                _ = Worktree.remove(mirror_path, wt.worktree_path)

                TaskExecution.handle_throttle!(
                  state,
                  attempt,
                  task,
                  run,
                  retry_after_ms
                )

              {:error, reason} when reason in [:cancelled, :session_stopped, :session_closed] ->
                Attempts.mark_attempt_cancelled!(
                  repo,
                  run.id,
                  attempt,
                  task
                )

                _ = Worktree.remove(mirror_path, wt.worktree_path)
                {:ok, :cancelled}

              {:error, reason} ->
                Attempts.mark_edit_needs_reconciliation!(
                  repo,
                  attempt,
                  task,
                  Redactor.redact(inspect(reason))
                )

                _ =
                  Lifecycle.safe_reconcile_crashed_attempt(
                    repo,
                    state.dynamic_repo,
                    attempt.id
                  )

                {:error, reason}
            end

          {:error, reason} ->
            Attempts.release_attempt_estimate!(repo, run.id, attempt)

            Attempts.fail_attempt!(
              repo,
              attempt,
              task,
              "worktree_create_failed",
              Redactor.redact(inspect(reason))
            )

            {:error, reason}
        end
    end
  end
end
