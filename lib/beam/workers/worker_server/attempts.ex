defmodule Beam.Workers.WorkerServer.Attempts do
  @moduledoc false
  alias Beam.Workers.WorkerServer.Notifications
  import Ecto.Query
  alias Beam.Approvals
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Git.Mirror
  alias Beam.Schemas.Project
  alias Beam.Schemas.TaskWriteReservation
  alias Beam.Schemas.Validations

  def mark_attempt_running!(repo, attempt, task, worker_pid) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())
    pid_str = inspect(worker_pid)

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'running',
              worker_pid = ?1,
              heartbeat_at = ?2
          WHERE id = ?3
          """,
          [pid_str, now_iso, attempt.id]
        )

        repo.query!(
          "UPDATE tasks SET status = 'running', updated_at = ?1 WHERE id = ?2 AND active_attempt_id = ?3",
          [now_iso, task.id, attempt.id]
        )
      end,
      mode: :immediate
    )
  end

  def update_attempt_workdir!(repo, attempt_id, workdir) do
    repo.query!("UPDATE task_attempts SET isolated_workdir = ?1 WHERE id = ?2", [
      workdir,
      attempt_id
    ])
  end

  def update_attempt_worktree!(repo, attempt_id, wt_path) do
    repo.query!("UPDATE task_attempts SET worktree_path = ?1 WHERE id = ?2", [wt_path, attempt_id])
  end

  def update_attempt_verified_effort!(repo, attempt_id, effort) do
    repo.query!("UPDATE task_attempts SET verified_effort = ?1 WHERE id = ?2", [
      effort,
      attempt_id
    ])
  end

  def mark_task_awaiting_integration!(repo, task_id) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.query!(
      "UPDATE tasks SET status = 'awaiting_integration', updated_at = ?1 WHERE id = ?2",
      [now_iso, task_id]
    )
  end

  def mark_attempt_awaiting_approval_for_integration!(repo, attempt, task) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_ok',
              outcome_status = 'awaiting_approval',
              finished_at = COALESCE(finished_at, ?1)
          WHERE id = ?2 AND outcome_status = 'in_progress'
          """,
          [now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = 'awaiting_approval',
              active_attempt_id = NULL,
              updated_at = ?1
          WHERE id = ?2 AND status IN ('running', 'awaiting_integration')
          """,
          [now_iso, task.id]
        )

        repo.query!(
          "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
          [now_iso, task.id]
        )
      end,
      mode: :immediate
    )
  end

  def mark_late_ignored!(repo, attempt, task) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)

    case repo.transaction(
           fn ->
             repo.query!(
               """
               UPDATE task_attempts
               SET outcome_status = 'late_ignored',
                   finished_at = COALESCE(finished_at, ?1)
               WHERE id = ?2
               """,
               [now_iso, attempt.id]
             )

             Events.append_event!(
               task.run_id,
               %{
                 event_type: "late_result_ignored",
                 entity_type: "task_attempt",
                 entity_id: attempt.id,
                 actor: "worker",
                 occurred_at: now_utc,
                 payload: %{task_id: task.id, attempt_id: attempt.id}
               },
               repo: repo
             )
           end,
           mode: :immediate
         ) do
      {:ok, ev} -> Events.broadcast_after_commit(ev)
      _ -> :ok
    end
  end

  def record_effort_mismatch!(repo, run_id, mismatch_payload, action, badge) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)

    payload =
      Map.merge(mismatch_payload, %{"fallback_action" => to_string(action), "badge" => badge})

    json = payload |> Redactor.redact() |> Jason.encode!()

    case repo.transaction(
           fn ->
             repo.query!(
               "UPDATE runs SET effort_mismatch_json = ?1, updated_at = ?2 WHERE id = ?3",
               [json, now_iso, run_id]
             )

             Events.append_event!(
               run_id,
               %{
                 event_type: "effort_mismatch_detected",
                 entity_type: "run",
                 entity_id: run_id,
                 actor: "worker",
                 occurred_at: now_utc,
                 payload: payload
               },
               repo: repo
             )
           end,
           mode: :immediate
         ) do
      {:ok, ev} -> Events.broadcast_after_commit(ev)
      _ -> :ok
    end
  end

  def create_effort_mismatch_decision!(
        repo,
        run_id,
        task,
        attempt_id,
        requested_planner,
        decision
      ) do
    Approvals.create_request(
      %{
        run_id: run_id,
        task_id: task.id,
        attempt_id: attempt_id,
        decision_kind: "effort_mismatch_fallback",
        action_type: "effort_mismatch_fallback",
        resource_canonical:
          Map.put(decision.mismatch_payload, "planner_model", requested_planner),
        exact_operation:
          "Resolve ACP effort mismatch on task `#{task.logical_key}` (approve downgrade to Haiku standard or deny)",
        what_leaves_machine:
          "Nothing leaves the local machine; updates local effort fallback policy.",
        what_test_receives:
          "No test execution; clears mismatch blocker and unblocks task `#{task.logical_key}`.",
        agent_rationale: decision.message
      },
      repo: repo
    )
  rescue
    _ -> :ok
  end

  def mark_attempt_effort_mismatch_blocked!(repo, attempt, task, msg) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'awaiting_approval',
              error_code = 'effort_mismatch',
              error_summary = ?1,
              finished_at = ?2
          WHERE id = ?3
          """,
          [Redactor.redact(msg), now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = 'awaiting_approval',
              active_attempt_id = NULL,
              updated_at = ?1
          WHERE id = ?2 AND active_attempt_id = ?3
          """,
          [now_iso, task.id, attempt.id]
        )

        if task.kind == "edit" do
          repo.query!(
            "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
            [now_iso, task.id]
          )
        end
      end,
      mode: :immediate
    )
  end

  def mark_attempt_cancelled!(repo, run_id, attempt, task) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'cancelled',
              outcome_status = CASE WHEN superseded_at IS NOT NULL THEN 'superseded' ELSE 'failed' END,
              error_code = COALESCE(error_code, 'cancelled'),
              finished_at = COALESCE(finished_at, ?1)
          WHERE id = ?2
          """,
          [now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET active_attempt_id = NULL,
              status = CASE WHEN status IN ('claimed', 'running', 'awaiting_integration') THEN 'cancelled' ELSE status END,
              updated_at = ?1
          WHERE id = ?2 AND active_attempt_id = ?3
          """,
          [now_iso, task.id, attempt.id]
        )

        if task.kind == "edit" do
          repo.query!(
            "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
            [now_iso, task.id]
          )
        end

        repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = NULL,
              owner_task_id = NULL,
              owner_attempt_id = NULL,
              owner_token = NULL,
              acquired_at = NULL,
              lease_expires_at = NULL
          WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
            AND owner_attempt_id = ?1
          """,
          [attempt.id]
        )

        {:ok, _} =
          Budget.release_attempt_estimate_holds(repo, run_id, attempt.id, now_utc: now_utc)
      end,
      mode: :immediate
    )
  end

  def mark_edit_needs_reconciliation!(repo, attempt, task, msg) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'needs_reconciliation',
              reconciliation_status = 'pending',
              error_code = 'edit_execution_failed',
              error_summary = ?1,
              finished_at = COALESCE(finished_at, ?2)
          WHERE id = ?3 AND outcome_status = 'in_progress'
          """,
          [msg, now_iso, attempt.id]
        )

        repo.query!(
          "UPDATE tasks SET updated_at = ?1 WHERE id = ?2",
          [now_iso, task.id]
        )
      end,
      mode: :immediate
    )
  end

  def fail_attempt!(repo, attempt, task, code, summary) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())
    next_status = if task.attempt_count < task.max_attempts, do: "ready", else: "failed"

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'failed',
              error_code = ?1,
              error_summary = ?2,
              finished_at = ?3
          WHERE id = ?4
          """,
          [code, Redactor.redact(summary), now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = ?1,
              active_attempt_id = NULL,
              updated_at = ?2
          WHERE id = ?3 AND active_attempt_id = ?4
          """,
          [next_status, now_iso, task.id, attempt.id]
        )

        if task.kind == "edit" do
          repo.query!(
            "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
            [now_iso, task.id]
          )
        end
      end,
      mode: :immediate
    )
  end

  def settle_attempt_credits!(repo, run_id, attempt, task, active_cfg, usage) do
    model_id = normalize_credit_model(active_cfg.model, task.worker_profile)
    effort = active_cfg.effort || "default"

    attrs =
      case usage do
        %{metering_status: :reported, reported_credits_micros: micros} = u
        when is_integer(micros) ->
          %{
            model_id: model_id,
            effort_level: effort,
            task_id: task.id,
            attempt_id: attempt.id,
            reported_credits_micros: micros,
            provider_usage_id: u.provider_usage_id,
            metering_delayed: false
          }

        _ ->
          %{
            model_id: model_id,
            effort_level: effort,
            task_id: task.id,
            attempt_id: attempt.id,
            reported_credits_micros: nil,
            metering_delayed: true
          }
      end

    _ = Budget.settle_reported_credits(run_id, attrs, repo: repo)
    :ok
  end

  def release_attempt_estimate!(repo, run_id, attempt) do
    _ = Budget.release_attempt_estimate_holds(repo, run_id, attempt.id)
    :ok
  end

  defp normalize_credit_model("haiku_max", _profile), do: "haiku_max"

  defp normalize_credit_model("opus_5_5", _profile), do: "opus_5_5"

  defp normalize_credit_model(_m, "haiku_max_planner"), do: "haiku_max"

  defp normalize_credit_model(_m, p) when p in ["opus_planner", "opus_reviewer"], do: "opus_5_5"

  defp normalize_credit_model(_, _), do: "haiku_5_5"

  def load_reserved_paths(repo, task) do
    rows =
      TaskWriteReservation
      |> where([r], r.task_id == ^task.id)
      |> select([r], r.path_norm)
      |> repo.all()

    if rows != [],
      do: rows,
      else: Notifications.decode_json_list(task.write_paths_json)
  end

  def resolve_mirror_path(%Project{local_mirror_path: path}) when is_binary(path) and path != "",
    do: path

  def resolve_mirror_path(%Project{id: id, repo_url: repo_url}) do
    case Mirror.mirror_path(id) do
      {:ok, path} ->
        if File.exists?(Path.join(path, "HEAD")) do
          path
        else
          case Mirror.ensure_mirror(repo_url, path) do
            {:ok, ensured} -> ensured
            _ -> repo_url
          end
        end

      _ ->
        repo_url
    end
  end
end
