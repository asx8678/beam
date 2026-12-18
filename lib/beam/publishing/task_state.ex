defmodule Beam.Publishing.TaskState do
  @moduledoc false

  alias Beam.Budget

  def safe_release_attempt_holds_in_tx!(repo, run_id, attempt_id, now_utc) do
    if Code.ensure_loaded?(Budget) and
         function_exported?(Budget, :release_attempt_estimate_holds, 4) do
      _ = Budget.release_attempt_estimate_holds(repo, run_id, attempt_id, now_utc: now_utc)
    else
      if Code.ensure_loaded?(Budget) and
           function_exported?(Budget, :release_attempt_estimate_holds, 3) do
        _ = Budget.release_attempt_estimate_holds(repo, run_id, attempt_id)
      end
    end

    :ok
  end

  def complete_publish_task_in_tx!(
        repo,
        run_id,
        task_id,
        attempt_id,
        candidate_sha,
        reconciled?,
        now_utc,
        now_iso
      ) do
    if attempt_id do
      release_git_slot_for_attempt_in_tx!(repo, attempt_id)
      safe_release_attempt_holds_in_tx!(repo, run_id, attempt_id, now_utc)

      if reconciled? do
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_ok',
              outcome_status = 'completed_valid',
              result_commit_sha = ?1,
              reconciliation_status = 'reconciled_clean',
              finished_at = COALESCE(finished_at, ?2)
          WHERE id = ?3
          """,
          [candidate_sha, now_iso, attempt_id]
        )
      else
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_ok',
              outcome_status = 'completed_valid',
              result_commit_sha = ?1,
              reconciliation_status = CASE WHEN reconciliation_status = 'pending' THEN 'reconciled_clean' ELSE reconciliation_status END,
              finished_at = COALESCE(finished_at, ?2)
          WHERE id = ?3
          """,
          [candidate_sha, now_iso, attempt_id]
        )
      end
    end

    if task_id do
      repo.query!(
        """
        UPDATE tasks
        SET status = 'completed',
            finding_status = 'accepted_confirmed',
            active_attempt_id = NULL,
            updated_at = ?1
        WHERE id = ?2
        """,
        [now_iso, task_id]
      )
    end

    :ok
  end

  def fail_publish_attempt!(repo, task, attempt, error_code, now_iso) do
    release_git_slot_for_attempt_in_tx!(repo, attempt.id)

    repo.query!(
      """
      UPDATE task_attempts
      SET outcome_status = 'failed',
          error_code = ?1,
          finished_at = ?2
      WHERE id = ?3
      """,
      [error_code, now_iso, attempt.id]
    )

    repo.query!(
      """
      UPDATE tasks
      SET status = 'blocked',
          finding_status = 'unverified',
          active_attempt_id = NULL,
          updated_at = ?1
      WHERE id = ?2
      """,
      [now_iso, task.id]
    )

    :ok
  end

  def release_git_slot_for_attempt_in_tx!(repo, attempt_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'git_integration_slot' AND owner_attempt_id = ?1
      """,
      [attempt_id]
    )

    :ok
  end
end
