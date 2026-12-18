defmodule Beam.Scheduler.Eligibility do
  @moduledoc false
  alias Beam.Scheduler.Claims
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  @paid_models MapSet.new(["haiku_5_5", "haiku_max", "opus_5_5"])

  # ---------------------------------------------------------------------------
  # GenServer Client API
  # ---------------------------------------------------------------------------

  def has_ready_verify_task?(repo, run_id, run_row, now_iso, paid_allowed) do
    %{rows: [[flag]]} =
      repo.query!(
        """
        SELECT EXISTS (
          SELECT 1
          FROM tasks t
          WHERE t.run_id = ?1
            AND t.kind IN ('reproduce', 'verify')
            AND t.status IN ('pending', 'ready')
            AND t.active_attempt_id IS NULL
            AND t.attempt_count < t.max_attempts
            AND (t.deadline_at IS NULL OR t.deadline_at > ?2)
            AND (?3 = 1 OR t.worker_profile IN ('deterministic_sandbox', 'deterministic_git'))
            AND EXISTS (
              SELECT 1 FROM resource_locks
              WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL
            )
            AND NOT EXISTS (
              SELECT 1 FROM pending_decisions d
              WHERE d.task_id = t.id AND d.status IN ('pending', 'blocked_no_override')
            )
            AND NOT EXISTS (
              SELECT 1 FROM external_actions ea
              WHERE ea.task_id = t.id AND ea.status IN ('planned', 'in_flight', 'uncertain_needs_reconcile')
            )
            AND NOT EXISTS (
              SELECT 1 FROM task_attempts a0
              WHERE a0.task_id = t.id AND a0.reconciliation_status = 'pending'
            )
            AND NOT EXISTS (
              SELECT 1
              FROM task_dependencies td
              JOIN tasks up ON up.id = td.depends_on_task_id
              WHERE td.task_id = t.id
                AND NOT (
                  (td.satisfaction_mode = 'completed_confirmed'
                    AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                  OR (td.satisfaction_mode = 'completed_any_finding'
                    AND up.status = 'completed' AND up.finding_status IN ('accepted_confirmed', 'accepted_unknown'))
                  OR (td.satisfaction_mode = 'integrated_edit'
                    AND up.kind = 'edit' AND up.status = 'completed'
                    AND EXISTS (
                      SELECT 1 FROM task_attempts ua
                      WHERE ua.task_id = up.id AND ua.outcome_status = 'completed_valid'
                        AND ua.result_commit_sha IS NOT NULL
                    ))
                  OR (td.satisfaction_mode = 'reproduced_failure'
                    AND up.kind = 'reproduce' AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                  OR (td.satisfaction_mode = 'verified_candidate'
                    AND up.kind = 'verify' AND up.status = 'completed'
                    AND EXISTS (
                      SELECT 1 FROM evidence_items ev
                      WHERE ev.task_id = up.id AND ev.evidence_kind = 'verification_check'
                        AND ev.applicability_status = 'valid' AND ev.assertions_passed = 1
                        AND ev.commit_sha = ?4
                    ))
                  OR (td.satisfaction_mode = 'published'
                    AND up.kind = 'publish' AND up.status = 'completed')
                )
            )
        )
        """,
        [run_id, now_iso, paid_allowed, run_row.active_sha]
      )

    flag == 1
  end

  def select_next_eligible_task(
        repo,
        run_id,
        run_row,
        now_iso,
        paid_allowed,
        active_total,
        effective_non_verify_cap,
        used_credits,
        stop_cap,
        est_credits_fn,
        custom_est_fn?
      ) do
    enforce_sql_profile_budget = if custom_est_fn?, do: 0, else: 1
    row_limit = if custom_est_fn?, do: 50, else: 1

    %{rows: rows} =
      repo.query!(
        """
        SELECT t.id
        FROM tasks t
        WHERE t.run_id = ?1
          AND t.status IN ('pending', 'ready')
          AND t.active_attempt_id IS NULL
          AND t.attempt_count < t.max_attempts
          AND (t.deadline_at IS NULL OR t.deadline_at > ?2)
          AND t.worker_profile NOT IN ('opus_planner', 'opus_reviewer')
          AND NOT (?3 = 1 AND t.kind IN ('edit', 'publish'))
          AND (
            t.worker_profile IN ('deterministic_sandbox', 'deterministic_git')
            OR (
              ?4 = 1
              AND (
                ?11 = 0
                OR (
                  (?12 +
                    CASE t.worker_profile
                      WHEN 'haiku_read_only' THEN 10000
                      WHEN 'haiku_edit' THEN 15000
                      WHEN 'haiku_reviewer' THEN 10000
                      WHEN 'haiku_max_planner' THEN 30000
                      WHEN 'opus_planner' THEN 200000
                      WHEN 'opus_reviewer' THEN 200000
                      ELSE 10000
                    END <= ?13)
                  AND (
                    t.budget_cap_micros IS NULL
                    OR (
                      (
                        SELECT COALESCE(SUM(
                          CASE
                            WHEN cle.entry_kind = 'reported_usage' THEN cle.credits_micros
                            WHEN cle.entry_kind = 'estimate_hold' AND cle.metering_state IN ('estimated', 'delayed_pending') THEN cle.credits_micros
                            ELSE 0
                          END
                        ), 0)
                        FROM credit_ledger_entries cle
                        WHERE cle.task_id = t.id
                      )
                      + CASE t.worker_profile
                          WHEN 'haiku_read_only' THEN 10000
                          WHEN 'haiku_edit' THEN 15000
                          WHEN 'haiku_reviewer' THEN 10000
                          WHEN 'haiku_max_planner' THEN 30000
                          WHEN 'opus_planner' THEN 200000
                          WHEN 'opus_reviewer' THEN 200000
                          ELSE 10000
                        END <= t.budget_cap_micros
                    )
                  )
                )
              )
            )
          )
          AND (t.kind IN ('reproduce', 'verify') OR ?5 < ?6)
          AND NOT EXISTS (
            SELECT 1 FROM pending_decisions d
            WHERE d.task_id = t.id AND d.status IN ('pending', 'blocked_no_override')
          )
          AND NOT EXISTS (
            SELECT 1 FROM external_actions ea
            WHERE ea.task_id = t.id AND ea.status IN ('planned', 'in_flight', 'uncertain_needs_reconcile')
          )
          AND NOT EXISTS (
            SELECT 1 FROM task_attempts a0
            WHERE a0.task_id = t.id AND a0.reconciliation_status = 'pending'
          )
          AND NOT EXISTS (
            SELECT 1
            FROM task_dependencies td
            JOIN tasks up ON up.id = td.depends_on_task_id
            WHERE td.task_id = t.id
              AND NOT (
                (td.satisfaction_mode = 'completed_confirmed'
                  AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                OR (td.satisfaction_mode = 'completed_any_finding'
                  AND up.status = 'completed' AND up.finding_status IN ('accepted_confirmed', 'accepted_unknown'))
                OR (td.satisfaction_mode = 'integrated_edit'
                  AND up.kind = 'edit' AND up.status = 'completed'
                  AND EXISTS (
                    SELECT 1 FROM task_attempts ua
                    WHERE ua.task_id = up.id AND ua.outcome_status = 'completed_valid'
                      AND ua.result_commit_sha IS NOT NULL
                  ))
                OR (td.satisfaction_mode = 'reproduced_failure'
                  AND up.kind = 'reproduce' AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                OR (td.satisfaction_mode = 'verified_candidate'
                  AND up.kind = 'verify' AND up.status = 'completed'
                  AND EXISTS (
                    SELECT 1 FROM evidence_items ev
                    WHERE ev.task_id = up.id AND ev.evidence_kind = 'verification_check'
                      AND ev.applicability_status = 'valid' AND ev.assertions_passed = 1
                      AND ev.commit_sha = ?7
                  ))
                OR (td.satisfaction_mode = 'published'
                  AND up.kind = 'publish' AND up.status = 'completed')
              )
          )
          AND (
            t.kind != 'edit'
            OR (
              EXISTS (SELECT 1 FROM task_write_reservations r0 WHERE r0.task_id = t.id)
              AND NOT EXISTS (
                SELECT 1
                FROM task_write_reservations cand
                JOIN task_write_reservations act
                  ON act.run_id = t.run_id AND act.is_active = 1
                WHERE cand.task_id = t.id
                  AND (
                    cand.path_norm = act.path_norm
                    OR cand.path_norm = '.' OR act.path_norm = '.'
                    OR substr(cand.path_norm, 1, length(act.path_norm) + 1) = act.path_norm || '/'
                    OR substr(act.path_norm, 1, length(cand.path_norm) + 1) = cand.path_norm || '/'
                  )
              )
            )
          )
          AND (
            t.kind NOT IN ('reproduce', 'verify')
            OR EXISTS (SELECT 1 FROM resource_locks WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL)
          )
          AND (
            t.kind != 'publish'
            OR (
              EXISTS (SELECT 1 FROM resource_locks WHERE lock_name = 'git_integration_slot' AND owner_attempt_id IS NULL)
              AND (
                ?8 = 0
                OR ?9 = ?7
                OR ?10 = ?7
              )
              AND EXISTS (
                SELECT 1 FROM pending_decisions pd
                WHERE pd.run_id = t.run_id AND pd.task_id = t.id
                  AND pd.decision_kind = 'git_publish_pr'
                  AND pd.status = 'approved_consumed'
                  AND pd.candidate_commit_sha = ?7
              )
            )
          )
        ORDER BY
          CASE WHEN t.kind IN ('reproduce', 'verify') THEN 0 ELSE 1 END ASC,
          t.priority ASC,
          t.inserted_at ASC
        LIMIT ?14
        """,
        [
          run_id,
          now_iso,
          run_row.read_only_mode,
          paid_allowed,
          active_total,
          effective_non_verify_cap,
          run_row.active_sha,
          run_row.opus_final_review_required,
          run_row.opus_final_review_candidate_sha,
          run_row.human_critical_review_candidate_sha,
          enforce_sql_profile_budget,
          used_credits,
          stop_cap,
          row_limit
        ]
      )

    if custom_est_fn? do
      Enum.find_value(rows, fn [task_id] ->
        task = repo.get!(Task, task_id)
        model_id = Claims.model_for_profile(task.worker_profile)
        est_credits = max(0, est_credits_fn.(task))

        if task_within_budget?(repo, task, model_id, est_credits, used_credits, stop_cap) do
          task_id
        else
          nil
        end
      end)
    else
      case rows do
        [[task_id] | _] -> task_id
        [] -> nil
      end
    end
  end

  def execute_claim_mutation(
        repo,
        run_id,
        run_row,
        task_id,
        now_utc,
        now_iso,
        worker_node,
        lease_ttl_sec,
        est_credits_fn,
        stop_cap
      ) do
    task = repo.get!(Task, task_id)
    attempt_id = Validations.uuid7()
    attempt_number = task.attempt_count + 1
    model_id = Claims.model_for_profile(task.worker_profile)
    requested_effort = Claims.effort_for_profile(task.worker_profile)
    est_credits = max(0, est_credits_fn.(task))

    used_credits =
      run_row.credits_reported_total_micros + run_row.credits_estimated_outstanding_micros

    if not task_within_budget?(repo, task, model_id, est_credits, used_credits, stop_cap) do
      {:noop, :no_eligible_task}
    else
      Claims.do_execute_claim_mutation(
        repo,
        run_id,
        run_row,
        task,
        attempt_id,
        attempt_number,
        model_id,
        requested_effort,
        est_credits,
        now_utc,
        now_iso,
        worker_node,
        lease_ttl_sec
      )
    end
  end

  defp task_within_budget?(repo, %Task{} = task, model_id, est_credits, used_credits, stop_cap) do
    if est_credits > 0 and MapSet.member?(@paid_models, model_id) do
      run_fits? = used_credits + est_credits <= stop_cap

      task_fits? =
        if is_integer(task.budget_cap_micros) do
          task_credits_used(repo, task.id) + est_credits <= task.budget_cap_micros
        else
          true
        end

      run_fits? and task_fits?
    else
      true
    end
  end

  defp task_credits_used(repo, task_id) do
    %{rows: [[sum]]} =
      repo.query!(
        """
        SELECT COALESCE(SUM(
          CASE
            WHEN entry_kind = 'reported_usage' THEN credits_micros
            WHEN entry_kind = 'estimate_hold' AND metering_state IN ('estimated', 'delayed_pending') THEN credits_micros
            ELSE 0
          END
        ), 0)
        FROM credit_ledger_entries
        WHERE task_id = ?1
        """,
        [task_id]
      )

    sum || 0
  end
end
