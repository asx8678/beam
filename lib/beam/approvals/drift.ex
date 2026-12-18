defmodule Beam.Approvals.Drift do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Resources
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations

  def detect_drift(decision, run, project, task, params, action, opts) do
    expected_digest = Resources.fetch_str(params, :expected_binding_digest)
    expected_policy_version = Resources.fetch_int(params, :expected_policy_version)
    require_digest? = Keyword.get(opts, :require_binding_digest, true)
    active_sha = DecisionContext.active_commit_sha(run)
    live_inputs_digest = DecisionContext.current_inputs_digest(run, task)

    allowed_task_statuses =
      if decision.decision_kind == "effort_mismatch_fallback" do
        ["awaiting_approval", "blocked"]
      else
        ["awaiting_approval"]
      end

    cond do
      require_digest? and action in [:fetch_once, :approve_once] and is_nil(expected_digest) ->
        {:drift, :missing_expected_binding_digest}

      is_binary(expected_digest) and expected_digest != decision.request_binding_digest ->
        {:drift, :binding_digest_mismatch}

      is_integer(expected_policy_version) and expected_policy_version != decision.policy_version ->
        {:drift, :expected_policy_version_mismatch}

      project.policy_version != decision.policy_version ->
        {:drift, :policy_version_changed}

      run.base_commit_sha != decision.base_commit_sha ->
        {:drift, :base_commit_changed}

      active_sha != decision.candidate_commit_sha ->
        {:drift, :candidate_commit_changed}

      live_inputs_digest != decision.inputs_digest ->
        {:drift, :inputs_changed}

      task != nil and task.status not in allowed_task_statuses ->
        {:drift, {:task_status_changed, task.status}}

      true ->
        :ok
    end
  end

  def has_uncertain_external_action?(repo, run_id, task_id, decision_id, decision_kind) do
    %{rows: [[flag]]} =
      cond do
        is_binary(task_id) or is_binary(decision_id) ->
          repo.query!(
            """
            SELECT EXISTS (
              SELECT 1
              FROM external_actions
              WHERE run_id = ?1
                AND status IN ('in_flight', 'uncertain_needs_reconcile')
                AND ((?2 IS NOT NULL AND task_id = ?2) OR (?3 IS NOT NULL AND pending_decision_id = ?3))
            )
            """,
            [run_id, task_id, decision_id]
          )

        decision_kind == "test_access_fetch" ->
          repo.query!(
            """
            SELECT EXISTS (
              SELECT 1
              FROM external_actions
              WHERE run_id = ?1
                AND task_id IS NULL
                AND action_kind = 'connector_fetch'
                AND status IN ('in_flight', 'uncertain_needs_reconcile')
            )
            """,
            [run_id]
          )

        decision_kind == "git_publish_pr" ->
          repo.query!(
            """
            SELECT EXISTS (
              SELECT 1
              FROM external_actions
              WHERE run_id = ?1
                AND task_id IS NULL
                AND action_kind IN ('git_create_pr', 'git_push_branch')
                AND status IN ('in_flight', 'uncertain_needs_reconcile')
            )
            """,
            [run_id]
          )

        true ->
          %{rows: [[0]]}
      end

    flag == 1
  end

  def transition_task_for_decision!(
        repo,
        task,
        attempt_id,
        new_status,
        new_finding_status,
        now_iso,
        now_utc
      ) do
    if new_finding_status do
      repo.query!(
        """
        UPDATE tasks
        SET status = ?1,
            finding_status = ?2,
            active_attempt_id = CASE WHEN ?3 IS NOT NULL AND active_attempt_id = ?3 THEN NULL ELSE active_attempt_id END,
            updated_at = ?4
        WHERE id = ?5
        """,
        [new_status, new_finding_status, attempt_id, now_iso, task.id]
      )
    else
      repo.query!(
        """
        UPDATE tasks
        SET status = ?1,
            active_attempt_id = CASE WHEN ?2 IS NOT NULL AND active_attempt_id = ?2 THEN NULL ELSE active_attempt_id END,
            updated_at = ?3
        WHERE id = ?4
        """,
        [new_status, attempt_id, now_iso, task.id]
      )
    end

    if is_binary(attempt_id) do
      attempt_outcome =
        if new_status == "awaiting_approval", do: "awaiting_approval", else: "failed"

      repo.query!(
        """
        UPDATE task_attempts
        SET outcome_status = ?1,
            finished_at = COALESCE(finished_at, ?2)
        WHERE id = ?3 AND outcome_status = 'in_progress'
        """,
        [attempt_outcome, Validations.iso8601_usec(now_utc), attempt_id]
      )

      # Release sandbox_slot immediately when pausing for approval or blocking
      repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = NULL,
            owner_task_id = NULL,
            owner_attempt_id = NULL,
            owner_token = NULL,
            acquired_at = NULL,
            lease_expires_at = NULL
        WHERE lock_name = 'sandbox_slot' AND owner_attempt_id = ?1
        """,
        [attempt_id]
      )
    end

    :ok
  end

  def load_context(repo, run_id, task_id) do
    case repo.get(Run, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{} = run ->
        project = repo.get!(Project, run.project_id)

        if is_binary(task_id) do
          case repo.get(Task, task_id) do
            %Task{run_id: ^run_id} = task -> {:ok, run, project, task}
            _ -> {:error, :task_not_found}
          end
        else
          {:ok, run, project, nil}
        end
    end
  end
end
