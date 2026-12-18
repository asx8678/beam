defmodule Beam.Scheduler.Claims do
  @moduledoc false

  alias Beam.Events
  alias Beam.Schemas.CreditLedgerEntry
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @paid_models MapSet.new(["haiku_5_5", "haiku_max", "opus_5_5"])

  # ---------------------------------------------------------------------------
  # GenServer Client API
  # ---------------------------------------------------------------------------

  def do_execute_claim_mutation(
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
      ) do
    attempt_changeset =
      TaskAttempt.changeset(%TaskAttempt{}, %{
        id: attempt_id,
        run_id: run_id,
        task_id: task.id,
        attempt_number: attempt_number,
        plan_revision: run_row.current_plan_revision,
        worker_node: worker_node,
        model_id: model_id,
        requested_effort: requested_effort,
        base_commit_sha: run_row.active_sha,
        process_status: "starting",
        outcome_status: "in_progress",
        reconciliation_status: "none",
        new_evidence_count: 0,
        estimated_credits_micros: est_credits,
        started_at: now_utc,
        heartbeat_at: now_utc
      })

    attempt =
      case repo.insert(attempt_changeset) do
        {:ok, inserted} -> inserted
        {:error, reason} -> repo.rollback(reason)
      end

    %{num_rows: updated_task_rows} =
      repo.query!(
        """
        UPDATE tasks
        SET status = 'claimed',
            attempt_count = attempt_count + 1,
            active_attempt_id = ?1,
            updated_at = ?2
        WHERE id = ?3 AND active_attempt_id IS NULL
        """,
        [attempt_id, now_iso, task.id]
      )

    if updated_task_rows != 1 do
      repo.rollback(:claim_race_lost)
    end

    if task.kind == "edit" do
      repo.query!(
        """
        UPDATE task_write_reservations
        SET is_active = 1,
            updated_at = ?1
        WHERE task_id = ?2
        """,
        [now_iso, task.id]
      )
    end

    if task.kind in ["reproduce", "verify"] do
      acquire_slot_lock!(
        repo,
        "sandbox_slot",
        run_id,
        task.id,
        attempt_id,
        worker_node,
        now_utc,
        lease_ttl_sec
      )
    end

    if task.kind == "publish" do
      acquire_slot_lock!(
        repo,
        "git_integration_slot",
        run_id,
        task.id,
        attempt_id,
        worker_node,
        now_utc,
        lease_ttl_sec
      )
    end

    if est_credits > 0 and MapSet.member?(@paid_models, model_id) do
      entry_cs =
        CreditLedgerEntry.changeset(%CreditLedgerEntry{}, %{
          id: Validations.uuid7(),
          run_id: run_id,
          task_id: task.id,
          attempt_id: attempt_id,
          model_id: model_id,
          effort_level: requested_effort || "default",
          entry_kind: "estimate_hold",
          credits_micros: est_credits,
          metering_state: "estimated",
          recorded_at: now_utc
        })

      case repo.insert(entry_cs) do
        {:ok, _} -> :ok
        {:error, reason} -> repo.rollback(reason)
      end

      repo.query!(
        """
        UPDATE runs
        SET credits_estimated_outstanding_micros = credits_estimated_outstanding_micros + ?1,
            updated_at = ?2
        WHERE id = ?3
        """,
        [est_credits, now_iso, run_id]
      )
    end

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "task_claimed",
          entity_type: "task",
          entity_id: task.id,
          actor: "scheduler",
          occurred_at: now_utc,
          payload: %{
            task_id: task.id,
            logical_key: task.logical_key,
            kind: task.kind,
            worker_profile: task.worker_profile,
            attempt_id: attempt_id,
            attempt_number: attempt_number,
            base_commit_sha: run_row.active_sha,
            estimated_credits_micros: est_credits
          }
        },
        repo: repo
      )

    updated_task = repo.get!(Task, task.id)

    {:claimed, %{task: updated_task, attempt: attempt, event: event}}
  end

  defp acquire_slot_lock!(
         repo,
         lock_name,
         run_id,
         task_id,
         attempt_id,
         token,
         now_utc,
         lease_ttl_sec
       ) do
    now_iso = Validations.iso8601_usec(now_utc)
    lease_exp_iso = now_utc |> DateTime.add(lease_ttl_sec, :second) |> Validations.iso8601_usec()

    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = ?1,
            owner_task_id = ?2,
            owner_attempt_id = ?3,
            owner_token = ?4,
            acquired_at = ?5,
            lease_expires_at = ?6
        WHERE lock_name = ?7 AND owner_attempt_id IS NULL
        """,
        [run_id, task_id, attempt_id, token, now_iso, lease_exp_iso, lock_name]
      )

    if changed != 1 do
      repo.rollback({:lock_unavailable, lock_name})
    end

    :ok
  end

  def default_est_credits(%Task{worker_profile: profile}) do
    case profile do
      "deterministic_sandbox" -> 0
      "deterministic_git" -> 0
      "haiku_read_only" -> 10_000
      "haiku_edit" -> 15_000
      "haiku_reviewer" -> 10_000
      "haiku_max_planner" -> 30_000
      "opus_planner" -> 200_000
      "opus_reviewer" -> 200_000
      _ -> 10_000
    end
  end

  def model_for_profile(profile) do
    case profile do
      "haiku_read_only" -> "haiku_5_5"
      "haiku_edit" -> "haiku_5_5"
      "haiku_reviewer" -> "haiku_5_5"
      "haiku_max_planner" -> "haiku_max"
      "opus_planner" -> "opus_5_5"
      "opus_reviewer" -> "opus_5_5"
      _ -> nil
    end
  end

  def effort_for_profile(profile) do
    case profile do
      "haiku_max_planner" -> "max"
      "opus_planner" -> "low"
      "opus_reviewer" -> "low"
      "haiku_read_only" -> "default"
      "haiku_edit" -> "default"
      "haiku_reviewer" -> "default"
      _ -> nil
    end
  end

  def with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  def with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    previous = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(previous)
    end
  end

  def run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> {:ok, val}
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, {:ok, val}} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end
end
