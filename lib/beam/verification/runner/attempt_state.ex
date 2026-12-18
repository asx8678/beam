defmodule Beam.Verification.Runner.AttemptState do
  @moduledoc false
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.Slots
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def maybe_mark_attempt_failed_on_error(repo, task, attempt, reason, now_utc, broadcast?) do
    # If blocked by policy, Approvals.create_blocked_record already moved task to blocked.
    if match?({:policy_blocked, _}, reason) do
      :ok
    else
      now_iso = Validations.iso8601_usec(now_utc)
      summary = reason |> inspect() |> Redactor.redact()

      tx_res =
        Persistence.run_in_immediate_tx(repo, fn ->
          repo.query!(
            """
            UPDATE task_attempts
            SET process_status = 'exited_error',
                outcome_status = 'failed',
                error_code = 'verification_error',
                error_summary = ?1,
                finished_at = ?2
            WHERE id = ?3 AND outcome_status = 'in_progress'
            """,
            [summary, now_iso, attempt.id]
          )

          repo.query!(
            """
            UPDATE tasks
            SET status = 'failed',
                finding_status = 'unverified',
                active_attempt_id = NULL,
                updated_at = ?1
            WHERE id = ?2 AND active_attempt_id = ?3
            """,
            [now_iso, task.id, attempt.id]
          )

          event =
            Events.append_event!(
              task.run_id,
              %{
                event_type: "verification_error",
                entity_type: "task",
                entity_id: task.id,
                actor: "verification_runner",
                occurred_at: now_utc,
                payload: %{task_id: task.id, attempt_id: attempt.id, error: summary}
              },
              repo: repo
            )

          {:ok, event}
        end)

      case tx_res do
        {:ok, event} when broadcast? -> Events.broadcast_after_commit(event)
        _ -> :ok
      end
    end
  end

  def mark_late_ignored!(repo, attempt, run_id, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)
    Slots.release_sandbox_slot_for_attempt_in_tx!(repo, attempt.id)

    repo.query!(
      """
      UPDATE task_attempts
      SET outcome_status = 'late_ignored',
          finished_at = COALESCE(finished_at, ?1)
      WHERE id = ?2
      """,
      [now_iso, attempt.id]
    )

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "late_result_ignored",
          entity_type: "task_attempt",
          entity_id: attempt.id,
          actor: "verification_runner",
          occurred_at: now_utc,
          payload: %{attempt_id: attempt.id, task_id: attempt.task_id}
        },
        repo: repo
      )

    {:ok, {:late_ignored, event}}
  end

  def write_redacted_artifact_file!(run_id, kind, raw_content, max_bytes, opts) do
    capped = Redactor.redact_and_truncate(raw_content || "", max_bytes)

    artifacts_root =
      Keyword.get(opts, :artifacts_dir) ||
        Definitions.default_artifacts_dir()

    dir = Path.join(artifacts_root, run_id)
    File.mkdir_p!(dir)
    filename = "#{kind}_#{Validations.uuid7()}.log"
    path = Path.join(dir, filename)
    File.write!(path, capped.content)

    %{
      storage_path: path,
      sha256_digest: Validations.sha256_hex(capped.content),
      byte_size: capped.byte_size,
      was_truncated: capped.was_truncated
    }
  end

  def insert_artifact_record!(
        repo,
        run_id,
        task_id,
        attempt_id,
        artifact_kind,
        content_type,
        file_info,
        max_bytes,
        retention_days,
        now_utc,
        extra_truncated? \\ false
      ) do
    cs =
      ArtifactRecord.changeset(%ArtifactRecord{}, %{
        id: Validations.uuid7(),
        run_id: run_id,
        task_id: task_id,
        attempt_id: attempt_id,
        artifact_kind: artifact_kind,
        storage_path: file_info.storage_path,
        content_type: content_type,
        sha256_digest: file_info.sha256_digest,
        byte_size: file_info.byte_size,
        max_bytes_limit: max(max_bytes, file_info.byte_size),
        was_truncated: file_info.was_truncated or extra_truncated?,
        redaction_status: "redacted",
        redaction_rules_version: 1,
        retention_expires_at: DateTime.add(now_utc, retention_days * 86_400, :second),
        created_at: now_utc
      })

    repo.insert!(cs)
  end

  def insert_evidence_item!(repo, attrs) do
    cs = EvidenceItem.changeset(%EvidenceItem{}, Map.put_new(attrs, :id, Validations.uuid7()))
    repo.insert!(cs)
  end

  def load_task_context(repo, task_id, attempt_id) do
    with %Task{} = task <- repo.get(Task, task_id),
         %TaskAttempt{task_id: ^task_id} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Run{} = run <- repo.get(Run, task.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      {:ok, task, attempt, run, project}
    else
      nil -> {:error, :not_found}
      _ -> {:error, :attempt_task_mismatch}
    end
  end

  def ensure_attempt_live(task, attempt) do
    if attempt_superseded?(task, attempt) do
      {:error, :attempt_superseded}
    else
      :ok
    end
  end

  def attempt_superseded?(task, attempt) do
    not is_nil(attempt.superseded_at) or
      attempt.outcome_status in ["superseded", "late_ignored"] or
      (not is_nil(task.active_attempt_id) and task.active_attempt_id != attempt.id)
  end
end
