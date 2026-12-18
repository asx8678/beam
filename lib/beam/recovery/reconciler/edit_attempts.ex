defmodule Beam.Recovery.Reconciler.EditAttempts do
  @moduledoc false
  alias Beam.Recovery.Reconciler.Persistence
  import Ecto.Query
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Git.Worktree
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @diff_retention_days 30
  @max_diff_bytes 262_144

  # ---------------------------------------------------------------------------
  # Full & Per-Run Reconciliation
  # ---------------------------------------------------------------------------

  def reconcile_crashed_edit_attempt(
        repo,
        attempt,
        task,
        run,
        project,
        now_utc,
        cli_opts,
        opts,
        broadcast?
      ) do
    now_iso = Validations.iso8601_usec(now_utc)

    # First ensure reconciliation_status = 'pending' to block concurrent Scheduler retries
    _ =
      Persistence.run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET reconciliation_status = 'pending',
              outcome_status = CASE WHEN outcome_status = 'in_progress' THEN 'needs_reconciliation' ELSE outcome_status END,
              process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'crashed' ELSE process_status END
          WHERE id = ?1
          """,
          [attempt.id]
        )

        {:ok, :marked_pending}
      end)

    mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
    run_ref = run.run_branch || "refs/beam/runs/#{run.id}"

    # Pure Git reconciliation strictly OUTSIDE SQLite transaction
    wt_result =
      if is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) do
        Worktree.reconcile_crashed_worktree(
          mirror_path,
          attempt.worktree_path,
          cli_opts ++ [run_ref: run_ref, result_commit_sha: attempt.result_commit_sha]
        )
      else
        dirty_info =
          case Worktree.capture_dirty_diff(attempt.worktree_path, cli_opts) do
            {:ok, info} ->
              info

            _ ->
              %{
                content: "",
                was_truncated: false,
                byte_size: 0,
                original_bytes: 0,
                dirty_files: [],
                has_index_lock: false
              }
          end

        _ = File.rm_rf(attempt.worktree_path)

        {:ok, :discarded,
         %{dirty_diff: dirty_info, had_index_lock: dirty_info.has_index_lock, removed: true}}
      end

    case wt_result do
      {:ok, :already_promoted, info} ->
        on_candidate_changed =
          Keyword.get(
            opts,
            :on_candidate_commit_changed_fn,
            &Budget.on_candidate_commit_changed/3
          )

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = 'exited_ok',
                  outcome_status = 'completed_valid',
                  reconciliation_status = 'reconciled_clean',
                  result_commit_sha = ?1,
                  finished_at = COALESCE(finished_at, ?2)
              WHERE id = ?3
              """,
              [info.commit_sha, now_iso, attempt.id]
            )

            repo.query!(
              """
              UPDATE tasks
              SET status = 'completed',
                  finding_status = 'accepted_confirmed',
                  active_attempt_id = NULL,
                  updated_at = ?1
              WHERE id = ?2
              """,
              [now_iso, task.id]
            )

            Persistence.clear_write_reservations_and_locks_in_tx!(
              repo,
              task.id,
              attempt.id,
              now_iso
            )

            Persistence.safe_release_attempt_holds_in_tx!(
              repo,
              run.id,
              attempt.id,
              now_utc
            )

            budget_events =
              if run.candidate_commit_sha != info.commit_sha do
                preserve_ids =
                  EvidenceItem
                  |> where(
                    [e],
                    e.run_id == ^run.id and
                      e.evidence_kind == "verification_check" and
                      e.commit_sha == ^info.commit_sha and
                      e.applicability_status == "valid"
                  )
                  |> select([e], e.id)
                  |> repo.all()

                case on_candidate_changed.(
                       run.id,
                       info.commit_sha,
                       repo: repo,
                       preserve_evidence_ids: preserve_ids,
                       actor: "reconciler",
                       broadcast: false
                     ) do
                  {:ok, %{events: evs}} when is_list(evs) -> evs
                  {:ok, _} -> []
                  :ok -> []
                  {:error, reason} -> repo.rollback(reason)
                end
              else
                []
              end

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "worktree_reconciled_already_promoted",
                  entity_type: "task_attempt",
                  entity_id: attempt.id,
                  actor: "reconciler",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    commit_sha: info.commit_sha,
                    ref: info.ref
                  }
                },
                repo: repo
              )

            {:ok,
             %{
               outcome: :reconciled_clean,
               already_promoted: true,
               commit_sha: info.commit_sha,
               attempt: repo.get!(TaskAttempt, attempt.id),
               task: repo.get!(Task, task.id),
               event: event,
               budget_events: budget_events
             }}
          end)

        case tx_res do
          {:ok, %{event: event} = res} ->
            if broadcast? do
              Events.broadcast_after_commit((res.budget_events || []) ++ [event])
            end

            {:ok, res}

          {:error, reason} ->
            {:error, reason}
        end

      {:ok, :discarded, %{dirty_diff: dirty_info, had_index_lock: had_lock}} ->
        diff_file =
          Persistence.write_dirty_diff_artifact!(
            run.id,
            attempt.id,
            dirty_info,
            opts
          )

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            artifact =
              ArtifactRecord.changeset(%ArtifactRecord{}, %{
                id: Validations.uuid7(),
                run_id: run.id,
                task_id: task.id,
                attempt_id: attempt.id,
                artifact_kind: "diff_patch",
                storage_path: diff_file.storage_path,
                content_type: "text/x-diff",
                sha256_digest: diff_file.sha256_digest,
                byte_size: diff_file.byte_size,
                max_bytes_limit: max(@max_diff_bytes, diff_file.byte_size),
                was_truncated: diff_file.was_truncated,
                redaction_status: "redacted",
                redaction_rules_version: 1,
                retention_expires_at:
                  DateTime.add(now_utc, @diff_retention_days * 86_400, :second),
                created_at: now_utc
              })
              |> repo.insert!()

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'crashed' ELSE process_status END,
                  outcome_status = 'failed',
                  reconciliation_status = 'reconciled_discarded',
                  error_code = COALESCE(error_code, 'worker_crashed_mid_edit'),
                  error_summary = ?1,
                  finished_at = COALESCE(finished_at, ?2)
              WHERE id = ?3
              """,
              [
                "Dirty worktree reconciled and discarded after crash (artifact #{artifact.id})",
                now_iso,
                attempt.id
              ]
            )

            Persistence.clear_write_reservations_and_locks_in_tx!(
              repo,
              task.id,
              attempt.id,
              now_iso
            )

            Persistence.safe_release_attempt_holds_in_tx!(
              repo,
              run.id,
              attempt.id,
              now_utc
            )

            live_task = repo.get!(Task, task.id)
            retryable? = live_task.attempt_count < live_task.max_attempts
            next_task_status = if retryable?, do: "ready", else: "failed"

            repo.query!(
              """
              UPDATE tasks
              SET status = ?1,
                  active_attempt_id = NULL,
                  updated_at = ?2
              WHERE id = ?3
              """,
              [next_task_status, now_iso, task.id]
            )

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "worktree_reconciled_after_crash",
                  entity_type: "task_attempt",
                  entity_id: attempt.id,
                  actor: "reconciler",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    artifact_id: artifact.id,
                    dirty_files: dirty_info.dirty_files,
                    had_index_lock: had_lock,
                    retryable: retryable?
                  }
                },
                repo: repo
              )

            {:ok,
             %{
               outcome: :reconciled_discarded,
               artifact: artifact,
               dirty_files: dirty_info.dirty_files,
               had_index_lock: had_lock,
               retryable?: retryable?,
               attempt: repo.get!(TaskAttempt, attempt.id),
               task: repo.get!(Task, task.id),
               event: event
             }}
          end)

        case tx_res do
          {:ok, %{event: event} = res} ->
            if broadcast?, do: Events.broadcast_after_commit(event)
            {:ok, res}

          {:error, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end
end
