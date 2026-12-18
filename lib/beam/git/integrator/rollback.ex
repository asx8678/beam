defmodule Beam.Git.Integrator.Rollback do
  @moduledoc false

  import Ecto.Query
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Git.Mirror
  alias Beam.Git.Worktree
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.TaskWriteReservation
  alias Beam.Schemas.Validations
  @default_lease_ttl_sec 300
  @diff_retention_days 30
  @max_diff_bytes 262_144

  def abort_integration(
        repo,
        run,
        task,
        attempt,
        slot_token,
        error_code,
        error_summary,
        event_type,
        diff_art_file,
        mirror_path,
        now_utc,
        cli_opts,
        broadcast?,
        extra_payload \\ %{}
      ) do
    now_iso = Validations.iso8601_usec(now_utc)
    redacted_summary = Redactor.redact(error_summary)

    tx_res =
      run_in_immediate_tx(repo, fn ->
        artifact_id =
          if diff_art_file do
            cs =
              ArtifactRecord.changeset(%ArtifactRecord{}, %{
                id: Validations.uuid7(),
                run_id: run.id,
                task_id: task.id,
                attempt_id: attempt.id,
                artifact_kind: "diff_patch",
                storage_path: diff_art_file.storage_path,
                content_type: "text/x-diff",
                sha256_digest: diff_art_file.sha256_digest,
                byte_size: diff_art_file.byte_size,
                max_bytes_limit: max(@max_diff_bytes, diff_art_file.byte_size),
                was_truncated: diff_art_file.was_truncated,
                redaction_status: "redacted",
                redaction_rules_version: 1,
                retention_expires_at:
                  DateTime.add(now_utc, @diff_retention_days * 86_400, :second),
                created_at: now_utc
              })

            repo.insert!(cs).id
          else
            nil
          end

        repo.query!(
          """
          UPDATE tasks
          SET status = 'failed',
              finding_status = 'unverified',
              active_attempt_id = NULL,
              updated_at = ?1
          WHERE id = ?2
          """,
          [now_iso, task.id]
        )

        repo.query!(
          """
          UPDATE task_attempts
          SET outcome_status = 'failed',
              result_commit_sha = NULL,
              error_code = ?1,
              error_summary = ?2,
              finished_at = ?3
          WHERE id = ?4
          """,
          [error_code, redacted_summary, now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE task_write_reservations
          SET is_active = 0,
              updated_at = ?1
          WHERE task_id = ?2
          """,
          [now_iso, task.id]
        )

        release_git_slot_in_tx!(repo, slot_token)

        payload =
          extra_payload
          |> Map.merge(%{
            task_id: task.id,
            attempt_id: attempt.id,
            error_code: error_code,
            error_summary: redacted_summary,
            artifact_id: artifact_id
          })

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: event_type,
              entity_type: "task_attempt",
              entity_id: attempt.id,
              actor: "git_integrator",
              occurred_at: now_utc,
              payload: payload
            },
            repo: repo
          )

        {:ok, event}
      end)

    if is_binary(mirror_path) and is_binary(attempt.worktree_path) do
      _ = Worktree.remove(mirror_path, attempt.worktree_path, cli_opts)
    end

    case tx_res do
      {:ok, event} when broadcast? -> Events.broadcast_after_commit(event)
      _ -> :ok
    end
  end

  def acquire_git_integration_slot(repo, run_id, task_id, attempt_id, token, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)

    lease_exp_iso =
      now_utc |> DateTime.add(@default_lease_ttl_sec, :second) |> Validations.iso8601_usec()

    run_in_immediate_tx(repo, fn ->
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
          WHERE lock_name = 'git_integration_slot'
            AND (owner_attempt_id IS NULL OR owner_attempt_id = ?3)
          """,
          [run_id, task_id, attempt_id, token, now_iso, lease_exp_iso]
        )

      if changed == 1 do
        repo.query!(
          """
          UPDATE tasks
          SET status = 'awaiting_integration',
              updated_at = ?1
          WHERE id = ?2 AND status IN ('claimed', 'running', 'awaiting_integration')
          """,
          [now_iso, task_id]
        )

        {:ok, :acquired}
      else
        {:error, {:lock_unavailable, "git_integration_slot"}}
      end
    end)
    |> case do
      {:ok, :acquired} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def release_git_slot_in_tx!(repo, token) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'git_integration_slot' AND owner_token = ?1
      """,
      [token]
    )

    :ok
  end

  def release_git_integration_slot_by_token(repo, token) do
    _ =
      run_in_immediate_tx(repo, fn ->
        release_git_slot_in_tx!(repo, token)
        {:ok, :released}
      end)

    :ok
  rescue
    _ -> :ok
  end

  def load_attempt_context(repo, attempt_id) do
    with %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Task{} = task <- repo.get(Task, attempt.task_id),
         %Run{} = run <- repo.get(Run, attempt.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      {:ok, attempt, task, run, project}
    else
      nil -> {:error, :attempt_not_found}
    end
  end

  def validate_integratable(attempt, task, run) do
    cond do
      run.read_only_mode == true ->
        {:error, :read_only_review_run}

      task.kind != "edit" ->
        {:error, :not_an_edit_task}

      not is_nil(attempt.superseded_at) or
          attempt.outcome_status in ["superseded", "late_ignored"] ->
        {:error, :attempt_superseded}

      not is_nil(task.active_attempt_id) and task.active_attempt_id != attempt.id ->
        {:error, :attempt_superseded}

      not is_binary(attempt.worktree_path) or not File.dir?(attempt.worktree_path) ->
        {:error, :worktree_not_found}

      true ->
        :ok
    end
  end

  def load_reserved_paths(repo, task_id) do
    TaskWriteReservation
    |> where([r], r.task_id == ^task_id and r.is_active == true)
    |> select([r], r.path_norm)
    |> order_by([r], asc: r.path_norm)
    |> repo.all()
  end

  def resolve_run_head_sha(mirror_path, run_ref, run, cli_opts) do
    case Mirror.pin_commit(mirror_path, run_ref, cli_opts) do
      {:ok, sha} ->
        {:ok, sha}

      {:error, _} ->
        # Initialize run branch at base_commit_sha if not yet created in mirror
        with {:ok, _ref} <-
               Mirror.init_run_branch(mirror_path, run.id, run.base_commit_sha, cli_opts) do
          {:ok, run.base_commit_sha}
        end
    end
  end

  def persist_diff_file!(run_id, attempt_id, content, opts) do
    capped = Redactor.redact_and_truncate(content || "", @max_diff_bytes)

    artifacts_root =
      Keyword.get(opts, :artifacts_dir) ||
        Path.join(
          Application.get_env(:beam, :data_dir) || Path.join(System.tmp_dir!(), "beam_data"),
          "artifacts"
        )

    dir = Path.join(artifacts_root, run_id)
    File.mkdir_p!(dir)
    path = Path.join(dir, "violation_#{attempt_id}_#{Validations.uuid7()}.patch")
    File.write!(path, capped.content)

    %{
      storage_path: path,
      sha256_digest: Validations.sha256_hex(capped.content),
      byte_size: capped.byte_size,
      was_truncated: capped.was_truncated
    }
  end

  def run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  def capture_dynamic_repo(repo) do
    if function_exported?(repo, :get_dynamic_repo, 0) do
      case repo.get_dynamic_repo() do
        pid when is_pid(pid) -> pid
        _ -> nil
      end
    else
      nil
    end
  end

  def with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  def with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end
end
