defmodule Beam.Verification.Runner.TamperDetection do
  @moduledoc false
  alias Beam.Verification.Runner.Persistence
  alias Beam.Events
  alias Beam.Schemas.Validations

  def record_reproducer_tampered!(
        repo,
        run_id,
        task,
        attempt,
        candidate_sha,
        now_utc,
        broadcast?
      ) do
    now_iso = Validations.iso8601_usec(now_utc)

    tx_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        if task do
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
        end

        if attempt do
          repo.query!(
            """
            UPDATE task_attempts
            SET outcome_status = 'failed',
                error_code = 'reproducer_tampered',
                error_summary = 'Frozen reproducer test was modified on candidate commit',
                finished_at = ?1
            WHERE id = ?2
            """,
            [now_iso, attempt.id]
          )
        end

        event =
          Events.append_event!(
            run_id,
            %{
              event_type: "reproducer_tampered",
              entity_type: if(task, do: "task", else: "run"),
              entity_id: (task && task.id) || run_id,
              actor: "verification_runner",
              occurred_at: now_utc,
              payload: %{
                candidate_commit_sha: candidate_sha,
                task_id: task && task.id,
                attempt_id: attempt && attempt.id
              }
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
