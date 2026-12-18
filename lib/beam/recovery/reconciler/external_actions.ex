defmodule Beam.Recovery.Reconciler.ExternalActions do
  @moduledoc false
  alias Beam.Recovery.Reconciler.Persistence
  alias Beam.Approvals
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Git.Mirror
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def reconcile_crashed_non_edit_attempt(repo, attempt, task, run, now_utc, broadcast?) do
    now_iso = Validations.iso8601_usec(now_utc)

    if is_binary(attempt.isolated_workdir) and attempt.isolated_workdir != "" do
      _ = Mirror.cleanup_readonly_snapshot(attempt.isolated_workdir)
    end

    tx_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'crashed' ELSE process_status END,
              outcome_status = 'failed',
              reconciliation_status = 'reconciled_clean',
              error_code = COALESCE(error_code, 'worker_crashed'),
              finished_at = COALESCE(finished_at, ?1)
          WHERE id = ?2
          """,
          [now_iso, attempt.id]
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

        if live_task.status in ["claimed", "running", "awaiting_integration"] do
          next_status = if retryable?, do: "ready", else: "failed"

          repo.query!(
            """
            UPDATE tasks
            SET status = ?1,
                active_attempt_id = NULL,
                updated_at = ?2
            WHERE id = ?3
            """,
            [next_status, now_iso, task.id]
          )
        else
          repo.query!(
            """
            UPDATE tasks
            SET active_attempt_id = CASE WHEN active_attempt_id = ?1 THEN NULL ELSE active_attempt_id END,
                updated_at = ?2
            WHERE id = ?3
            """,
            [attempt.id, now_iso, task.id]
          )
        end

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: "attempt_reconciled_after_crash",
              entity_type: "task_attempt",
              entity_id: attempt.id,
              actor: "reconciler",
              occurred_at: now_utc,
              payload: %{
                task_id: task.id,
                attempt_id: attempt.id,
                retryable: retryable?
              }
            },
            repo: repo
          )

        {:ok,
         %{
           outcome: :reconciled_clean,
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
  end

  # ---------------------------------------------------------------------------
  # Phase D: Durable-Receipt Connector Fetch Reconciliation (0 Duplicate Fetches)
  # ---------------------------------------------------------------------------

  def reconcile_connector_fetch_action(%ExternalAction{} = action, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    target_params =
      Persistence.decode_json_map(action.target_params_json)

    connector_opts =
      opts
      |> Keyword.get(:connector_opts, [])
      |> Persistence.maybe_put_kw(
        :fixtures_dir,
        Keyword.get(opts, :fixtures_dir)
      )
      |> Persistence.maybe_put_kw(
        :connector_adapter,
        Keyword.get(opts, :connector_adapter)
      )
      |> Persistence.maybe_put_kw(
        :target_params,
        if(target_params == %{}, do: nil, else: target_params)
      )

    finalize_opts =
      [
        repo: repo,
        now_utc: now_utc,
        broadcast: broadcast?,
        reconciled: true,
        connector_opts: connector_opts
      ]
      |> Persistence.maybe_put_kw(
        :fixtures_dir,
        Keyword.get(opts, :fixtures_dir)
      )

    # Inspect durable disk receipt + SHA-256 fixture strictly OUTSIDE SQLite tx FIRST!
    case Source.reconcile_receipt(action.id, connector_opts) do
      {:ok, %FetchResult{} = fetch_result} ->
        case Approvals.finalize_reconciled_fetch(action.id, fetch_result, finalize_opts) do
          {:ok, res} ->
            {:ok, res}

          {:error, reason} ->
            mark_connector_fetch_reconciliation_failed(repo, action, reason, now_utc, broadcast?)
        end

      {:error, :receipt_not_found}
      when action.status == "planned" and is_binary(action.pending_decision_id) ->
        # Crash happened between Approvals.decide(:fetch_once) commit ('planned') and dispatch:
        # dispatch ONCE cleanly via Approvals.execute_approved_fetch/2 so the task never deadlocks!
        exec_opts =
          [
            repo: repo,
            now_utc: now_utc,
            broadcast: broadcast?,
            connector_opts: connector_opts
          ]
          |> Persistence.maybe_put_kw(
            :fixtures_dir,
            Keyword.get(opts, :fixtures_dir)
          )
          |> Persistence.maybe_put_kw(
            :connector_adapter,
            Keyword.get(opts, :connector_adapter)
          )

        Approvals.execute_approved_fetch(action.pending_decision_id, exec_opts)

      {:error, reason} ->
        # NEVER silently re-fetch an already-dispatched single-use approval or a corrupt receipt!
        mark_connector_fetch_reconciliation_failed(repo, action, reason, now_utc, broadcast?)
    end
  end

  defp mark_connector_fetch_reconciliation_failed(repo, action, reason, now_utc, broadcast?) do
    now_iso = Validations.iso8601_usec(now_utc)
    summary = Redactor.redact("fetch_reconciliation_required: #{inspect(reason)}")

    tx_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE external_actions
          SET status = 'failed',
              error_summary = ?1,
              reconciled_at = ?2,
              completed_at = COALESCE(completed_at, ?2),
              updated_at = ?2
          WHERE id = ?3
          """,
          [summary, now_iso, action.id]
        )

        if action.task_id do
          repo.query!(
            """
            UPDATE tasks
            SET status = 'blocked',
                finding_status = 'unverified',
                updated_at = ?1
            WHERE id = ?2
            """,
            [now_iso, action.task_id]
          )
        end

        event =
          Events.append_event!(
            action.run_id,
            %{
              event_type: "connector_fetch_reconciliation_failed",
              entity_type: "external_action",
              entity_id: action.id,
              actor: "reconciler",
              occurred_at: now_utc,
              payload: %{
                external_action_id: action.id,
                task_id: action.task_id,
                reason: summary,
                remediation:
                  "Authorize a fresh Fetch once request or attach an approved sanitized local snapshot."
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

    {:error, {:fetch_reconciliation_required, reason}}
  end
end
