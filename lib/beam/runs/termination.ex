defmodule Beam.Runs.Termination do
  @moduledoc false
  alias Beam.Runs.ActiveSlot
  alias Beam.Runs.Parameters
  alias Beam.Runs.Persistence
  alias Beam.Runs.Receipts
  import Ecto.Query
  alias Beam.Approvals
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Repo
  alias Beam.RunSupervisor
  alias Beam.Git.Worktree
  alias Beam.Recovery.Reconciler
  alias Beam.Runs.RunServer
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def transition_terminal_run(run_id, target_status, event_type, params, actor, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = Parameters.fetch_str(params, :request_id, nil)
    reason = Parameters.fetch_str(params, :reason, nil)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      # Stop active workers/RunServer BEFORE cancelling attempts & releasing active_run_slot
      if target_status == "cancelled" do
        _ = RunServer.cancel_and_wait(run_id, 5_000)
      end

      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      payload = %{command: event_type, run_id: run_id, status: target_status}

      tx_res =
        Persistence.run_in_immediate_tx(repo, fn ->
          with :ok <-
                 Receipts.check_optional_receipt(
                   repo,
                   "run:#{run_id}",
                   request_id,
                   payload
                 ) do
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{status: ^target_status} = existing ->
                ActiveSlot.release_active_run_slot!(repo, run_id)
                {:ok, {:updated, existing, [], []}}

              %Run{} = run ->
                repo.query!(
                  """
                  UPDATE runs
                  SET status = ?1,
                      pause_new_work = 1,
                      blocker_summary = COALESCE(?2, blocker_summary),
                      completed_at = COALESCE(completed_at, ?3),
                      updated_at = ?3
                  WHERE id = ?4
                  """,
                  [target_status, reason, now_iso, run.id]
                )

                {extra_events, worktree_attempts} =
                  if target_status == "cancelled" do
                    cancel_run_children_in_tx!(repo, run, actor.id, now_utc, now_iso)
                  else
                    {[], []}
                  end

                ActiveSlot.release_active_run_slot!(repo, run.id)

                updated = repo.get!(Run, run.id)

                Receipts.record_optional_receipt!(
                  repo,
                  "run:#{run_id}",
                  request_id,
                  event_type,
                  payload,
                  %{run_id: run.id, status: target_status},
                  run.id,
                  actor.id
                )

                ev =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: event_type,
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{
                        previous_status: run.status,
                        status: target_status,
                        reason: reason
                      }
                    },
                    repo: repo
                  )

                {:ok, {:updated, updated, extra_events ++ [ev], worktree_attempts}}
            end
          end
        end)

      case tx_res do
        {:ok, {:replayed, _receipt}} ->
          {:ok, repo.get!(Run, run_id)}

        {:ok, {:updated, run, events, worktree_attempts}} ->
          cleanup_cancelled_worktrees(repo, run, worktree_attempts, opts)
          Persistence.maybe_broadcast(repo, broadcast?, events)

          if target_status == "cancelled" do
            RunServer.cancel(run_id)
          else
            stop_run_server_unless_self(run_id)
          end

          {:ok, run}

        {:error, err} ->
          {:error, err}
      end
    end)
  end

  def cancel_run_children_in_tx!(repo, run, actor_id, now_utc, now_iso) do
    # Cancel all non-terminal tasks INCLUDING awaiting_integration and blocked
    repo.query!(
      """
      UPDATE tasks
      SET status = 'cancelled',
          active_attempt_id = NULL,
          updated_at = ?1
      WHERE run_id = ?2
        AND status IN ('pending', 'ready', 'claimed', 'running', 'awaiting_approval', 'awaiting_integration', 'blocked')
      """,
      [now_iso, run.id]
    )

    active_attempts =
      TaskAttempt
      |> where(
        [a],
        a.run_id == ^run.id and a.outcome_status in ["in_progress", "needs_reconciliation"]
      )
      |> repo.all()

    for att <- active_attempts do
      repo.query!(
        """
        UPDATE task_attempts
        SET process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'cancelled' ELSE process_status END,
            outcome_status = CASE WHEN superseded_at IS NOT NULL THEN 'superseded' ELSE 'failed' END,
            error_code = COALESCE(error_code, 'run_cancelled'),
            reconciliation_status = CASE WHEN reconciliation_status = 'pending' THEN 'reconciled_clean' ELSE reconciliation_status END,
            finished_at = COALESCE(finished_at, ?1)
        WHERE id = ?2
        """,
        [now_iso, att.id]
      )

      {:ok, _} = Budget.release_attempt_estimate_holds(repo, run.id, att.id, now_utc: now_utc)
    end

    # Release sandbox_slot and git_integration_slot locks held by this run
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
        AND owner_run_id = ?1
      """,
      [run.id]
    )

    repo.query!(
      "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE run_id = ?2",
      [now_iso, run.id]
    )

    inv_events =
      case Approvals.invalidate_for_drift(run.id, :run_cancelled,
             actor: actor_id,
             now_utc: now_utc,
             broadcast: false,
             repo: repo
           ) do
        {:ok, %{events: evs}} -> evs
        _ -> []
      end

    worktree_attempts =
      Enum.filter(active_attempts, &(is_binary(&1.worktree_path) and &1.worktree_path != ""))

    {inv_events, worktree_attempts}
  end

  def cleanup_cancelled_worktrees(_repo, _run, [], _opts), do: :ok

  def cleanup_cancelled_worktrees(repo, run, attempts, opts) do
    project = repo.get(Project, run.project_id)
    mirror_path = project && project.local_mirror_path

    Enum.each(attempts, fn att ->
      try do
        cond do
          is_binary(mirror_path) and mirror_path != "" and is_binary(att.worktree_path) ->
            _ = Worktree.remove(mirror_path, att.worktree_path, Keyword.get(opts, :git_opts, []))

          is_binary(att.worktree_path) ->
            _ = File.rm_rf(att.worktree_path)

          true ->
            :ok
        end

        _ =
          Reconciler.reconcile_crashed_attempt(att.id,
            repo: repo,
            dynamic_repo: Keyword.get(opts, :dynamic_repo)
          )
      rescue
        _ -> :ok
      end
    end)

    :ok
  end

  def stop_run_server_unless_self(run_id) do
    case RunServer.whereis(run_id) do
      pid when is_pid(pid) and pid != self() ->
        if Process.whereis(RunSupervisor) != nil do
          _ = RunSupervisor.stop_run(run_id)
        end

        :ok

      _ ->
        :ok
    end
  end
end
