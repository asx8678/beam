defmodule Beam.Git.Integrator.Promotion do
  @moduledoc false
  alias Beam.Git.Integrator.Rollback
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Scheduler
  alias Beam.Git.Worktree
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @default_lease_ttl_sec 300
  @default_lease_renew_interval_ms 60_000

  def renew_integration_lease(repo, attempt_id, slot_token, opts) do
    lease_ttl = Keyword.get(opts, :lease_ttl_sec, @default_lease_ttl_sec)
    now_utc = Validations.utc_now_usec()
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    if Code.ensure_loaded?(Scheduler) and function_exported?(Scheduler, :renew_lock_lease, 3) do
      Scheduler.renew_lock_lease(
        "git_integration_slot",
        attempt_id,
        repo: repo,
        dynamic_repo: dynamic_repo,
        owner_token: slot_token,
        lease_ttl_sec: lease_ttl,
        now_utc: now_utc
      )
    else
      now_iso = Validations.iso8601_usec(now_utc)
      lease_exp_iso = now_utc |> DateTime.add(lease_ttl, :second) |> Validations.iso8601_usec()

      _ =
        Rollback.run_in_immediate_tx(repo, fn ->
          repo.query!(
            """
            UPDATE resource_locks
            SET lease_expires_at = ?1
            WHERE lock_name = 'git_integration_slot'
              AND owner_attempt_id = ?2
              AND owner_token = ?3
            """,
            [lease_exp_iso, attempt_id, slot_token]
          )

          repo.query!(
            "UPDATE task_attempts SET heartbeat_at = ?1 WHERE id = ?2",
            [now_iso, attempt_id]
          )

          {:ok, :renewed}
        end)

      :ok
    end
  rescue
    _ -> :ok
  end

  def with_periodic_lease_renewal(repo, attempt_id, slot_token, opts, fun) do
    interval_ms = Keyword.get(opts, :lease_renew_interval_ms, @default_lease_renew_interval_ms)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    spawn_renewer? =
      is_integer(interval_ms) and interval_ms > 0 and
        (Keyword.get(opts, :enable_background_lease_renewal, false) or
           not sandbox_pool?(repo) or is_pid(dynamic_repo))

    if spawn_renewer? do
      renewer =
        spawn(fn ->
          Rollback.with_optional_dynamic_repo(repo, dynamic_repo, fn ->
            lease_renewal_loop(repo, attempt_id, slot_token, opts, interval_ms)
          end)
        end)

      try do
        fun.()
      after
        if Process.alive?(renewer) do
          send(renewer, :stop)
          Process.exit(renewer, :shutdown)
        end
      end
    else
      fun.()
    end
  end

  defp lease_renewal_loop(repo, attempt_id, slot_token, opts, interval_ms) do
    receive do
      :stop -> :ok
    after
      interval_ms ->
        _ = renew_integration_lease(repo, attempt_id, slot_token, opts)
        lease_renewal_loop(repo, attempt_id, slot_token, opts, interval_ms)
    end
  end

  defp sandbox_pool?(repo) do
    function_exported?(repo, :config, 0) and
      Keyword.get(repo.config(), :pool) == Ecto.Adapters.SQL.Sandbox
  end

  # ---------------------------------------------------------------------------
  # Step 6: Guarded CAS Ref Promotion
  # ---------------------------------------------------------------------------

  def step_6_promote_ref_cas(
        repo,
        attempt,
        task,
        run,
        mirror_path,
        run_ref,
        candidate_commit_sha,
        expected_run_head_sha,
        slot_token,
        now_utc,
        cli_opts,
        broadcast?
      ) do
    # Persist candidate_commit_sha on the in-progress attempt BEFORE update-ref so
    # an interrupted-promotion crash between update-ref and Step 7 can be detected
    # and reconciled cleanly by Recovery.Reconciler without re-running the edit.
    _ =
      Rollback.run_in_immediate_tx(repo, fn ->
        repo.query!(
          "UPDATE task_attempts SET result_commit_sha = ?1 WHERE id = ?2",
          [candidate_commit_sha, attempt.id]
        )

        {:ok, :stamped}
      end)

    case Worktree.update_ref_cas(
           mirror_path,
           run_ref,
           candidate_commit_sha,
           expected_run_head_sha,
           cli_opts
         ) do
      {:ok, _} ->
        :ok

      {:error, {:cas_mismatch, info}} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "needs_rebase",
          "CAS ref mismatch on #{run_ref}: expected #{String.slice(expected_run_head_sha, 0, 7)}, actual #{inspect(info[:actual_sha])}",
          "integration_cas_conflict",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?,
          info
        )

        {:error, {:cas_mismatch, info}}

      {:error, reason} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "cas_update_failed",
          Redactor.redact(inspect(reason)),
          "integration_failed",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Step 7: Atomic Finalization + Candidate Commit Change Sweep + Cleanup
  # ---------------------------------------------------------------------------

  def step_7_finalize_promotion(
        repo,
        attempt,
        task,
        run,
        mirror_path,
        run_ref,
        candidate_commit_sha,
        evidence_ids,
        slot_token,
        now_utc,
        cli_opts,
        opts,
        broadcast?
      ) do
    now_iso = Validations.iso8601_usec(now_utc)

    on_candidate_changed =
      Keyword.get(opts, :on_candidate_commit_changed_fn, &Budget.on_candidate_commit_changed/3)

    tx_res =
      Rollback.run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE tasks
          SET status = 'completed',
              active_attempt_id = NULL,
              finding_status = 'accepted_confirmed',
              updated_at = ?1
          WHERE id = ?2
          """,
          [now_iso, task.id]
        )

        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_ok',
              outcome_status = 'completed_valid',
              result_commit_sha = ?1,
              finished_at = ?2
          WHERE id = ?3
          """,
          [candidate_commit_sha, now_iso, attempt.id]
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

        Rollback.release_git_slot_in_tx!(repo, slot_token)

        budget_events =
          case on_candidate_changed.(
                 run.id,
                 candidate_commit_sha,
                 repo: repo,
                 preserve_evidence_ids: evidence_ids,
                 actor: "git_integrator",
                 broadcast: false
               ) do
            {:ok, %{events: evs}} when is_list(evs) -> evs
            {:ok, _} -> []
            :ok -> []
            {:error, reason} -> repo.rollback(reason)
          end

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: "attempt_integrated",
              entity_type: "task_attempt",
              entity_id: attempt.id,
              actor: "git_integrator",
              occurred_at: now_utc,
              payload: %{
                task_id: task.id,
                attempt_id: attempt.id,
                candidate_commit_sha: candidate_commit_sha,
                run_branch: run_ref,
                evidence_ids: evidence_ids
              }
            },
            repo: repo
          )

        {:ok,
         %{
           candidate_commit_sha: candidate_commit_sha,
           run_branch: run_ref,
           evidence_ids: evidence_ids,
           task: repo.get!(Task, task.id),
           attempt: repo.get!(TaskAttempt, attempt.id),
           event: event,
           budget_events: budget_events
         }}
      end)

    case tx_res do
      {:ok, result} ->
        _ = Worktree.remove(mirror_path, attempt.worktree_path, cli_opts)

        if broadcast? do
          Events.broadcast_after_commit((result.budget_events || []) ++ [result.event])
        end

        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
