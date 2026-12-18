defmodule Beam.Git.Integrator.CherryPick do
  @moduledoc false
  alias Beam.Git.Integrator.Rollback
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Git.CLI
  alias Beam.Git.Worktree
  alias Beam.Schemas.Validations
  alias Beam.Verification.Runner, as: VerificationRunner
  @default_sandbox_slot_max_wait_ms 5_000
  @default_sandbox_slot_retry_delay_ms 50
  @max_sandbox_slot_retry_delay_ms 250

  def cherry_pick_onto_run_head(
        mirror_path,
        expected_run_head_sha,
        task_commit_sha,
        reserved_paths,
        run,
        project,
        repo,
        commit_opts,
        cli_opts,
        opts
      ) do
    integration_wt =
      Path.join(
        System.tmp_dir!(),
        "beam_int_wt_#{System.unique_integer([:positive, :monotonic])}"
      )

    bare_rw = Keyword.merge(cli_opts, bare: true, read_only: false)

    wt_rw =
      cli_opts
      |> Keyword.merge(
        bare: false,
        read_only: false,
        env: [
          {"GIT_AUTHOR_NAME", "Beam Worker"},
          {"GIT_AUTHOR_EMAIL", "worker@beam.local"},
          {"GIT_COMMITTER_NAME", "Beam Integrator"},
          {"GIT_COMMITTER_EMAIL", "integrator@beam.local"}
        ]
      )

    with {:ok, _} <-
           CLI.run_in_repo(
             mirror_path,
             ["worktree", "add", "--detach", integration_wt, expected_run_head_sha],
             bare_rw
           ) do
      try do
        # Cherry-pick with --no-commit so HEAD remains expected_run_head_sha while
        # Worktree.validate_changes/4 and reproducer integrity run BEFORE committing!
        case CLI.run_in_repo(
               integration_wt,
               ["cherry-pick", "--no-commit", task_commit_sha],
               wt_rw
             ) do
          {:ok, _} ->
            with {:ok, _} <-
                   Worktree.validate_changes(
                     integration_wt,
                     expected_run_head_sha,
                     reserved_paths,
                     cli_opts
                   ),
                 :ok <-
                   VerificationRunner.verify_reproducer_integrity(
                     run,
                     project,
                     expected_run_head_sha,
                     opts
                     |> Keyword.put(:repo, repo)
                     |> Keyword.put(:mirror_path, mirror_path)
                     |> Keyword.put(:worktree_path, integration_wt)
                   ),
                 {:ok, rebased_sha} <-
                   Worktree.commit_verified_changes(
                     integration_wt,
                     expected_run_head_sha,
                     reserved_paths,
                     commit_opts
                   ) do
              {:ok, rebased_sha}
            end

          {:error, _conflict_err} ->
            _ = CLI.run_in_repo(integration_wt, ["reset", "--merge"], wt_rw)
            {:error, :needs_rebase}
        end
      after
        _ = Worktree.remove(mirror_path, integration_wt, cli_opts)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Step 5: Check-Before-Promotion Candidate Verification
  # ---------------------------------------------------------------------------

  def step_5_verify_candidate(
        repo,
        attempt,
        task,
        run,
        candidate_commit_sha,
        candidate_ref,
        mirror_path,
        slot_token,
        now_utc,
        cli_opts,
        opts,
        broadcast?
      ) do
    verify_opts =
      opts
      |> Keyword.take([
        :repo,
        :runner,
        :runner_opts,
        :runner_capabilities,
        :sandbox_manager,
        :connector_opts,
        :external_resource,
        :check_names,
        :reproducer_check_name,
        :reproducer_path,
        :artifacts_dir,
        :now_utc,
        :broadcast,
        :timeout_ms
      ])
      |> Keyword.merge(
        repo: repo,
        task_id: task.id,
        attempt_id: attempt.id,
        mirror_path: mirror_path
      )

    verify_res =
      Beam.Git.Integrator.Promotion.with_periodic_lease_renewal(
        repo,
        attempt.id,
        slot_token,
        opts,
        fn ->
          verify_candidate_with_slot_retry(
            repo,
            run.id,
            attempt.id,
            candidate_commit_sha,
            slot_token,
            verify_opts,
            opts
          )
        end
      )

    case verify_res do
      {:ok, %{passed?: true, evidence_ids: evidence_ids}} ->
        {:ok, evidence_ids}

      {:ok, %{passed?: false, evidence_ids: evidence_ids}} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "candidate_verification_failed",
          "Required verification checks failed on candidate #{String.slice(candidate_commit_sha, 0, 7)}; run branch not advanced",
          "integration_verification_failed",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?,
          %{candidate_commit_sha: candidate_commit_sha, evidence_ids: evidence_ids}
        )

        {:error,
         {:verification_failed,
          %{candidate_commit_sha: candidate_commit_sha, evidence_ids: evidence_ids}}}

      {:approval_needed, decision} ->
        # Pause cleanly in awaiting_approval preserving candidate ref & worktree (NEVER destructively abort!)
        _ =
          restore_worktree_head_to_base(attempt.worktree_path, attempt.base_commit_sha, cli_opts)

        pause_for_approval(
          repo,
          run,
          task,
          attempt,
          slot_token,
          candidate_commit_sha,
          candidate_ref,
          decision,
          now_utc,
          broadcast?
        )

        {:approval_needed, decision}

      {:error, {:lock_unavailable, "sandbox_slot"}} = lock_err ->
        # Non-destructive: preserve worktree & candidate ref so integration can retry cleanly without losing valid edits!
        _ =
          restore_worktree_head_to_base(attempt.worktree_path, attempt.base_commit_sha, cli_opts)

        lock_err

      {:error, :reproducer_tampered} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "reproducer_tampered",
          "Frozen reproducer was tampered on candidate #{String.slice(candidate_commit_sha, 0, 7)}; run branch not advanced",
          "reproducer_tampered",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, :reproducer_tampered}

      {:error, reason} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "candidate_verification_error",
          Redactor.redact(inspect(reason)),
          "integration_verification_failed",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, reason}
    end
  end

  defp verify_candidate_with_slot_retry(
         repo,
         run_id,
         attempt_id,
         candidate_commit_sha,
         slot_token,
         verify_opts,
         opts
       ) do
    max_wait_ms =
      max(0, Keyword.get(opts, :sandbox_slot_max_wait_ms, @default_sandbox_slot_max_wait_ms))

    initial_delay =
      max(
        1,
        Keyword.get(opts, :sandbox_slot_retry_delay_ms, @default_sandbox_slot_retry_delay_ms)
      )

    deadline_ms = System.monotonic_time(:millisecond) + max_wait_ms

    do_verify_candidate_with_slot_retry(
      repo,
      run_id,
      attempt_id,
      candidate_commit_sha,
      slot_token,
      verify_opts,
      opts,
      deadline_ms,
      initial_delay
    )
  end

  defp do_verify_candidate_with_slot_retry(
         repo,
         run_id,
         attempt_id,
         candidate_commit_sha,
         slot_token,
         verify_opts,
         opts,
         deadline_ms,
         delay_ms
       ) do
    case VerificationRunner.verify_candidate_commit(run_id, candidate_commit_sha, verify_opts) do
      {:error, {:lock_unavailable, "sandbox_slot"}} = err ->
        remaining = deadline_ms - System.monotonic_time(:millisecond)

        if remaining > 0 do
          _ =
            Beam.Git.Integrator.Promotion.renew_integration_lease(
              repo,
              attempt_id,
              slot_token,
              opts
            )

          sleep_ms = min(delay_ms, remaining)
          Process.sleep(sleep_ms)
          next_delay = min(delay_ms * 2, @max_sandbox_slot_retry_delay_ms)

          do_verify_candidate_with_slot_retry(
            repo,
            run_id,
            attempt_id,
            candidate_commit_sha,
            slot_token,
            verify_opts,
            opts,
            deadline_ms,
            next_delay
          )
        else
          err
        end

      other ->
        other
    end
  end

  defp pause_for_approval(
         repo,
         run,
         task,
         attempt,
         slot_token,
         candidate_commit_sha,
         candidate_ref,
         decision,
         now_utc,
         broadcast?
       ) do
    now_iso = Validations.iso8601_usec(now_utc)
    decision_id = if is_map(decision), do: Map.get(decision, :id), else: nil

    tx_res =
      Rollback.run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE tasks
          SET status = 'awaiting_approval',
              updated_at = ?1
          WHERE id = ?2
          """,
          [now_iso, task.id]
        )

        repo.query!(
          """
          UPDATE task_attempts
          SET outcome_status = 'awaiting_approval',
              result_commit_sha = ?1,
              heartbeat_at = ?2
          WHERE id = ?3
          """,
          [candidate_commit_sha, now_iso, attempt.id]
        )

        Rollback.release_git_slot_in_tx!(repo, slot_token)

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: "integration_approval_required",
              entity_type: "task_attempt",
              entity_id: attempt.id,
              actor: "git_integrator",
              occurred_at: now_utc,
              payload: %{
                task_id: task.id,
                attempt_id: attempt.id,
                candidate_commit_sha: candidate_commit_sha,
                candidate_ref: candidate_ref,
                decision_id: decision_id,
                worktree_preserved: true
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

  def verify_worktree_head_matches_base(worktree_path, expected_base_sha, cli_opts) do
    run_opts = Keyword.merge(cli_opts, bare: false, read_only: true)

    case CLI.run_in_repo(worktree_path, ["rev-parse", "--verify", "HEAD^{commit}"], run_opts) do
      {:ok, out} ->
        actual_sha = String.trim(out)

        if actual_sha == expected_base_sha do
          :ok
        else
          {:error,
           {:head_commit_mismatch,
            %{
              expected_base_sha: expected_base_sha,
              actual_head_sha: actual_sha
            }}}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp restore_worktree_head_to_base(worktree_path, base_commit_sha, cli_opts)
       when is_binary(worktree_path) and is_binary(base_commit_sha) do
    if File.dir?(worktree_path) do
      run_opts = Keyword.merge(cli_opts, bare: false, read_only: false)
      _ = CLI.run_in_repo(worktree_path, ["reset", "--mixed", base_commit_sha], run_opts)
    end

    :ok
  end

  defp restore_worktree_head_to_base(_, _, _), do: :ok
end
