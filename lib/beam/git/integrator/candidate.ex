defmodule Beam.Git.Integrator.Candidate do
  @moduledoc false
  alias Beam.Git.Integrator.CherryPick
  alias Beam.Git.Integrator.Rollback
  alias Beam.Redactor
  alias Beam.Git.CLI
  alias Beam.Git.Worktree
  alias Beam.Verification.Runner, as: VerificationRunner

  def step_2_validate_worktree(
        repo,
        attempt,
        task,
        run,
        project,
        reserved_paths,
        mirror_path,
        slot_token,
        now_utc,
        cli_opts,
        opts,
        broadcast?
      ) do
    with :ok <-
           CherryPick.verify_worktree_head_matches_base(
             attempt.worktree_path,
             attempt.base_commit_sha,
             cli_opts
           ),
         {:ok, %{changed_paths: changed_paths}} <-
           Worktree.validate_changes(
             attempt.worktree_path,
             attempt.base_commit_sha,
             reserved_paths,
             cli_opts
           ) do
      if changed_paths == [] do
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "no_changes",
          "Edit attempt produced no file changes inside reserved paths",
          "integration_no_changes",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, :no_changes}
      else
        # Explicitly verify frozen reproducer was NOT modified inside the edit worktree
        case VerificationRunner.verify_reproducer_integrity(
               run,
               project,
               attempt.base_commit_sha,
               opts
               |> Keyword.put(:repo, repo)
               |> Keyword.put(:mirror_path, mirror_path)
               |> Keyword.put(:worktree_path, attempt.worktree_path)
             ) do
          :ok ->
            :ok

          {:error, :reproducer_tampered} ->
            Rollback.abort_integration(
              repo,
              run,
              task,
              attempt,
              slot_token,
              "reproducer_tampered",
              "Edit attempt modified or deleted the frozen reproducer file; promotion aborted",
              "reproducer_tampered",
              nil,
              mirror_path,
              now_utc,
              cli_opts,
              broadcast?
            )

            {:error, :reproducer_tampered}
        end
      end
    else
      {:error, {:head_commit_mismatch, info}} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "head_commit_mismatch",
          "Worktree HEAD #{inspect(info[:actual_head_sha])} diverged from attempt base_commit_sha #{inspect(info[:expected_base_sha])}; pre-committed history rejected",
          "path_reservation_violation",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?,
          info
        )

        {:error, {:head_commit_mismatch, info}}

      {:error, {:path_reservation_violation, details}} ->
        diff_summary = Map.get(details, :diff_summary, "")

        diff_art_file =
          Rollback.persist_diff_file!(run.id, attempt.id, diff_summary, opts)

        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "path_reservation_violation",
          "Edit modified paths outside task_write_reservations: #{inspect(details.out_of_bounds ++ details.control_file_violations)}",
          "path_reservation_violation",
          diff_art_file,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?,
          %{
            out_of_bounds: details.out_of_bounds,
            control_file_violations: details.control_file_violations,
            symlink_escapes: details.symlink_escapes,
            reserved_paths: details.reserved_paths
          }
        )

        {:error, {:path_reservation_violation, details}}

      {:error, reason} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "worktree_validation_failed",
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
  # Steps 3 & 4: Commit Verified Changes, Rebase/Cherry-Pick if Advanced, Pin Candidate
  # ---------------------------------------------------------------------------

  def step_3_and_4_commit_and_pin_candidate(
        repo,
        attempt,
        task,
        run,
        project,
        reserved_paths,
        mirror_path,
        expected_run_head_sha,
        slot_token,
        now_utc,
        cli_opts,
        opts,
        broadcast?
      ) do
    commit_opts =
      cli_opts ++
        [
          task_id: task.id,
          attempt_id: attempt.id,
          message:
            Keyword.get(opts, :commit_message, "Apply verified edit for #{task.logical_key}")
        ]

    case CherryPick.verify_worktree_head_matches_base(
           attempt.worktree_path,
           attempt.base_commit_sha,
           cli_opts
         ) do
      {:error, {:head_commit_mismatch, info}} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "head_commit_mismatch",
          "Worktree HEAD #{inspect(info[:actual_head_sha])} diverged from attempt base_commit_sha #{inspect(info[:expected_base_sha])}",
          "path_reservation_violation",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?,
          info
        )

        {:error, {:head_commit_mismatch, info}}

      {:error, reason} ->
        Rollback.abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "commit_failed",
          Redactor.redact(inspect(reason)),
          "integration_failed",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, reason}

      :ok ->
        case Worktree.commit_verified_changes(
               attempt.worktree_path,
               attempt.base_commit_sha,
               reserved_paths,
               commit_opts
             ) do
          {:ok, task_commit_sha} ->
            candidate_result =
              if expected_run_head_sha == attempt.base_commit_sha do
                {:ok, task_commit_sha}
              else
                CherryPick.cherry_pick_onto_run_head(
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
                )
              end

            case candidate_result do
              {:ok, candidate_commit_sha} ->
                candidate_ref =
                  "refs/beam/candidates/#{run.id}/#{attempt.attempt_number}_#{System.unique_integer([:positive, :monotonic])}"

                run_opts = Keyword.merge(cli_opts, bare: true, read_only: false)

                case CLI.run_in_repo(
                       mirror_path,
                       ["update-ref", candidate_ref, candidate_commit_sha],
                       run_opts
                     ) do
                  {:ok, _} ->
                    {:ok, candidate_commit_sha, candidate_ref}

                  {:error, reason} ->
                    Rollback.abort_integration(
                      repo,
                      run,
                      task,
                      attempt,
                      slot_token,
                      "candidate_pin_failed",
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

              {:error, :needs_rebase} ->
                Rollback.abort_integration(
                  repo,
                  run,
                  task,
                  attempt,
                  slot_token,
                  "needs_rebase",
                  "Edit conflicts with current run branch head #{String.slice(expected_run_head_sha, 0, 7)}; rebase required",
                  "integration_needs_rebase",
                  nil,
                  mirror_path,
                  now_utc,
                  cli_opts,
                  broadcast?
                )

                {:error, :needs_rebase}

              {:error, :reproducer_tampered} ->
                Rollback.abort_integration(
                  repo,
                  run,
                  task,
                  attempt,
                  slot_token,
                  "reproducer_tampered",
                  "Frozen reproducer was modified after rebase",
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
                  "rebase_failed",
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

          {:error, reason} ->
            Rollback.abort_integration(
              repo,
              run,
              task,
              attempt,
              slot_token,
              "commit_failed",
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
  end
end
