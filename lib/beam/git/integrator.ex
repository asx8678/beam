defmodule Beam.Git.Integrator do
  @moduledoc """
  Single global Git integration serializer (`GenServer`) implementing the
  7-step check-before-CAS-promotion pipeline (`IMPLEMENTATION_PLAN.md` §5.3, M7):

  1. Acquire `'git_integration_slot'` in `resource_locks` (strict lock ordering:
     ALWAYS `'git_integration_slot'` BEFORE `'sandbox_slot'`).
  2. Validate worktree changes via `Beam.Git.Worktree.validate_changes/4`
     (reserved paths, symlink escapes, `.git` tampering) plus verbatim frozen
     reproducer tamper check. Out-of-bounds or tampered edits abort cleanly
     without touching `refs/beam/runs/<run_id>`.
  3. Commit verified changes and, if `refs/beam/runs/<run_id>` advanced
     concurrently, cherry-pick cleanly onto the current run head (on conflict:
     abort cleanly with `error_code = 'needs_rebase'`).
  4. Pin candidate ref `refs/beam/candidates/<run_id>/...` -> `candidate_commit_sha`.
  5. Invoke `Beam.Verification.Runner.verify_candidate_commit/3` BEFORE
     promotion; if required checks or frozen reproducer fail, abort cleanly
     without advancing `refs/beam/runs/<run_id>`.
  6. Promote `refs/beam/runs/<run_id>` via guarded CAS
     `Beam.Git.Worktree.update_ref_cas/5`.
  7. Atomically in ONE `BEGIN IMMEDIATE` transaction: complete task & attempt,
     clear `task_write_reservations.is_active = 0`, release
     `'git_integration_slot'`, invoke
     `Beam.Budget.on_candidate_commit_changed/3` (preserving the just-verified
     candidate evidence IDs), emit `attempt_integrated`, and remove worktree
     cleanly post-commit.
  """

  use GenServer

  import Ecto.Query

  alias Beam.{Budget, Events, Redactor, Repo}
  alias Beam.Git.{CLI, Mirror, Worktree}

  alias Beam.Schemas.{
    ArtifactRecord,
    Project,
    Run,
    Task,
    TaskAttempt,
    TaskWriteReservation,
    Validations
  }

  alias Beam.Verification.Runner, as: VerificationRunner

  @default_call_timeout_ms 180_000
  @default_lease_ttl_sec 300
  @diff_retention_days 30
  @max_diff_bytes 262_144

  defstruct total_integrations: 0,
            last_attempt_id: nil

  # ---------------------------------------------------------------------------
  # Client API
  # ---------------------------------------------------------------------------

  @doc """
  Starts the singleton `Beam.Git.Integrator` GenServer.
  Pass `name: nil` for isolated test instances.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {gen_opts, init_opts} =
      case Keyword.fetch(opts, :name) do
        {:ok, nil} -> {[], Keyword.delete(opts, :name)}
        {:ok, name} -> {[name: name], Keyword.delete(opts, :name)}
        :error -> {[name: __MODULE__], opts}
      end

    GenServer.start_link(__MODULE__, init_opts, gen_opts)
  end

  @doc """
  Serializes and executes the full 7-step check-before-CAS-promotion Git
  integration pipeline for an `edit` `attempt_id`.
  """
  @spec integrate_attempt(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def integrate_attempt(attempt_id, opts \\ []) when is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)
    server = Keyword.get(opts, :server, __MODULE__)
    call_timeout = Keyword.get(opts, :call_timeout_ms, @default_call_timeout_ms)

    # Capture caller's dynamic repo (e.g. DataCase.with_wal_db) so the GenServer
    # process executes queries against the exact same SQLite pool.
    opts =
      if Keyword.has_key?(opts, :dynamic_repo) do
        opts
      else
        Keyword.put(opts, :dynamic_repo, capture_dynamic_repo(repo))
      end

    cond do
      server == :inline ->
        do_integrate_attempt(attempt_id, opts)

      is_pid(server) ->
        GenServer.call(server, {:integrate_attempt, attempt_id, opts}, call_timeout)

      is_atom(server) ->
        if Process.whereis(server) do
          GenServer.call(server, {:integrate_attempt, attempt_id, opts}, call_timeout)
        else
          do_integrate_attempt(attempt_id, opts)
        end

      true ->
        GenServer.call(server, {:integrate_attempt, attempt_id, opts}, call_timeout)
    end
  end

  @doc """
  Returns live serializer telemetry.
  """
  @spec status(GenServer.server()) :: map()
  def status(server \\ __MODULE__) do
    GenServer.call(server, :status)
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  @impl GenServer
  def init(_opts) do
    {:ok, %__MODULE__{}}
  end

  @impl GenServer
  def handle_call(:status, _from, state) do
    {:reply,
     %{
       total_integrations: state.total_integrations,
       last_attempt_id: state.last_attempt_id
     }, state}
  end

  def handle_call({:integrate_attempt, attempt_id, opts}, _from, state) do
    repo = Keyword.get(opts, :repo, Repo)

    reply =
      with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
        do_integrate_attempt(attempt_id, opts)
      end)

    next_state = %{
      state
      | total_integrations: state.total_integrations + 1,
        last_attempt_id: attempt_id
    }

    {:reply, reply, next_state}
  end

  # ---------------------------------------------------------------------------
  # 7-Step Check-Before-CAS-Promotion Pipeline
  # ---------------------------------------------------------------------------

  defp do_integrate_attempt(attempt_id, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    cli_opts = Keyword.take(opts, [:git_bin, :timeout_ms, :env])

    with {:ok, attempt, task, run, project} <- load_attempt_context(repo, attempt_id),
         :ok <- validate_integratable(attempt, task, run) do
      slot_token = "git_int_#{Validations.uuid7()}"

      # Step 1: Acquire 'git_integration_slot' FIRST (strict ordering before 'sandbox_slot')
      case acquire_git_integration_slot(repo, run.id, task.id, attempt.id, slot_token, now_utc) do
        {:error, reason} ->
          {:error, reason}

        :ok ->
          try do
            run_pipeline_steps_2_to_7(
              repo,
              attempt,
              task,
              run,
              project,
              slot_token,
              now_utc,
              cli_opts,
              opts,
              broadcast?
            )
          after
            release_git_integration_slot_by_token(repo, slot_token)
          end
      end
    end
  end

  defp run_pipeline_steps_2_to_7(
         repo,
         attempt,
         task,
         run,
         project,
         slot_token,
         now_utc,
         cli_opts,
         opts,
         broadcast?
       ) do
    mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
    run_ref = run.run_branch || "refs/beam/runs/#{run.id}"
    reserved_paths = load_reserved_paths(repo, task.id)

    cond do
      not is_binary(mirror_path) or not File.exists?(Path.join(mirror_path, "HEAD")) ->
        abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "missing_local_mirror",
          "Project bare mirror is missing at #{inspect(mirror_path)}",
          "integration_failed",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, :missing_local_mirror}

      reserved_paths == [] ->
        abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "empty_write_reservations",
          "Edit task has no active write reservations",
          "path_reservation_violation",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:error, :empty_write_reservations}

      true ->
        with {:ok, expected_run_head_sha} <- resolve_run_head_sha(mirror_path, run_ref, run, cli_opts),
             # Step 2: Validate worktree changes (write reservations, symlink escapes, .git tampering, reproducer tamper)
             :ok <-
               step_2_validate_worktree(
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
               ),
             # Steps 3 & 4: Commit verified changes, rebase/cherry-pick onto current run head if needed, pin candidate_commit_sha
             {:ok, candidate_commit_sha} <-
               step_3_and_4_commit_and_pin_candidate(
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
               ),
             # Step 5: Verify candidate commit BEFORE CAS promotion (strict lock ordering: git_integration_slot -> sandbox_slot)
             {:ok, evidence_ids} <-
               step_5_verify_candidate(
                 repo,
                 attempt,
                 task,
                 run,
                 candidate_commit_sha,
                 mirror_path,
                 slot_token,
                 now_utc,
                 cli_opts,
                 opts,
                 broadcast?
               ),
             # Step 6: Guarded CAS ref update on refs/beam/runs/<run_id>
             :ok <-
               step_6_promote_ref_cas(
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
          # Step 7: Atomic finalization in BEGIN IMMEDIATE + Budget.on_candidate_commit_changed + worktree removal
          step_7_finalize_promotion(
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
          )
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Step 2: Worktree Validation & Reproducer Tamper Guard
  # ---------------------------------------------------------------------------

  defp step_2_validate_worktree(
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
    case Worktree.validate_changes(attempt.worktree_path, attempt.base_commit_sha, reserved_paths, cli_opts) do
      {:ok, %{changed_paths: changed_paths}} ->
        if changed_paths == [] do
          abort_integration(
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
              abort_integration(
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

      {:error, {:path_reservation_violation, details}} ->
        diff_summary = Map.get(details, :diff_summary, "")
        diff_art_file = persist_diff_file!(run.id, attempt.id, diff_summary, opts)

        abort_integration(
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
        abort_integration(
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

  defp step_3_and_4_commit_and_pin_candidate(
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
          message: Keyword.get(opts, :commit_message, "Apply verified edit for #{task.logical_key}")
        ]

    case Worktree.commit_verified_changes(attempt.worktree_path, attempt.base_commit_sha, reserved_paths, commit_opts) do
      {:ok, task_commit_sha} ->
        candidate_result =
          if expected_run_head_sha == attempt.base_commit_sha do
            {:ok, task_commit_sha}
          else
            cherry_pick_onto_run_head(
              mirror_path,
              expected_run_head_sha,
              task_commit_sha,
              reserved_paths,
              run,
              project,
              repo,
              cli_opts,
              opts
            )
          end

        case candidate_result do
          {:ok, candidate_commit_sha} ->
            candidate_ref =
              "refs/beam/candidates/#{run.id}/#{attempt.attempt_number}_#{System.unique_integer([:positive, :monotonic])}"

            run_opts = Keyword.merge(cli_opts, bare: true, read_only: false)

            case CLI.run_in_repo(mirror_path, ["update-ref", candidate_ref, candidate_commit_sha], run_opts) do
              {:ok, _} ->
                {:ok, candidate_commit_sha}

              {:error, reason} ->
                abort_integration(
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
            abort_integration(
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
            abort_integration(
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
            abort_integration(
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
        abort_integration(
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

  defp cherry_pick_onto_run_head(
         mirror_path,
         expected_run_head_sha,
         task_commit_sha,
         reserved_paths,
         run,
         project,
         repo,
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
        case CLI.run_in_repo(integration_wt, ["cherry-pick", task_commit_sha], wt_rw) do
          {:ok, _} ->
            with {:ok, _} <-
                   Worktree.validate_changes(integration_wt, expected_run_head_sha, reserved_paths, cli_opts),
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
                 {:ok, head_out} <-
                   CLI.run_in_repo(integration_wt, ["rev-parse", "--verify", "HEAD^{commit}"],
                     Keyword.merge(cli_opts, bare: false, read_only: true)
                   ) do
              {:ok, String.trim(head_out)}
            end

          {:error, _conflict_err} ->
            _ = CLI.run_in_repo(integration_wt, ["cherry-pick", "--abort"], wt_rw)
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

  defp step_5_verify_candidate(
         repo,
         attempt,
         task,
         run,
         candidate_commit_sha,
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

    case VerificationRunner.verify_candidate_commit(run.id, candidate_commit_sha, verify_opts) do
      {:ok, %{passed?: true, evidence_ids: evidence_ids}} ->
        {:ok, evidence_ids}

      {:ok, %{passed?: false, evidence_ids: evidence_ids}} ->
        abort_integration(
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

        {:error, {:verification_failed, %{candidate_commit_sha: candidate_commit_sha, evidence_ids: evidence_ids}}}

      {:approval_needed, decision} ->
        # Pause without advancing run branch; keep worktree removed cleanly or pause
        abort_integration(
          repo,
          run,
          task,
          attempt,
          slot_token,
          "verification_approval_required",
          "Candidate verification requires operator approval before promotion",
          "integration_approval_required",
          nil,
          mirror_path,
          now_utc,
          cli_opts,
          broadcast?
        )

        {:approval_needed, decision}

      {:error, :reproducer_tampered} ->
        abort_integration(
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
        abort_integration(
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

  # ---------------------------------------------------------------------------
  # Step 6: Guarded CAS Ref Promotion
  # ---------------------------------------------------------------------------

  defp step_6_promote_ref_cas(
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
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          "UPDATE task_attempts SET result_commit_sha = ?1 WHERE id = ?2",
          [candidate_commit_sha, attempt.id]
        )

        {:ok, :stamped}
      end)

    case Worktree.update_ref_cas(mirror_path, run_ref, candidate_commit_sha, expected_run_head_sha, cli_opts) do
      {:ok, _} ->
        :ok

      {:error, {:cas_mismatch, info}} ->
        abort_integration(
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
        abort_integration(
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

  defp step_7_finalize_promotion(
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
    on_candidate_changed = Keyword.get(opts, :on_candidate_commit_changed_fn, &Budget.on_candidate_commit_changed/3)

    tx_res =
      run_in_immediate_tx(repo, fn ->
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

        release_git_slot_in_tx!(repo, slot_token)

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

  # ---------------------------------------------------------------------------
  # Clean Abort & Lock Management Helpers
  # ---------------------------------------------------------------------------

  defp abort_integration(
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
                retention_expires_at: DateTime.add(now_utc, @diff_retention_days * 86_400, :second),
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

  defp acquire_git_integration_slot(repo, run_id, task_id, attempt_id, token, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)
    lease_exp_iso = now_utc |> DateTime.add(@default_lease_ttl_sec, :second) |> Validations.iso8601_usec()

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

  defp release_git_slot_in_tx!(repo, token) do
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

  defp release_git_integration_slot_by_token(repo, token) do
    _ =
      run_in_immediate_tx(repo, fn ->
        release_git_slot_in_tx!(repo, token)
        {:ok, :released}
      end)

    :ok
  rescue
    _ -> :ok
  end

  defp load_attempt_context(repo, attempt_id) do
    with %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Task{} = task <- repo.get(Task, attempt.task_id),
         %Run{} = run <- repo.get(Run, attempt.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      {:ok, attempt, task, run, project}
    else
      nil -> {:error, :attempt_not_found}
    end
  end

  defp validate_integratable(attempt, task, run) do
    cond do
      run.read_only_mode == true ->
        {:error, :read_only_review_run}

      task.kind != "edit" ->
        {:error, :not_an_edit_task}

      not is_nil(attempt.superseded_at) or attempt.outcome_status in ["superseded", "late_ignored"] ->
        {:error, :attempt_superseded}

      not is_nil(task.active_attempt_id) and task.active_attempt_id != attempt.id ->
        {:error, :attempt_superseded}

      not is_binary(attempt.worktree_path) or not File.dir?(attempt.worktree_path) ->
        {:error, :worktree_not_found}

      true ->
        :ok
    end
  end

  defp load_reserved_paths(repo, task_id) do
    TaskWriteReservation
    |> where([r], r.task_id == ^task_id)
    |> select([r], r.path_norm)
    |> order_by([r], asc: r.path_norm)
    |> repo.all()
  end

  defp resolve_run_head_sha(mirror_path, run_ref, run, cli_opts) do
    case Mirror.pin_commit(mirror_path, run_ref, cli_opts) do
      {:ok, sha} ->
        {:ok, sha}

      {:error, _} ->
        # Initialize run branch at base_commit_sha if not yet created in mirror
        with {:ok, _ref} <- Mirror.init_run_branch(mirror_path, run.id, run.base_commit_sha, cli_opts) do
          {:ok, run.base_commit_sha}
        end
    end
  end

  defp persist_diff_file!(run_id, attempt_id, content, opts) do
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

  defp run_in_immediate_tx(repo, fun) do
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

  defp capture_dynamic_repo(repo) do
    if function_exported?(repo, :get_dynamic_repo, 0) do
      case repo.get_dynamic_repo() do
        pid when is_pid(pid) -> pid
        _ -> nil
      end
    else
      nil
    end
  end

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end
end
