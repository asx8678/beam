defmodule Beam.Git.Integrator.Pipeline do
  @moduledoc false
  alias Beam.Git.Integrator.Candidate
  alias Beam.Git.Integrator.CherryPick
  alias Beam.Git.Integrator.Rollback
  alias Beam.Repo
  alias Beam.Schemas.Validations
  @default_call_timeout_ms 180_000

  def start_link(opts \\ []) do
    {gen_opts, init_opts} =
      case Keyword.fetch(opts, :name) do
        {:ok, nil} -> {[], Keyword.delete(opts, :name)}
        {:ok, name} -> {[name: name], Keyword.delete(opts, :name)}
        :error -> {[name: Beam.Git.Integrator], opts}
      end

    GenServer.start_link(Beam.Git.Integrator, init_opts, gen_opts)
  end

  def integrate_attempt(attempt_id, opts \\ []) when is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)
    server = Keyword.get(opts, :server, Beam.Git.Integrator)
    call_timeout = Keyword.get(opts, :call_timeout_ms, @default_call_timeout_ms)

    # Capture caller's dynamic repo (e.g. DataCase.with_wal_db) so the GenServer
    # process executes queries against the exact same SQLite pool.
    opts =
      if Keyword.has_key?(opts, :dynamic_repo) do
        opts
      else
        Keyword.put(opts, :dynamic_repo, Rollback.capture_dynamic_repo(repo))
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

  def status(server \\ Beam.Git.Integrator) do
    GenServer.call(server, :status)
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  def init(_opts) do
    {:ok, %Beam.Git.Integrator{}}
  end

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
      Rollback.with_optional_dynamic_repo(
        repo,
        Keyword.get(opts, :dynamic_repo),
        fn ->
          do_integrate_attempt(attempt_id, opts)
        end
      )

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

    with {:ok, attempt, task, run, project} <-
           Rollback.load_attempt_context(repo, attempt_id),
         :ok <- Rollback.validate_integratable(attempt, task, run) do
      slot_token = "git_int_#{Validations.uuid7()}"

      # Step 1: Acquire 'git_integration_slot' FIRST (strict ordering before 'sandbox_slot')
      case Rollback.acquire_git_integration_slot(
             repo,
             run.id,
             task.id,
             attempt.id,
             slot_token,
             now_utc
           ) do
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
            Rollback.release_git_integration_slot_by_token(repo, slot_token)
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
    reserved_paths = Rollback.load_reserved_paths(repo, task.id)

    cond do
      not is_binary(mirror_path) or not File.exists?(Path.join(mirror_path, "HEAD")) ->
        Rollback.abort_integration(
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
        Rollback.abort_integration(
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
        with {:ok, expected_run_head_sha} <-
               Rollback.resolve_run_head_sha(
                 mirror_path,
                 run_ref,
                 run,
                 cli_opts
               ),
             # Step 2: Validate worktree changes (write reservations, symlink escapes, .git tampering, reproducer tamper)
             :ok <-
               Candidate.step_2_validate_worktree(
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
             {:ok, candidate_commit_sha, candidate_ref} <-
               (
                 _ =
                   Beam.Git.Integrator.Promotion.renew_integration_lease(
                     repo,
                     attempt.id,
                     slot_token,
                     opts
                   )

                 Candidate.step_3_and_4_commit_and_pin_candidate(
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
                 )
               ),
             # Step 5: Verify candidate commit BEFORE CAS promotion (strict lock ordering: git_integration_slot -> sandbox_slot)
             {:ok, evidence_ids} <-
               (
                 _ =
                   Beam.Git.Integrator.Promotion.renew_integration_lease(
                     repo,
                     attempt.id,
                     slot_token,
                     opts
                   )

                 CherryPick.step_5_verify_candidate(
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
                 )
               ),
             # Step 6: Guarded CAS ref update on refs/beam/runs/<run_id>
             :ok <-
               (
                 _ =
                   Beam.Git.Integrator.Promotion.renew_integration_lease(
                     repo,
                     attempt.id,
                     slot_token,
                     opts
                   )

                 Beam.Git.Integrator.Promotion.step_6_promote_ref_cas(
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
                 )
               ) do
          # Step 7: Atomic finalization in BEGIN IMMEDIATE + Budget.on_candidate_commit_changed + worktree removal
          Beam.Git.Integrator.Promotion.step_7_finalize_promotion(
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
end
