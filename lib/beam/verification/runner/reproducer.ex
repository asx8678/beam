defmodule Beam.Verification.Runner.Reproducer do
  @moduledoc false
  alias Beam.Verification.Runner.AttemptState
  alias Beam.Verification.Runner.CheckPlans
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.Digests
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.Preparation
  alias Beam.Verification.Runner.ReproducerFiles
  alias Beam.Verification.Runner.SandboxExecution
  alias Beam.Verification.Runner.Slots
  alias Beam.Repo
  alias Beam.Sandbox.Policy
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def run_reproducer(task_id, attempt_id, opts \\ [])
      when is_binary(task_id) and is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        do_run_reproducer(repo, task_id, attempt_id, opts)
      end
    )
  end

  defp do_run_reproducer(repo, task_id, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    case AttemptState.load_task_context(repo, task_id, attempt_id) do
      {:error, reason} ->
        Slots.release_sandbox_slot_for_attempt(repo, attempt_id)
        {:error, reason}

      {:ok, task, attempt, run, project} ->
        with :ok <- AttemptState.ensure_attempt_live(task, attempt),
             {:ok, check_def} <-
               Definitions.resolve_check_definition(
                 project,
                 task.check_name || Keyword.get(opts, :check_name)
               ) do
          commit_sha = run.base_commit_sha
          mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
          input_refs = Persistence.decode_json_list(task.input_refs_json)

          with {:ok, fixtures} <-
                 CheckPlans.extract_and_verify_fixtures(input_refs),
               {:ok, repro_meta} <-
                 Digests.compute_reproducer_snapshot(
                   check_def,
                   commit_sha,
                   mirror_path,
                   fixtures,
                   opts
                 ),
               {:ok, policy_decision, run_result} <-
                 Preparation.execute_sandbox_check(
                   repo,
                   run,
                   project,
                   task,
                   attempt,
                   check_def,
                   commit_sha,
                   mirror_path,
                   input_refs,
                   fixtures,
                   repro_meta.frozen_reproducer_digest,
                   opts
                 ) do
            SandboxExecution.finalize_reproducer_result(
              repo,
              task,
              attempt,
              run,
              project,
              check_def,
              repro_meta,
              policy_decision,
              run_result,
              now_utc,
              opts,
              broadcast?
            )
          else
            {:approval_needed, decision} ->
              Slots.release_sandbox_slot_for_attempt(repo, attempt.id)
              {:approval_needed, decision}

            {:error, reason} = err ->
              Slots.release_sandbox_slot_for_attempt(repo, attempt.id)

              AttemptState.maybe_mark_attempt_failed_on_error(
                repo,
                task,
                attempt,
                reason,
                now_utc,
                broadcast?
              )

              err
          end
        else
          {:error, :attempt_superseded} = err ->
            Slots.release_sandbox_slot_for_attempt(repo, attempt.id)
            err

          {:error, reason} = err ->
            Slots.release_sandbox_slot_for_attempt(repo, attempt.id)

            AttemptState.maybe_mark_attempt_failed_on_error(
              repo,
              task,
              attempt,
              reason,
              now_utc,
              broadcast?
            )

            err
        end
    end
  end

  def verify_reproducer_integrity(run, project, commit_sha, opts \\ [])

  def verify_reproducer_integrity(
        %Run{frozen_reproducer_digest: nil},
        _project,
        _commit_sha,
        _opts
      ),
      do: :ok

  def verify_reproducer_integrity(
        %Run{frozen_reproducer_digest: expected_digest} = run,
        project,
        commit_sha,
        opts
      )
      when is_binary(expected_digest) do
    repo = Keyword.get(opts, :repo, Repo)
    mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path

    baseline_meta =
      ReproducerFiles.load_baseline_reproducer_meta(repo, run.id)

    check_name = baseline_meta[:check_name] || Keyword.get(opts, :reproducer_check_name)

    with true <- is_binary(check_name) and check_name != "",
         {:ok, check_def} <-
           Definitions.resolve_check_definition(project, check_name),
         live_check_digest = Policy.compute_check_digest(check_def),
         {:ok, live_fixture_digests} <-
           Digests.compute_live_fixture_digests(
             repo,
             run,
             baseline_meta,
             opts
           ),
         repro_path =
           Keyword.get(opts, :reproducer_path) ||
             baseline_meta[:reproducer_path] ||
             ReproducerFiles.infer_reproducer_path(check_def),
         expected_content_sha = baseline_meta[:reproducer_content_sha256],
         {:ok, actual_content_sha} <-
           Digests.compute_live_reproducer_content_sha(
             repro_path,
             expected_content_sha,
             baseline_meta,
             commit_sha,
             mirror_path,
             opts
           ) do
      if is_binary(expected_content_sha) and actual_content_sha != expected_content_sha do
        {:error, :reproducer_tampered}
      else
        recomputed =
          Beam.Verification.Runner.Candidate.compute_frozen_reproducer_digest(%{
            check_digest: live_check_digest,
            command: check_def["command"] || check_def[:command],
            reproducer_path: repro_path,
            reproducer_content_sha256: actual_content_sha,
            fixture_digests: live_fixture_digests
          })

        if recomputed == expected_digest do
          :ok
        else
          {:error, :reproducer_tampered}
        end
      end
    else
      _ ->
        {:error, :reproducer_tampered}
    end
  end
end
