defmodule Beam.Verification.Runner.Candidate do
  @moduledoc false
  alias Beam.Verification.Runner.AttemptState
  alias Beam.Verification.Runner.CheckPlans
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.Digests
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.Preparation
  alias Beam.Verification.Runner.Reproducer
  alias Beam.Verification.Runner.ReproducerFiles
  alias Beam.Verification.Runner.Slots
  alias Beam.Verification.Runner.TamperDetection
  alias Beam.Verification.Runner.VerificationResult
  alias Beam.Repo
  alias Beam.Sandbox.Policy
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def run_verification(task_id, attempt_id, opts \\ [])
      when is_binary(task_id) and is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        do_run_verification(repo, task_id, attempt_id, opts)
      end
    )
  end

  defp do_run_verification(repo, task_id, attempt_id, opts) do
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
          candidate_sha =
            Keyword.get(opts, :candidate_sha) || run.candidate_commit_sha || run.head_commit_sha

          mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
          input_refs = Persistence.decode_json_list(task.input_refs_json)

          baseline_meta =
            if is_binary(run.frozen_reproducer_digest),
              do:
                ReproducerFiles.load_baseline_reproducer_meta(
                  repo,
                  run.id
                ),
              else: %{}

          is_reproducer_check? =
            Digests.matches_frozen_reproducer_check?(
              run,
              baseline_meta,
              check_def
            )

          stamped_frozen_digest =
            if is_reproducer_check?, do: run.frozen_reproducer_digest, else: nil

          with {:ok, fixtures} <-
                 CheckPlans.extract_and_verify_fixtures(input_refs),
               :ok <-
                 Digests.maybe_verify_frozen_reproducer(
                   repo,
                   run,
                   project,
                   check_def,
                   candidate_sha,
                   mirror_path,
                   if(is_reproducer_check?, do: fixtures, else: nil),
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
                   candidate_sha,
                   mirror_path,
                   input_refs,
                   fixtures,
                   stamped_frozen_digest,
                   opts
                 ) do
            VerificationResult.finalize_verification_result(
              repo,
              task,
              attempt,
              run,
              project,
              check_def,
              candidate_sha,
              stamped_frozen_digest,
              is_reproducer_check?,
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

            {:error, :reproducer_tampered} = err ->
              Slots.release_sandbox_slot_for_attempt(repo, attempt.id)

              TamperDetection.record_reproducer_tampered!(
                repo,
                run.id,
                task,
                attempt,
                candidate_sha,
                now_utc,
                broadcast?
              )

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

  def verify_candidate_commit(run_id, candidate_sha, opts \\ [])
      when is_binary(run_id) and is_binary(candidate_sha) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    cond do
      not Policy.valid_commit_sha?(candidate_sha) ->
        {:error, {:invalid_commit_sha, candidate_sha}}

      true ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            project = repo.get!(Project, run.project_id)
            mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path

            with {:ok, anchor_task, anchor_attempt} <-
                   CheckPlans.resolve_verification_anchor(
                     repo,
                     run.id,
                     opts
                   ),
                 :ok <-
                   Reproducer.verify_reproducer_integrity(
                     run,
                     project,
                     candidate_sha,
                     Keyword.put(opts, :repo, repo)
                   ),
                 {:ok, check_plans} <-
                   CheckPlans.resolve_candidate_check_plans(
                     repo,
                     run,
                     project,
                     anchor_task,
                     opts
                   ) do
              Preparation.run_candidate_checks_with_slot(
                repo,
                run,
                project,
                anchor_task,
                anchor_attempt,
                candidate_sha,
                mirror_path,
                check_plans,
                now_utc,
                opts,
                broadcast?
              )
            else
              {:error, :reproducer_tampered} = err ->
                TamperDetection.record_reproducer_tampered!(
                  repo,
                  run.id,
                  nil,
                  nil,
                  candidate_sha,
                  now_utc,
                  broadcast?
                )

                err

              other ->
                other
            end
        end
    end
  end

  def evidence_applicability(evidence_item, project, opts \\ [])
      when is_map(evidence_item) and is_map(project) do
    run = Keyword.get(opts, :run)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    stored_status =
      Persistence.fetch_str(evidence_item, :applicability_status) ||
        "valid"

    ev_kind = Persistence.fetch_str(evidence_item, :evidence_kind)
    ev_commit = Persistence.fetch_str(evidence_item, :commit_sha)

    ev_inputs_digest =
      Persistence.fetch_str(evidence_item, :inputs_digest)

    ev_check_digest = Persistence.fetch_str(evidence_item, :check_digest)

    ev_repro_digest =
      Persistence.fetch_str(evidence_item, :frozen_reproducer_digest)

    ev_env_digest =
      Persistence.fetch_str(evidence_item, :environment_digest)

    ev_policy_version =
      Persistence.fetch_int(evidence_item, :policy_version) || 1

    ev_composite =
      Persistence.fetch_str(evidence_item, :composite_binding_digest)

    ev_ttl = Persistence.fetch_int(evidence_item, :freshness_ttl_sec)
    ev_observed_at = Persistence.fetch_any(evidence_item, :observed_at)

    current_policy_version =
      Persistence.fetch_int(project, :policy_version) || 1

    target_commit =
      Keyword.get(opts, :commit_sha) ||
        (run && (run.candidate_commit_sha || run.head_commit_sha))

    target_inputs_digest =
      cond do
        is_binary(Keyword.get(opts, :inputs_digest)) ->
          Keyword.get(opts, :inputs_digest)

        Keyword.has_key?(opts, :inputs) ->
          Policy.compute_inputs_digest(Keyword.get(opts, :inputs))

        true ->
          nil
      end

    target_env_digest = Keyword.get(opts, :environment_digest) || (run && run.environment_digest)

    target_repro_digest =
      Keyword.get(opts, :frozen_reproducer_digest) || (run && run.frozen_reproducer_digest)

    check_name =
      Keyword.get(opts, :check_name) ||
        Definitions.extract_check_name_from_evidence(evidence_item)

    current_check_status =
      Definitions.check_definition_drift(
        project,
        check_name,
        ev_check_digest
      )

    cond do
      stored_status != "valid" ->
        {:invalidated, Definitions.safe_status_atom(stored_status)}

      current_policy_version != ev_policy_version ->
        {:invalidated, :policy_version_changed}

      is_binary(target_commit) and ev_kind != "reproduction_failure" and
          ev_commit != target_commit ->
        {:invalidated, :invalidated_commit_changed}

      is_binary(target_inputs_digest) and target_inputs_digest != ev_inputs_digest ->
        {:invalidated, :invalidated_inputs_changed}

      current_check_status != :ok ->
        current_check_status

      is_binary(target_repro_digest) and is_binary(ev_repro_digest) and
          target_repro_digest != ev_repro_digest ->
        {:invalidated, :invalidated_check_changed}

      is_binary(target_env_digest) and target_env_digest != ev_env_digest ->
        {:invalidated, :invalidated_env_changed}

      Definitions.stale_by_ttl?(ev_observed_at, ev_ttl, now_utc) ->
        {:invalidated, :stale_age}

      true ->
        recomputed =
          Policy.compute_composite_binding_digest(%{
            commit_sha: ev_commit,
            inputs_digest: ev_inputs_digest,
            check_digest: ev_check_digest,
            frozen_reproducer_digest: ev_repro_digest,
            environment_digest: ev_env_digest,
            policy_version: ev_policy_version
          })

        if is_binary(ev_composite) and recomputed != ev_composite do
          {:invalidated, :composite_digest_mismatch}
        else
          :applicable
        end
    end
  end

  def compute_frozen_reproducer_digest(params) when is_map(params) do
    fixture_digests =
      params
      |> Persistence.fetch_any(:fixture_digests)
      |> case do
        list when is_list(list) -> list |> Enum.map(&to_string/1) |> Enum.sort()
        _ -> []
      end

    %{
      "check_digest" => Persistence.fetch_str(params, :check_digest),
      "command" => Persistence.fetch_any(params, :command),
      "reproducer_path" => Persistence.fetch_str(params, :reproducer_path),
      "reproducer_content_sha256" => Persistence.fetch_str(params, :reproducer_content_sha256),
      "fixture_digests" => fixture_digests
    }
    |> Policy.canonical_json()
    |> Validations.sha256_hex()
  end
end
