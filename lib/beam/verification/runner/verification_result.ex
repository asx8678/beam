defmodule Beam.Verification.Runner.VerificationResult do
  @moduledoc false
  alias Beam.Verification.Runner.AttemptState
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.Slots
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @max_summary_bytes 16_384
  @default_max_output_bytes 262_144
  @log_retention_days 7

  def finalize_verification_result(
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
        %RunResult{} = run_result,
        now_utc,
        opts,
        broadcast?
      ) do
    passed? = run_result.status == :passed and run_result.exit_code in [0, nil]
    check_name = Persistence.fetch_str(check_def, :name)

    env_digest =
      policy_decision.environment_digest || run_result.environment_digest ||
        run.environment_digest

    frozen_digest = if is_reproducer_check?, do: stamped_frozen_digest, else: nil

    composite_digest =
      Policy.compute_composite_binding_digest(%{
        commit_sha: candidate_sha,
        inputs_digest: policy_decision.inputs_digest,
        check_digest: policy_decision.check_digest,
        frozen_reproducer_digest: frozen_digest,
        environment_digest: env_digest,
        policy_version: project.policy_version
      })

    max_out_bytes =
      get_in(policy_decision.sandbox_spec || %{}, [:limits, :max_output_bytes]) ||
        @default_max_output_bytes

    stdout_file =
      AttemptState.write_redacted_artifact_file!(
        run.id,
        "sandbox_stdout",
        run_result.stdout || "",
        max_out_bytes,
        opts
      )

    stderr_file =
      AttemptState.write_redacted_artifact_file!(
        run.id,
        "sandbox_stderr",
        run_result.stderr || "",
        max_out_bytes,
        opts
      )

    tx_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        live_task = repo.get!(Task, task.id)
        live_attempt = repo.get!(TaskAttempt, attempt.id)

        if AttemptState.attempt_superseded?(live_task, live_attempt) do
          AttemptState.mark_late_ignored!(
            repo,
            live_attempt,
            run.id,
            now_utc
          )
        else
          stdout_art =
            AttemptState.insert_artifact_record!(
              repo,
              run.id,
              task.id,
              attempt.id,
              "sandbox_stdout",
              "text/plain",
              stdout_file,
              max_out_bytes,
              @log_retention_days,
              now_utc,
              run_result.stdout_truncated
            )

          stderr_art =
            AttemptState.insert_artifact_record!(
              repo,
              run.id,
              task.id,
              attempt.id,
              "sandbox_stderr",
              "text/plain",
              stderr_file,
              max_out_bytes,
              @log_retention_days,
              now_utc,
              run_result.stderr_truncated
            )

          artifact_ids = [stdout_art.id, stderr_art.id]
          certainty = if run_result.status in [:passed, :failed], do: "confirmed", else: "unknown"

          summary_raw =
            if passed? do
              "Verification check `#{check_name}` PASSED on #{String.slice(candidate_sha, 0, 7)}: #{Definitions.excerpt(run_result.stdout || "")}"
            else
              "Verification check `#{check_name}` FAILED (status=#{run_result.status}, exit=#{inspect(run_result.exit_code)}) on #{String.slice(candidate_sha, 0, 7)}: #{Definitions.excerpt((run_result.stderr || "") <> "\n" <> (run_result.stdout || ""))}"
            end

          summary_redacted = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content

          payload =
            Redactor.redact(%{
              "phase" => "candidate_verification",
              "kind" =>
                if(is_reproducer_check? and is_binary(frozen_digest),
                  do: "reproducer_pass",
                  else: "check_result"
                ),
              "check_name" => check_name,
              "reproducer_verified" =>
                is_reproducer_check? and is_binary(frozen_digest) and passed?,
              "status" => Atom.to_string(run_result.status),
              "exit_code" => run_result.exit_code,
              "passed" => passed?,
              "duration_ms" => run_result.duration_ms,
              "artifact_ids" => artifact_ids
            })

          evidence =
            AttemptState.insert_evidence_item!(repo, %{
              run_id: run.id,
              task_id: task.id,
              attempt_id: attempt.id,
              evidence_kind: "verification_check",
              certainty: certainty,
              summary_redacted: summary_redacted,
              structured_payload_json: Jason.encode!(payload),
              source_ref: "check:#{check_name}@#{String.slice(candidate_sha, 0, 12)}",
              observed_at: now_utc,
              scope_description: "Offline verification check `#{check_name}` on #{candidate_sha}",
              uncertainty_notes:
                if(certainty == "confirmed",
                  do: nil,
                  else: "Check terminated with status #{run_result.status}."
                ),
              commit_sha: candidate_sha,
              inputs_digest: policy_decision.inputs_digest,
              check_digest: policy_decision.check_digest,
              frozen_reproducer_digest: frozen_digest,
              environment_digest: env_digest,
              policy_version: project.policy_version,
              composite_binding_digest: composite_digest,
              assertions_passed: passed?,
              applicability_status: "valid"
            })

          now_iso = Validations.iso8601_usec(now_utc)
          Slots.release_sandbox_slot_for_attempt_in_tx!(repo, attempt.id)

          if passed? do
            repo.query!(
              """
              UPDATE tasks
              SET status = 'completed',
                  finding_status = 'accepted_confirmed',
                  active_attempt_id = NULL,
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
                  new_evidence_count = new_evidence_count + 1,
                  finished_at = ?2
              WHERE id = ?3
              """,
              [candidate_sha, now_iso, attempt.id]
            )
          else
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
              SET process_status = ?1,
                  outcome_status = 'failed',
                  error_code = 'verification_check_failed',
                  error_summary = ?2,
                  new_evidence_count = new_evidence_count + 1,
                  finished_at = ?3
              WHERE id = ?4
              """,
              [
                Definitions.process_status_for_run_result(run_result),
                summary_redacted,
                now_iso,
                attempt.id
              ]
            )
          end

          event =
            Events.append_event!(
              run.id,
              %{
                event_type: if(passed?, do: "verification_passed", else: "verification_failed"),
                entity_type: "task",
                entity_id: task.id,
                actor: "verification_runner",
                occurred_at: now_utc,
                payload: %{
                  task_id: task.id,
                  attempt_id: attempt.id,
                  check_name: check_name,
                  candidate_commit_sha: candidate_sha,
                  passed: passed?,
                  evidence_id: evidence.id,
                  composite_binding_digest: composite_digest
                }
              },
              repo: repo
            )

          {:ok, {:recorded, passed?, evidence, artifact_ids, event}}
        end
      end)

    case tx_res do
      {:ok, {:late_ignored, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, :attempt_superseded}

      {:ok, {:recorded, passed_val, evidence, artifact_ids, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           passed?: passed_val,
           evidence_ids: [evidence.id],
           evidence_item: evidence,
           artifact_ids: artifact_ids,
           run_result: run_result,
           event: event
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
