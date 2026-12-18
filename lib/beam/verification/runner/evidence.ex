defmodule Beam.Verification.Runner.Evidence do
  @moduledoc false
  alias Beam.Verification.Runner.AttemptState
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.Persistence
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runner.RunResult
  @max_summary_bytes 16_384
  @default_max_output_bytes 262_144
  @report_retention_days 30

  def persist_candidate_check_evidence(
        repo,
        run,
        project,
        evidence_task,
        anchor_attempt,
        check_def,
        candidate_sha,
        frozen_digest,
        is_reproducer?,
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

    combined = Definitions.format_sandbox_output(run_result)

    report_file =
      AttemptState.write_redacted_artifact_file!(
        run.id,
        "check_report",
        combined,
        max_out_bytes,
        opts
      )

    tx_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        artifact =
          AttemptState.insert_artifact_record!(
            repo,
            run.id,
            evidence_task.id,
            anchor_attempt.id,
            "check_report",
            "text/plain",
            report_file,
            max_out_bytes,
            @report_retention_days,
            now_utc,
            run_result.stdout_truncated or run_result.stderr_truncated
          )

        summary_raw =
          if passed? do
            "Candidate check `#{check_name}` PASSED on #{String.slice(candidate_sha, 0, 7)}: #{Definitions.excerpt(run_result.stdout || "")}"
          else
            "Candidate check `#{check_name}` FAILED on #{String.slice(candidate_sha, 0, 7)}: #{Definitions.excerpt((run_result.stderr || "") <> "\n" <> (run_result.stdout || ""))}"
          end

        summary_redacted = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content
        certainty = if run_result.status in [:passed, :failed], do: "confirmed", else: "unknown"

        payload =
          Redactor.redact(%{
            "phase" => "candidate_verification",
            "kind" => if(is_reproducer?, do: "reproducer_pass", else: "check_result"),
            "check_name" => check_name,
            "reproducer_verified" => is_reproducer? and passed?,
            "status" => Atom.to_string(run_result.status),
            "exit_code" => run_result.exit_code,
            "passed" => passed?,
            "duration_ms" => run_result.duration_ms,
            "artifact_ids" => [artifact.id]
          })

        evidence =
          AttemptState.insert_evidence_item!(repo, %{
            run_id: run.id,
            task_id: evidence_task.id,
            attempt_id: anchor_attempt.id,
            evidence_kind: "verification_check",
            certainty: certainty,
            summary_redacted: summary_redacted,
            structured_payload_json: Jason.encode!(payload),
            source_ref: "check:#{check_name}@#{String.slice(candidate_sha, 0, 12)}",
            observed_at: now_utc,
            scope_description:
              "Offline candidate verification `#{check_name}` on #{candidate_sha}",
            uncertainty_notes:
              if(certainty == "confirmed",
                do: nil,
                else: "Check ended with status #{run_result.status}."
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

        event =
          Events.append_event!(
            run.id,
            %{
              event_type:
                if(passed?, do: "candidate_check_passed", else: "candidate_check_failed"),
              entity_type: "evidence_item",
              entity_id: evidence.id,
              actor: "verification_runner",
              occurred_at: now_utc,
              payload: %{
                check_name: check_name,
                candidate_commit_sha: candidate_sha,
                passed: passed?,
                is_reproducer: is_reproducer?,
                evidence_id: evidence.id,
                artifact_id: artifact.id,
                composite_binding_digest: composite_digest
              }
            },
            repo: repo
          )

        {:ok, {evidence, artifact, event}}
      end)

    case tx_res do
      {:ok, {evidence, artifact, event}} ->
        if broadcast? and not repo.in_transaction?(), do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           check_name: check_name,
           is_reproducer?: is_reproducer?,
           passed?: passed?,
           evidence_item: evidence,
           artifact_id: artifact.id,
           run_result: run_result
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
