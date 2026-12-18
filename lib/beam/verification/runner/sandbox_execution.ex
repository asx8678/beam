defmodule Beam.Verification.Runner.SandboxExecution do
  @moduledoc false
  alias Beam.Verification.Runner.AttemptState
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.ReproducerFiles
  alias Beam.Verification.Runner.Slots
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Manager
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Sandbox.Runner.RunSpec
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @max_summary_bytes 16_384
  @default_max_output_bytes 262_144
  @report_retention_days 30

  def invoke_sandbox_manager(%RunSpec{} = spec, %PolicyDecision{} = pd, runner_opts, opts) do
    manager_opts =
      runner_opts
      |> Keyword.merge(
        Keyword.take(opts, [:wait, :timeout_ms, :cancel_grace_ms, :call_timeout_ms])
      )
      |> Keyword.put(:policy_evaluated, true)
      |> Keyword.put(:policy_decision, pd)

    case Keyword.get(opts, :sandbox_manager) do
      server when not is_nil(server) ->
        Manager.execute(spec, Keyword.put(manager_opts, :server, server))

      nil ->
        if Process.whereis(Manager) do
          Manager.execute(spec, Keyword.put(manager_opts, :server, Manager))
        else
          # Standalone test fallback: start an ephemeral unnamed Manager using the exact configured adapter
          # (BlockedLocal fail-closed outside :test, FakeRunner in :test) so Manager's single-slot,
          # timeout, redaction, and verify_cleanup guarantees still execute faithfully.
          runner = Keyword.get(runner_opts, :runner) || Runner.adapter(runner_opts)
          {:ok, tmp_mgr} = Manager.start_link(name: nil, runner: runner)

          try do
            Manager.execute(spec, Keyword.put(manager_opts, :server, tmp_mgr))
          after
            if Process.alive?(tmp_mgr) do
              GenServer.stop(tmp_mgr, :normal, 5_000)
            end
          end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Persistence of Artifacts & Evidence
  # ---------------------------------------------------------------------------

  def finalize_reproducer_result(
        repo,
        task,
        attempt,
        run,
        project,
        check_def,
        repro_meta,
        policy_decision,
        %RunResult{} = run_result,
        now_utc,
        opts,
        broadcast?
      ) do
    expected_failure? =
      ReproducerFiles.reproducer_failed_as_expected?(
        run_result,
        check_def,
        opts
      )

    check_name = Beam.Verification.Runner.Persistence.fetch_str(check_def, :name)

    env_digest =
      policy_decision.environment_digest || run_result.environment_digest ||
        run.environment_digest

    frozen_digest = repro_meta.frozen_reproducer_digest

    composite_digest =
      Policy.compute_composite_binding_digest(%{
        commit_sha: run.base_commit_sha,
        inputs_digest: policy_decision.inputs_digest,
        check_digest: policy_decision.check_digest,
        frozen_reproducer_digest: frozen_digest,
        environment_digest: env_digest,
        policy_version: project.policy_version
      })

    combined_output = Definitions.format_sandbox_output(run_result)

    max_out_bytes =
      get_in(policy_decision.sandbox_spec || %{}, [:limits, :max_output_bytes]) ||
        @default_max_output_bytes

    artifact_file =
      AttemptState.write_redacted_artifact_file!(
        run.id,
        "reproducer_output",
        combined_output,
        max_out_bytes,
        opts
      )

    tx_res =
      Beam.Verification.Runner.Persistence.run_in_immediate_tx(repo, fn ->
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
          artifact =
            AttemptState.insert_artifact_record!(
              repo,
              run.id,
              task.id,
              attempt.id,
              "reproducer_output",
              "text/plain",
              artifact_file,
              max_out_bytes,
              @report_retention_days,
              now_utc
            )

          summary_raw =
            if expected_failure? do
              "Frozen reproducer `#{check_name}` failed on baseline #{String.slice(run.base_commit_sha, 0, 7)} as expected (exit #{inspect(run_result.exit_code)}): #{Definitions.excerpt((run_result.stderr || "") <> "\n" <> (run_result.stdout || ""))}"
            else
              "Reproducer `#{check_name}` did not fail as expected on baseline #{String.slice(run.base_commit_sha, 0, 7)} (status=#{run_result.status}, exit=#{inspect(run_result.exit_code)})."
            end

          summary_redacted = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content

          payload =
            Redactor.redact(%{
              "phase" => "baseline_reproducer",
              "check_name" => check_name,
              "command" => check_def["command"] || check_def[:command],
              "reproducer_path" => repro_meta.reproducer_path,
              "reproducer_content_sha256" => repro_meta.reproducer_content_sha256,
              "reproducer_tree_mode" => repro_meta.reproducer_tree_mode,
              "fixture_digests" => repro_meta.fixture_digests,
              "fixture_refs" => repro_meta.fixture_refs,
              "status" => Atom.to_string(run_result.status),
              "exit_code" => run_result.exit_code,
              "expected_failure_confirmed" => expected_failure?,
              "duration_ms" => run_result.duration_ms,
              "artifact_ids" => [artifact.id]
            })

          evidence =
            AttemptState.insert_evidence_item!(repo, %{
              run_id: run.id,
              task_id: task.id,
              attempt_id: attempt.id,
              evidence_kind: "reproduction_failure",
              certainty: if(expected_failure?, do: "confirmed", else: "unknown"),
              summary_redacted: summary_redacted,
              structured_payload_json: Jason.encode!(payload),
              source_ref: repro_meta.reproducer_path || "check:#{check_name}",
              observed_at: now_utc,
              scope_description:
                "Offline baseline reproducer check `#{check_name}` on #{run.base_commit_sha}",
              uncertainty_notes:
                if(expected_failure?,
                  do: nil,
                  else:
                    "Reproducer did not produce expected baseline failure (status=#{run_result.status})."
                ),
              commit_sha: run.base_commit_sha,
              inputs_digest: policy_decision.inputs_digest,
              check_digest: policy_decision.check_digest,
              frozen_reproducer_digest: frozen_digest,
              environment_digest: env_digest,
              policy_version: project.policy_version,
              composite_binding_digest: composite_digest,
              assertions_passed: run_result.status == :passed,
              applicability_status: "valid"
            })

          now_iso = Validations.iso8601_usec(now_utc)
          Slots.release_sandbox_slot_for_attempt_in_tx!(repo, attempt.id)

          if expected_failure? do
            repo.query!(
              "UPDATE runs SET frozen_reproducer_digest = ?1, updated_at = ?2 WHERE id = ?3",
              [frozen_digest, now_iso, run.id]
            )

            repo.query!(
              """
              UPDATE tasks
              SET status = 'completed',
                  finding_status = 'accepted_confirmed',
                  frozen_reproducer_digest = ?1,
                  active_attempt_id = NULL,
                  updated_at = ?2
              WHERE id = ?3
              """,
              [frozen_digest, now_iso, task.id]
            )

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = 'exited_ok',
                  outcome_status = 'completed_valid',
                  new_evidence_count = new_evidence_count + 1,
                  finished_at = ?1
              WHERE id = ?2
              """,
              [now_iso, attempt.id]
            )

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "reproducer_frozen",
                  entity_type: "run",
                  entity_id: run.id,
                  actor: "verification_runner",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    check_name: check_name,
                    base_commit_sha: run.base_commit_sha,
                    frozen_reproducer_digest: frozen_digest,
                    evidence_id: evidence.id,
                    artifact_id: artifact.id
                  }
                },
                repo: repo
              )

            {:ok, {:reproduced, evidence, [artifact.id], event}}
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
                  error_code = 'reproducer_did_not_fail_as_expected',
                  error_summary = ?2,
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

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "reproducer_failed_to_reproduce",
                  entity_type: "task",
                  entity_id: task.id,
                  actor: "verification_runner",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    status: Atom.to_string(run_result.status),
                    exit_code: run_result.exit_code,
                    evidence_id: evidence.id
                  }
                },
                repo: repo
              )

            {:ok, {:not_reproduced, evidence, [artifact.id], event}}
          end
        end
      end)

    case tx_res do
      {:ok, {:late_ignored, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, :attempt_superseded}

      {:ok, {:reproduced, evidence, artifact_ids, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           reproduced?: true,
           frozen_reproducer_digest: frozen_digest,
           evidence_item: evidence,
           evidence_ids: [evidence.id],
           artifact_ids: artifact_ids,
           run_result: run_result,
           event: event
         }}

      {:ok, {:not_reproduced, _evidence, _artifact_ids, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, :reproducer_did_not_fail_as_expected}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
