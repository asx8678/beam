defmodule Beam.Workflow.RevisionEngine.Completion do
  @moduledoc false
  alias Beam.Workflow.RevisionEngine.RevisionContext
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  alias Beam.Workflow.FreshReviewer
  alias Beam.Workflow.LoopGuard
  @max_summary_bytes 16_384

  def do_record_task_completion(
        repo,
        task_id,
        attempt_id,
        completion,
        actor,
        now_utc,
        now_iso,
        opts
      ) do
    with %Task{} = task <- repo.get(Task, task_id) || {:error, :task_not_found},
         %TaskAttempt{} = attempt <-
           repo.get(TaskAttempt, attempt_id) || {:error, :attempt_not_found} do
      # Late-result guard: superseded or stale attempts NEVER mutate task or evidence!
      if attempt.task_id != task.id or
           task.active_attempt_id != attempt.id or
           attempt.outcome_status != "in_progress" or
           not is_nil(attempt.superseded_at) or
           task.status in ["superseded", "cancelled"] do
        repo.query!(
          """
          UPDATE task_attempts
          SET outcome_status = 'late_ignored',
              finished_at = COALESCE(finished_at, ?1)
          WHERE id = ?2
          """,
          [now_iso, attempt.id]
        )

        updated_attempt = repo.get!(TaskAttempt, attempt.id)

        ev =
          Events.append_event!(
            task.run_id,
            %{
              event_type: "late_result_ignored",
              entity_type: "task_attempt",
              entity_id: attempt.id,
              actor: actor,
              occurred_at: now_utc,
              payload: %{
                task_id: task.id,
                logical_key: task.logical_key,
                attempt_id: attempt.id,
                task_status: task.status,
                previous_outcome_status: attempt.outcome_status
              }
            },
            repo: repo
          )

        {:ok, {:late_ignored, updated_attempt, [ev]}}
      else
        run = repo.get!(Run, task.run_id)
        active_sha = run.candidate_commit_sha || run.head_commit_sha

        result_status =
          RevisionContext.fetch_str(
            completion,
            "result_status",
            "unknown"
          )

        summary_raw =
          RevisionContext.fetch_str(
            completion,
            "deliverable_summary",
            ""
          )

        summary = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content

        citations =
          RevisionContext.fetch_list(completion, "citations")

        new_evidence_count = count_new_evidence(citations, result_status, summary)

        # Insert cited evidence items
        evidence_items =
          insert_completion_evidence!(
            repo,
            run,
            task,
            attempt,
            result_status,
            summary,
            citations,
            active_sha,
            now_utc
          )

        {task_status, finding_status, attempt_outcome, stall_info} =
          determine_completion_outcome(task, result_status, new_evidence_count, now_utc, opts)

        # Enforce FreshReviewer.can_resolve_dispute?/1 before clearing "disputed" finding_status
        finding_status =
          if task.finding_status == "disputed" and finding_status != "disputed" do
            case FreshReviewer.can_resolve_dispute?(completion) do
              {:ok, :resolvable} -> finding_status
              {:error, :requires_measurements_or_sources} -> "disputed"
            end
          else
            finding_status
          end

        next_streak =
          case stall_info do
            %{no_new_evidence_streak: s} -> s
            _ -> if(new_evidence_count > 0, do: 0, else: task.no_new_evidence_streak + 1)
          end

        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_ok',
              outcome_status = ?1,
              new_evidence_count = ?2,
              finished_at = ?3,
              heartbeat_at = ?3
          WHERE id = ?4
          """,
          [attempt_outcome, new_evidence_count, now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = ?1,
              finding_status = ?2,
              no_new_evidence_streak = ?3,
              active_attempt_id = NULL,
              updated_at = ?4
          WHERE id = ?5
          """,
          [task_status, finding_status, next_streak, now_iso, task.id]
        )

        events =
          if stall_info do
            repo.query!(
              "UPDATE runs SET blocker_summary = ?1, updated_at = ?2 WHERE id = ?3",
              [stall_info.blocker_summary, now_iso, run.id]
            )

            [
              Events.append_event!(
                run.id,
                %{
                  event_type: "task_stalled",
                  entity_type: "task",
                  entity_id: task.id,
                  actor: actor,
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    logical_key: task.logical_key,
                    attempt_id: attempt.id,
                    reason: to_string(stall_info.reason),
                    no_new_evidence_streak: stall_info.no_new_evidence_streak,
                    blocker_summary: stall_info.blocker_summary,
                    next_steps: stall_info.next_steps
                  }
                },
                repo: repo
              )
            ]
          else
            [
              Events.append_event!(
                run.id,
                %{
                  event_type: "task_completed",
                  entity_type: "task",
                  entity_id: task.id,
                  actor: actor,
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    logical_key: task.logical_key,
                    attempt_id: attempt.id,
                    status: task_status,
                    finding_status: finding_status,
                    evidence_count: length(evidence_items),
                    new_evidence_count: new_evidence_count
                  }
                },
                repo: repo
              )
            ]
          end

        updated_task = repo.get!(Task, task.id)
        updated_attempt = repo.get!(TaskAttempt, attempt.id)

        {:ok,
         {:recorded,
          %{
            task: updated_task,
            attempt: updated_attempt,
            evidence_items: evidence_items,
            stall_info: stall_info,
            proposed_followups:
              RevisionContext.fetch_list(
                completion,
                "proposed_followups"
              )
          }, events}}
      end
    end
  end

  defp insert_completion_evidence!(
         repo,
         run,
         task,
         attempt,
         result_status,
         summary,
         citations,
         active_sha,
         now_utc
       ) do
    input_refs =
      case Jason.decode(task.input_refs_json || "[]") do
        {:ok, list} -> list
        _ -> []
      end

    inputs_digest = SandboxPolicy.compute_inputs_digest(input_refs)

    composite =
      SandboxPolicy.compute_composite_binding_digest(%{
        commit_sha: active_sha,
        inputs_digest: inputs_digest,
        check_digest: nil,
        frozen_reproducer_digest: run.frozen_reproducer_digest,
        environment_digest: run.environment_digest,
        policy_version: run.policy_version_snapshot
      })

    certainty = if result_status == "confirmed", do: "confirmed", else: "unknown"

    entries =
      case citations do
        [_ | _] ->
          citations

        [] ->
          [
            %{
              "source_ref" => "task:#{task.logical_key}:attempt:#{attempt.attempt_number}",
              "observed_at" => now_utc,
              "scope" => task.objective,
              "uncertainty" =>
                if(certainty == "unknown",
                  do: "Authoritative source unavailable or finding unconfirmed",
                  else: nil
                )
            }
          ]
      end

    Enum.map(entries, fn cite ->
      c = if is_map(cite), do: Map.new(cite, fn {k, v} -> {to_string(k), v} end), else: %{}
      source_ref = c["source_ref"] || "task:#{task.logical_key}"
      scope = c["scope"] || c["scope_description"] || task.objective
      uncertainty = c["uncertainty"] || c["uncertainty_notes"]

      observed_at =
        case Validations.parse_utc_datetime(c["observed_at"]) do
          {:ok, %DateTime{} = dt} -> dt
          _ -> now_utc
        end

      cite_summary =
        case c["summary"] do
          s when is_binary(s) and s != "" ->
            Redactor.redact_and_truncate(s, @max_summary_bytes).content

          _ ->
            summary
        end

      %EvidenceItem{}
      |> EvidenceItem.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        task_id: task.id,
        attempt_id: attempt.id,
        evidence_kind: evidence_kind_for_task(task.kind),
        certainty: certainty,
        summary_redacted: cite_summary,
        structured_payload_json: c |> Redactor.redact() |> Jason.encode!(),
        source_ref: Redactor.redact(to_string(source_ref)),
        observed_at: observed_at,
        scope_description: Redactor.redact(to_string(scope)),
        uncertainty_notes:
          if(is_binary(uncertainty), do: Redactor.redact(uncertainty), else: nil),
        commit_sha: active_sha,
        inputs_digest: inputs_digest,
        frozen_reproducer_digest: run.frozen_reproducer_digest,
        environment_digest: run.environment_digest,
        policy_version: run.policy_version_snapshot,
        composite_binding_digest: composite,
        assertions_passed: if(certainty == "confirmed", do: true, else: nil),
        applicability_status: "valid"
      })
      |> repo.insert!()
    end)
  end

  defp determine_completion_outcome(task, result_status, new_evidence_count, now_utc, opts) do
    case LoopGuard.evaluate_stall(
           task,
           new_evidence_count,
           Keyword.put_new(opts, :now_utc, now_utc)
         ) do
      {:stalled, stall_info} ->
        {"blocked", "accepted_unknown", "completed_unknown", stall_info}

      {:continue, _} ->
        if result_status == "confirmed" do
          {"completed", "accepted_confirmed", "completed_valid", nil}
        else
          {"completed", "accepted_unknown", "completed_unknown", nil}
        end
    end
  end

  defp count_new_evidence(citations, "confirmed", summary) do
    cond do
      is_list(citations) and citations != [] -> length(citations)
      is_binary(summary) and String.trim(summary) != "" -> 1
      true -> 0
    end
  end

  defp count_new_evidence(citations, _unknown, _summary) do
    if is_list(citations) do
      Enum.count(citations, fn
        %{"source_ref" => s} when is_binary(s) and s != "" -> true
        %{source_ref: s} when is_binary(s) and s != "" -> true
        _ -> false
      end)
    else
      0
    end
  end

  defp evidence_kind_for_task("reproduce"), do: "reproduction_failure"

  defp evidence_kind_for_task("verify"), do: "verification_check"

  defp evidence_kind_for_task(_), do: "investigation_finding"
end
