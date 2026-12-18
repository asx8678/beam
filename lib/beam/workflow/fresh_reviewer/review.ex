defmodule Beam.Workflow.FreshReviewer.Review do
  @moduledoc false
  alias Beam.Workflow.FreshReviewer.Accounting
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.ACP.Client
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Client.SessionSpec
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  @max_summary_bytes 16_384
  @prohibited_keys MapSet.new([
                     "transcript",
                     "raw_transcript",
                     "worker_transcript",
                     "full_transcript",
                     "conversation_history",
                     "chat_history"
                   ])

  def review(review_input, opts \\ []) when is_map(review_input) do
    with :ok <- reject_prohibited_transcripts(review_input),
         {:ok, claim} <- require_claim(review_input),
         {:ok, target, reservation} <- resolve_and_verify_reviewer_target(review_input, opts) do
      reviewer_session_id = "fresh_reviewer_#{Validations.uuid7()}"

      author_session_id =
        Map.get(review_input, :author_session_id) || Map.get(review_input, "author_session_id")

      if is_binary(author_session_id) and author_session_id == reviewer_session_id do
        Accounting.maybe_release_opus_reservation(
          reservation,
          :reviewer_must_not_reuse_author_session,
          opts
        )

        {:error, :reviewer_must_not_reuse_author_session}
      else
        execute_review_session(
          review_input,
          claim,
          target,
          reservation,
          reviewer_session_id,
          opts
        )
      end
    end
  end

  defp execute_review_session(review_input, claim, target, reservation, reviewer_session_id, opts) do
    prompt_text = build_review_prompt(claim, review_input)

    spec = %SessionSpec{
      session_id: reviewer_session_id,
      run_id: Map.get(review_input, :run_id) || Map.get(review_input, "run_id"),
      task_id: Map.get(review_input, :task_id) || Map.get(review_input, "task_id"),
      attempt_id: Map.get(review_input, :attempt_id) || Map.get(review_input, "attempt_id"),
      role: :reviewer,
      allow_workspace_write: false,
      metadata:
        Accounting.maybe_put_scenario(
          %{independent_reviewer: true, reservation_id: reservation && reservation.id},
          Keyword.get(opts, :scenario)
        )
    }

    acp_opts = Keyword.take(opts, [:adapter, :scenario, :supervisor, :use_default_supervisor, :dynamic_repo])
    budget_opts = Keyword.take(opts, [:repo, :dynamic_repo, :broadcast, :now_utc])

    case Client.start_session(spec, acp_opts) do
      {:ok, pid, _caps} ->
        try do
          case Client.configure_session(pid, target, 10_000, acp_opts) do
            {:ok, active_cfg} ->
              with :ok <-
                     Accounting.maybe_mark_opus_dispatched(
                       reservation,
                       active_cfg,
                       budget_opts
                     ) do
                req = %PromptRequest{
                  turn_id: "rev_turn_#{Validations.uuid7()}",
                  prompt: prompt_text,
                  metadata: %{role: "fresh_reviewer", independent: true}
                }

                case Client.send_prompt(pid, req, acp_opts) do
                  {:ok, %PromptResult{} = prompt_result} ->
                    verdict =
                      parse_reviewer_verdict(prompt_result, reviewer_session_id, active_cfg)

                    Accounting.maybe_complete_opus_reservation(
                      reservation,
                      review_input,
                      verdict,
                      prompt_result,
                      active_cfg,
                      budget_opts
                    )

                    if Keyword.get(opts, :persist, false) do
                      persist_verdict(review_input, verdict, opts)
                    else
                      {:ok, verdict}
                    end

                  {:error, reason} ->
                    Accounting.maybe_mark_opus_uncertain(
                      reservation,
                      reason,
                      budget_opts
                    )

                    {:error, reason}
                end
              end

            {:error, reason} ->
              Accounting.maybe_release_opus_reservation(
                reservation,
                reason,
                budget_opts
              )

              {:error, reason}
          end
        after
          Client.stop_session(pid, :normal, acp_opts)
        end

      {:error, reason} ->
        Accounting.maybe_release_opus_reservation(
          reservation,
          reason,
          budget_opts
        )

        {:error, reason}
    end
  end

  def can_resolve_dispute?(resolution_input) when is_map(resolution_input) do
    measurements =
      Map.get(resolution_input, :measurements) || Map.get(resolution_input, "measurements") || []

    sources =
      Map.get(resolution_input, :sources) || Map.get(resolution_input, "sources") ||
        Map.get(resolution_input, :citations) || Map.get(resolution_input, "citations") || []

    evidence_ids =
      Map.get(resolution_input, :new_evidence_item_ids) ||
        Map.get(resolution_input, "new_evidence_item_ids") || []

    has_measurement? =
      is_list(measurements) and
        Enum.any?(measurements, &Accounting.valid_evidence_entry?/1)

    has_source? =
      is_list(sources) and
        Enum.any?(sources, &Accounting.valid_evidence_entry?/1)

    has_evidence? =
      is_list(evidence_ids) and
        Enum.any?(evidence_ids, &(is_binary(&1) and String.trim(&1) != ""))

    if has_measurement? or has_source? or has_evidence? do
      {:ok, :resolvable}
    else
      {:error, :requires_measurements_or_sources}
    end
  end

  def can_resolve_dispute?(_), do: {:error, :requires_measurements_or_sources}

  # ---------------------------------------------------------------------------
  # Prompt Assembly & Verdict Parsing
  # ---------------------------------------------------------------------------

  defp build_review_prompt(claim, input) do
    evidence_block =
      (Map.get(input, :evidence_items) || Map.get(input, "evidence_items") || [])
      |> Accounting.format_evidence_items()

    measurements_block =
      (Map.get(input, :measurements) || Map.get(input, "measurements") || [])
      |> Accounting.format_list_items()

    diff_text =
      case Map.get(input, :diff) || Map.get(input, "diff") do
        d when is_binary(d) and d != "" -> Redactor.redact_and_truncate(d, 8_192).content
        _ -> "None."
      end

    """
    ## Independent Fresh Review (Zero Prior Worker Context)
    Review the claim below strictly against the cited evidence, measurements, and diff.
    If required live telemetry or authoritative sources are absent, report `verdict: "unknown"` with concrete uncertainty notes.
    If evidence contradicts the claim or measurements are insufficient, report `verdict: "disputed"` and list the exact measurements or sources required to resolve.

    ### Original Claim
    #{Redactor.redact(claim)}

    ### Cited Evidence
    #{evidence_block}

    ### Measurements
    #{measurements_block}

    ### Relevant Diff
    #{diff_text}

    Respond in JSON: {"verdict": "confirmed"|"disputed"|"unknown", "summary": "...", "source_ref": "...", "uncertainty_notes": "...", "required_measurements": [...], "required_sources": [...]}
    """
    |> String.trim()
  end

  defp parse_reviewer_verdict(%PromptResult{} = res, session_id, active_cfg) do
    structured = if is_map(res.structured), do: res.structured, else: %{}

    raw_verdict =
      (structured["verdict"] || structured["certainty"] || "unknown")
      |> to_string()
      |> String.downcase()

    certainty =
      case raw_verdict do
        v when v in ["confirmed", "approved", "pass", "valid"] -> "confirmed"
        v when v in ["disputed", "rejected", "conflict", "disagree"] -> "disputed"
        _ -> "unknown"
      end

    finding_status =
      case certainty do
        "confirmed" -> "accepted_confirmed"
        "disputed" -> "disputed"
        "unknown" -> "accepted_unknown"
      end

    summary_raw = structured["summary"] || res.text || "Independent review verdict: #{certainty}"
    summary = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content

    required_measurements =
      Accounting.ensure_list(structured["required_measurements"])

    required_sources =
      Accounting.ensure_list(structured["required_sources"])

    uncertainty_notes =
      structured["uncertainty_notes"] ||
        Accounting.default_uncertainty_note(certainty)

    %{
      reviewer_session_id: session_id,
      independent_session: true,
      model: active_cfg.model,
      effort: active_cfg.effort,
      verdict: certainty,
      certainty: certainty,
      finding_status: finding_status,
      summary_redacted: summary,
      source_ref: structured["source_ref"] || "fresh_reviewer:#{session_id}",
      uncertainty_notes: uncertainty_notes,
      required_measurements: required_measurements,
      required_sources: required_sources,
      requires_new_evidence_to_resolve: certainty == "disputed",
      usage: res.usage
    }
  end

  defp persist_verdict(review_input, verdict, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    run_id = Map.get(review_input, :run_id) || Map.get(review_input, "run_id")
    task_id = Map.get(review_input, :task_id) || Map.get(review_input, "task_id")
    attempt_id = Map.get(review_input, :attempt_id) || Map.get(review_input, "attempt_id")
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)

    with {:ok, {evidence, event}} <-
           repo.transaction(
             fn ->
               run = repo.get!(Run, run_id)
               task = repo.get!(Task, task_id)

               if task.finding_status == "disputed" and verdict.finding_status != "disputed" do
                 case can_resolve_dispute?(review_input) do
                   {:ok, :resolvable} -> :ok
                   {:error, reason} -> repo.rollback(reason)
                 end
               end

               active_sha = run.candidate_commit_sha || run.head_commit_sha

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

               ev_attrs = %{
                 id: Validations.uuid7(),
                 run_id: run.id,
                 task_id: task.id,
                 attempt_id: attempt_id,
                 evidence_kind: "reviewer_verdict",
                 certainty: verdict.certainty,
                 summary_redacted: verdict.summary_redacted,
                 structured_payload_json:
                   %{
                     "reviewer_session_id" => verdict.reviewer_session_id,
                     "model" => verdict.model,
                     "effort" => verdict.effort,
                     "verdict" => verdict.verdict,
                     "required_measurements" => verdict.required_measurements,
                     "required_sources" => verdict.required_sources
                   }
                   |> Redactor.redact()
                   |> Jason.encode!(),
                 source_ref: verdict.source_ref,
                 observed_at: now_utc,
                 scope_description: "Independent fresh review of task #{task.logical_key}",
                 uncertainty_notes: verdict.uncertainty_notes,
                 commit_sha: active_sha,
                 inputs_digest: inputs_digest,
                 frozen_reproducer_digest: run.frozen_reproducer_digest,
                 environment_digest: run.environment_digest,
                 policy_version: run.policy_version_snapshot,
                 composite_binding_digest: composite,
                 assertions_passed: if(verdict.certainty == "confirmed", do: true, else: false),
                 applicability_status: "valid",
                 reviewed_by_attempt_id: attempt_id
               }

               evidence =
                 %EvidenceItem{}
                 |> EvidenceItem.changeset(ev_attrs)
                 |> repo.insert!()

               repo.query!(
                 """
                 UPDATE tasks
                 SET finding_status = ?1,
                     updated_at = ?2
                 WHERE id = ?3
                 """,
                 [verdict.finding_status, now_iso, task.id]
               )

               event =
                 Events.append_event!(
                   run.id,
                   %{
                     event_type: "fresh_review_recorded",
                     entity_type: "evidence_item",
                     entity_id: evidence.id,
                     actor: "fresh_reviewer",
                     occurred_at: now_utc,
                     payload: %{
                       task_id: task.id,
                       evidence_id: evidence.id,
                       reviewer_session_id: verdict.reviewer_session_id,
                       certainty: verdict.certainty,
                       finding_status: verdict.finding_status,
                       requires_new_evidence_to_resolve: verdict.requires_new_evidence_to_resolve
                     }
                   },
                   repo: repo
                 )

               {evidence, event}
             end,
             mode: :immediate
           ) do
      if broadcast?, do: Events.broadcast_after_commit(event)
      {:ok, Map.put(verdict, :evidence_item, evidence)}
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp reject_prohibited_transcripts(input) do
    bad =
      input
      |> Map.keys()
      |> Enum.map(&(&1 |> to_string() |> String.downcase()))
      |> Enum.filter(&MapSet.member?(@prohibited_keys, &1))

    if bad == [] do
      :ok
    else
      {:error, {:prohibited_transcript_input, Enum.sort(bad)}}
    end
  end

  defp require_claim(input) do
    case Map.get(input, :claim) || Map.get(input, "claim") do
      c when is_binary(c) ->
        if String.trim(c) != "", do: {:ok, String.trim(c)}, else: {:error, :missing_claim}

      _ ->
        {:error, :missing_claim}
    end
  end

  defp resolve_and_verify_reviewer_target(input, opts) do
    profile =
      Map.get(input, :reviewer_profile) || Map.get(input, "reviewer_profile") || "haiku_reviewer"

    case profile do
      p when p in ["haiku_reviewer", :haiku_reviewer] ->
        {:ok, %ConfigTarget{model: "haiku_5_5", effort: "default"}, nil}

      p when p in ["opus_reviewer", :opus_reviewer] ->
        verify_or_reserve_opus(input, opts)

      other ->
        {:error, {:invalid_reviewer_profile, other}}
    end
  end

  defp verify_or_reserve_opus(input, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    run_id = Map.get(input, :run_id) || Map.get(input, "run_id")
    res_id = Map.get(input, :budget_reservation_id) || Map.get(input, "budget_reservation_id")
    decision_id = Map.get(input, :decision_id) || Map.get(input, "decision_id")
    purpose = Map.get(input, :purpose) || Map.get(input, "purpose") || "final_review"

    cond do
      is_binary(res_id) and res_id != "" ->
        case repo.get(BudgetReservation, res_id) do
          %BudgetReservation{status: "reserved", model_id: "opus_5_5"} = res ->
            if is_nil(run_id) or res.run_id == run_id do
              {:ok, %ConfigTarget{model: "opus_5_5", effort: "low"}, res}
            else
              {:error, :opus_reservation_run_mismatch}
            end

          %BudgetReservation{status: status} ->
            {:error, {:opus_reservation_not_reserved, status}}

          nil ->
            {:error, :opus_reservation_not_found}
        end

      is_binary(run_id) and is_binary(decision_id) and decision_id != "" ->
        budget_opts =
          opts
          |> Keyword.take([:repo, :dynamic_repo, :broadcast, :now_utc])
          |> Keyword.put(:task_id, Map.get(input, :task_id) || Map.get(input, "task_id"))
          |> Keyword.put(:attempt_id, Map.get(input, :attempt_id) || Map.get(input, "attempt_id"))
          |> Keyword.put(:actor, "fresh_reviewer")

        case Budget.reserve_opus_turn(run_id, decision_id, purpose, budget_opts) do
          {:ok, %BudgetReservation{status: "reserved"} = res} ->
            {:ok, %ConfigTarget{model: "opus_5_5", effort: "low"}, res}

          {:ok, :idempotent_existing, %BudgetReservation{status: "reserved"} = res} ->
            {:ok, %ConfigTarget{model: "opus_5_5", effort: "low"}, res}

          {:ok, :idempotent_existing, %BudgetReservation{status: status}} ->
            {:error, {:opus_reservation_already_consumed, status}}

          {:error, reason} ->
            {:error, reason}
        end

      true ->
        {:error, :opus_reviewer_requires_budget_reservation}
    end
  end
end
