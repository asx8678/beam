defmodule Beam.Workflow.FreshReviewer do
  @moduledoc """
  Dispatches an independent fresh reviewer ACP session (`haiku_reviewer` by
  default, or `opus_reviewer` when explicitly pre-reserved for Critical runs)
  with **only** the original claim, cited `evidence_items`, diffs, and
  measurements — never the author's session or prior worker transcripts
  (`IMPLEMENTATION_PLAN.md` §4.3, M5).

  Disagreement sets `certainty: "disputed"` and `finding_status: "disputed"`
  and requires new measurements or authoritative sources to resolve
  (`can_resolve_dispute?/2`).
  """

  alias Beam.{Events, Redactor, Repo}
  alias Beam.ACP.Client
  alias Beam.ACP.Client.{ConfigTarget, PromptRequest, PromptResult, SessionSpec}
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.{EvidenceItem, Run, Task, Validations}

  @max_summary_bytes 16_384

  @prohibited_keys MapSet.new([
                     "transcript",
                     "raw_transcript",
                     "worker_transcript",
                     "full_transcript",
                     "conversation_history",
                     "chat_history"
                   ])

  @doc """
  Spawns a brand-new independent reviewer ACP session (never reusing any author
  session) to challenge a claim using ONLY the claim, cited evidence, diffs,
  and measurements.

  `review_input` keys:
  - `:claim` (required string) — the original claim or finding under review
  - `:evidence_items` — list of `%EvidenceItem{}` or compact citation maps
  - `:measurements` — list of measurements/metrics
  - `:diff` — optional bounded diff snippet
  - `:author_session_id` — optional author session ID (asserted distinct from reviewer session)
  - `:reviewer_profile` — `"haiku_reviewer"` (default) or `"opus_reviewer"`
  - `:run_id`, `:task_id`, `:attempt_id` — optional identifiers for persistence

  Options:
  - `:adapter` — ACP client module override (default configured `Beam.ACP.Client`)
  - `:scenario` — optional `FakePeer` scenario map
  - `:persist` — when `true` and `run_id` / `task_id` / `attempt_id` provided,
    persists `evidence_items` (`evidence_kind: "reviewer_verdict"`) and updates
    `tasks.finding_status` (`accepted_confirmed | accepted_unknown | disputed`)
  - `:repo`, `:dynamic_repo`, `:broadcast`
  """
  @spec review(map(), keyword()) :: {:ok, map()} | {:error, term()}
  def review(review_input, opts \\ []) when is_map(review_input) do
    with :ok <- reject_prohibited_transcripts(review_input),
         {:ok, claim} <- require_claim(review_input),
         {:ok, target} <- resolve_reviewer_target(review_input) do
      reviewer_session_id = "fresh_reviewer_#{Validations.uuid7()}"
      author_session_id = Map.get(review_input, :author_session_id) || Map.get(review_input, "author_session_id")

      if is_binary(author_session_id) and author_session_id == reviewer_session_id do
        {:error, :reviewer_must_not_reuse_author_session}
      else
        prompt_text = build_review_prompt(claim, review_input)

        spec = %SessionSpec{
          session_id: reviewer_session_id,
          run_id: Map.get(review_input, :run_id) || Map.get(review_input, "run_id"),
          task_id: Map.get(review_input, :task_id) || Map.get(review_input, "task_id"),
          attempt_id: Map.get(review_input, :attempt_id) || Map.get(review_input, "attempt_id"),
          role: :reviewer,
          allow_workspace_write: false,
          metadata: maybe_put_scenario(%{independent_reviewer: true}, Keyword.get(opts, :scenario))
        }

        acp_opts = Keyword.take(opts, [:adapter, :scenario, :supervisor, :use_default_supervisor])

        case Client.start_session(spec, acp_opts) do
          {:ok, pid, _caps} ->
            try do
              with {:ok, active_cfg} <- Client.configure_session(pid, target, 10_000, acp_opts),
                   req = %PromptRequest{
                     turn_id: "rev_turn_#{Validations.uuid7()}",
                     prompt: prompt_text,
                     metadata: %{role: "fresh_reviewer", independent: true}
                   },
                   {:ok, %PromptResult{} = prompt_result} <- Client.send_prompt(pid, req, acp_opts) do
                verdict = parse_reviewer_verdict(prompt_result, reviewer_session_id, active_cfg)

                if Keyword.get(opts, :persist, false) do
                  persist_verdict(review_input, verdict, opts)
                else
                  {:ok, verdict}
                end
              end
            after
              Client.stop_session(pid, :normal, acp_opts)
            end

          {:error, reason} ->
            {:error, reason}
        end
      end
    end
  end

  @doc """
  Determines whether a `"disputed"` finding can be resolved by `resolution_input`.

  Disagreement between author and fresh reviewer can ONLY be resolved with new
  measurements or authoritative cited sources — never opinion alone.
  """
  @spec can_resolve_dispute?(map()) :: {:ok, :resolvable} | {:error, :requires_measurements_or_sources}
  def can_resolve_dispute?(resolution_input) when is_map(resolution_input) do
    measurements = Map.get(resolution_input, :measurements) || Map.get(resolution_input, "measurements") || []
    sources = Map.get(resolution_input, :sources) || Map.get(resolution_input, "sources") || Map.get(resolution_input, :citations) || Map.get(resolution_input, "citations") || []
    evidence_ids = Map.get(resolution_input, :new_evidence_item_ids) || Map.get(resolution_input, "new_evidence_item_ids") || []

    has_measurement? = is_list(measurements) and Enum.any?(measurements, &valid_evidence_entry?/1)
    has_source? = is_list(sources) and Enum.any?(sources, &valid_evidence_entry?/1)
    has_evidence? = is_list(evidence_ids) and Enum.any?(evidence_ids, &(is_binary(&1) and String.trim(&1) != ""))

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
      |> format_evidence_items()

    measurements_block =
      (Map.get(input, :measurements) || Map.get(input, "measurements") || [])
      |> format_list_items()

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
    raw_verdict = (structured["verdict"] || structured["certainty"] || "unknown") |> to_string() |> String.downcase()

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
    required_measurements = ensure_list(structured["required_measurements"])
    required_sources = ensure_list(structured["required_sources"])
    uncertainty_notes = structured["uncertainty_notes"] || default_uncertainty_note(certainty)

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

  defp resolve_reviewer_target(input) do
    profile = Map.get(input, :reviewer_profile) || Map.get(input, "reviewer_profile") || "haiku_reviewer"

    case profile do
      p when p in ["haiku_reviewer", :haiku_reviewer] ->
        {:ok, %ConfigTarget{model: "haiku_5_5", effort: "default"}}

      p when p in ["opus_reviewer", :opus_reviewer] ->
        if Map.get(input, :budget_reservation_id) || Map.get(input, "budget_reservation_id") do
          {:ok, %ConfigTarget{model: "opus_5_5", effort: "low"}}
        else
          {:error, :opus_reviewer_requires_budget_reservation}
        end

      other ->
        {:error, {:invalid_reviewer_profile, other}}
    end
  end

  defp format_evidence_items([]), do: "None."

  defp format_evidence_items(items) when is_list(items) do
    Enum.map_join(items, "\n", fn
      %EvidenceItem{} = ev ->
        "- [#{ev.evidence_kind}/#{ev.certainty}] #{Redactor.redact(ev.summary_redacted)} (source=#{ev.source_ref}, sha=#{ev.commit_sha}, observed=#{ev.observed_at})"

      map when is_map(map) ->
        summary = Map.get(map, :summary_redacted) || Map.get(map, "summary_redacted") || Map.get(map, :summary) || Map.get(map, "summary") || ""
        src = Map.get(map, :source_ref) || Map.get(map, "source_ref") || "unspecified"
        cert = Map.get(map, :certainty) || Map.get(map, "certainty") || "unverified"
        "- [#{cert}] #{Redactor.redact(to_string(summary))} (source=#{src})"

      other ->
        "- #{Redactor.redact(to_string(other))}"
    end)
  end

  defp format_list_items([]), do: "None."

  defp format_list_items(list) when is_list(list) do
    Enum.map_join(list, "\n", fn
      item when is_map(item) -> "- #{item |> Redactor.redact() |> Jason.encode!()}"
      item -> "- #{Redactor.redact(to_string(item))}"
    end)
  end

  defp valid_evidence_entry?(val) when is_binary(val), do: String.trim(val) != ""
  defp valid_evidence_entry?(val) when is_map(val), do: map_size(val) > 0
  defp valid_evidence_entry?(_), do: false

  defp ensure_list(list) when is_list(list), do: list
  defp ensure_list(_), do: []

  defp default_uncertainty_note("disputed"),
    do: "Disputed by independent reviewer; new measurements or authoritative sources are required to resolve."

  defp default_uncertainty_note("unknown"),
    do: "Insufficient live telemetry or authoritative source available to confirm claim."

  defp default_uncertainty_note(_), do: nil

  defp maybe_put_scenario(meta, nil), do: meta
  defp maybe_put_scenario(meta, scenario), do: Map.put(meta, :scenario, scenario)
end
