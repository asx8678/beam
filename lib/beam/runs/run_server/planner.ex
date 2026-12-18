defmodule Beam.Runs.RunServer.Planner do
  @moduledoc false
  alias Beam.Runs.RunServer.OpusPlanner
  alias Beam.Runs.RunServer.PlannerCredits
  import Ecto.Query
  alias Beam.Budget
  alias Beam.Events
  alias Beam.ACP.BriefBuilder
  alias Beam.ACP.Client
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Client.SessionSpec
  alias Beam.Routing.Policy
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  @haiku_planner_est_micros 10_000
  @haiku_max_planner_est_micros 30_000

  def execute_planner_turn(task_state, opts) do
    repo = task_state.repo
    run = repo.get!(Run, task_state.run_id)
    project = repo.get!(Project, run.project_id)

    tasks =
      Task
      |> where([t], t.run_id == ^run.id)
      |> order_by([t], asc: t.inserted_at)
      |> repo.all()

    evidence =
      EvidenceItem
      |> where([e], e.run_id == ^run.id and e.applicability_status == "valid")
      |> order_by([e], asc: e.created_at)
      |> repo.all()

    # Reassess risk deterministically on latest findings & touched paths
    run =
      OpusPlanner.maybe_reassess_risk(
        repo,
        run,
        project,
        tasks,
        evidence,
        opts
      )

    {:ok, budget_summary} = Budget.summary(run.id, repo: repo)

    phase =
      Keyword.get(
        opts,
        :phase,
        if(run.current_plan_revision == 0, do: :planning, else: :amendment)
      )

    routing_ctx = %{
      phase: phase,
      risk_category: run.risk_category,
      remaining_opus_turns: budget_summary.opus_turns_remaining,
      opus_final_review_satisfied: budget_summary.final_review_satisfied?,
      haiku_max_failed_attempts: task_state.haiku_max_failures,
      hard_strategic_choice: Keyword.get(opts, :hard_strategic_choice, false),
      unresolved_critical_dependencies:
        Keyword.get(opts, :unresolved_critical_dependencies, false),
      conflicting_evidence: Keyword.get(opts, :conflicting_evidence, false),
      moderate_complexity: Keyword.get(opts, :moderate_complexity, false)
    }

    case Policy.select_planner(routing_ctx) do
      {:blocked, block_info} ->
        {{:error, {:planner_blocked, block_info}}, %{planner_model: nil}}

      {:ok, plan_choice} ->
        run_selected_planner(task_state, run, project, tasks, evidence, plan_choice, opts)
    end
  end

  defp run_selected_planner(
         task_state,
         run,
         _project,
         _tasks,
         evidence,
         %{planner: "opus_5_5"} = choice,
         opts
       ) do
    repo = task_state.repo

    decision_id =
      Keyword.get_lazy(opts, :decision_id, fn ->
        "opus_#{run.current_plan_revision}_#{Validations.uuid7()}"
      end)

    active_sha = run.candidate_commit_sha || run.head_commit_sha

    brief_input = %{
      decision: Keyword.get(opts, :decision_question, "Strategic plan / review for: #{run.goal}"),
      constraints: [
        "risk_category=#{run.risk_category}",
        "read_only_mode=#{run.read_only_mode}",
        "current_plan_revision=#{run.current_plan_revision}"
      ],
      alternatives: Keyword.get(opts, :alternatives, []),
      relevant_diff: Keyword.get(opts, :relevant_diff),
      measurements: Keyword.get(opts, :measurements, []),
      conflicting_findings:
        evidence
        |> Enum.filter(&(&1.certainty == "disputed"))
        |> Enum.map(& &1.summary_redacted),
      evidence_links:
        Enum.map(evidence, fn e ->
          %{
            id: e.id,
            source_ref: e.source_ref,
            commit_sha: e.commit_sha,
            observed_at: e.observed_at,
            certainty: e.certainty,
            uncertainty_notes: e.uncertainty_notes
          }
        end)
    }

    with {:ok, brief} <- BriefBuilder.build_opus_brief(brief_input, reject_transcripts: false),
         {:ok, reservation} <-
           OpusPlanner.reserve_for_planner(
             run.id,
             decision_id,
             choice.purpose || "strategy",
             active_sha,
             brief.brief_sha256,
             repo,
             task_state.dynamic_repo
           ) do
      OpusPlanner.dispatch_opus_planner_acp(
        task_state,
        run,
        reservation,
        choice,
        brief,
        opts
      )
    else
      {:error, reason} ->
        {{:error, reason}, %{planner_model: "opus_5_5"}}
    end
  end

  defp run_selected_planner(task_state, run, _project, tasks, evidence, choice, opts) do
    acp_opts = Keyword.merge(task_state.acp_opts, Keyword.get(opts, :acp_opts, []))

    spec = %SessionSpec{
      session_id: "planner_#{run.id}_r#{run.current_plan_revision}_#{Validations.uuid7()}",
      run_id: run.id,
      role: :planner,
      allow_workspace_write: false,
      metadata: %{planner: choice.planner, based_on_revision: run.current_plan_revision}
    }

    case Client.start_session(spec, acp_opts) do
      {:ok, acp_pid, _caps} ->
        try do
          case Client.configure_session(acp_pid, choice.acp_target, 10_000, acp_opts) do
            {:ok, active_cfg} ->
              execute_haiku_planner_prompt(
                task_state,
                run,
                acp_pid,
                choice.planner,
                active_cfg,
                tasks,
                evidence,
                acp_opts,
                opts
              )

            {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
              # Never silently spend Opus on Haiku Max effort mismatch!
              case Policy.handle_effort_mismatch(
                     choice.planner,
                     mismatch,
                     run.effort_fallback_policy
                   ) do
                {:downgrade, decision} ->
                  OpusPlanner.persist_run_effort_mismatch!(
                    task_state.repo,
                    run.id,
                    decision.mismatch_payload,
                    :downgraded,
                    decision.badge
                  )

                  case Client.configure_session(acp_pid, decision.acp_target, 10_000, acp_opts) do
                    {:ok, down_cfg} ->
                      execute_haiku_planner_prompt(
                        task_state,
                        run,
                        acp_pid,
                        "haiku_5_5",
                        down_cfg,
                        tasks,
                        evidence,
                        acp_opts,
                        opts
                      )

                    {:error, err} ->
                      {{:error, err}, %{planner_model: "haiku_5_5"}}
                  end

                {:block_and_ask, decision} ->
                  OpusPlanner.persist_run_effort_mismatch!(
                    task_state.repo,
                    run.id,
                    decision.mismatch_payload,
                    :blocked,
                    nil
                  )

                  OpusPlanner.create_effort_mismatch_decision!(
                    task_state.repo,
                    task_state.dynamic_repo,
                    run.id,
                    nil,
                    choice.planner,
                    decision.mismatch_payload
                  )

                  {{:error, {:effort_mismatch_blocked, decision}},
                   %{planner_model: choice.planner}}
              end

            {:error, reason} ->
              {{:error, reason}, %{planner_model: choice.planner}}
          end
        after
          _ = Client.stop_session(acp_pid, :normal, acp_opts)
        end

      {:error, reason} ->
        {{:error, reason}, %{planner_model: choice.planner}}
    end
  end

  defp execute_haiku_planner_prompt(
         task_state,
         run,
         acp_pid,
         planner_model,
         active_cfg,
         tasks,
         evidence,
         acp_opts,
         opts
       ) do
    repo = task_state.repo

    est_micros =
      if planner_model == "haiku_max",
        do: @haiku_max_planner_est_micros,
        else: @haiku_planner_est_micros

    fresh_run = repo.get!(Run, run.id)

    if Budget.exceeds_credit_stop_cap?(fresh_run, est_micros) do
      now_utc = Validations.utc_now_usec()

      case Events.append_event(
             run.id,
             %{
               event_type: "paid_dispatch_stopped_credit_threshold",
               entity_type: "run",
               entity_id: run.id,
               actor: "run_server",
               occurred_at: now_utc,
               payload: %{
                 model_id: planner_model,
                 requested_estimate_micros: est_micros,
                 credits_reported_total_micros: fresh_run.credits_reported_total_micros,
                 credits_estimated_outstanding_micros:
                   fresh_run.credits_estimated_outstanding_micros,
                 effective_stop_cap_micros: Budget.effective_credit_stop_cap(fresh_run),
                 metering_delayed: fresh_run.metering_delayed
               }
             },
             repo: repo
           ) do
        {:ok, ev} -> Events.broadcast_after_commit(ev)
        _ -> :ok
      end

      {{:error, :credit_threshold_reached}, %{planner_model: planner_model}}
    else
      {:ok, _hold} =
        Budget.record_credit_estimate_hold(
          run.id,
          %{
            model_id: planner_model,
            effort_level: active_cfg.effort || "default",
            credits_micros: est_micros,
            metering_state: "estimated"
          },
          repo: repo,
          dynamic_repo: task_state.dynamic_repo
        )

      prompt =
        OpusPlanner.build_planner_prompt(
          fresh_run,
          tasks,
          evidence,
          task_state.pending_corrections,
          task_state.pending_followups
        )

      req = %PromptRequest{turn_id: "plan_#{fresh_run.current_plan_revision + 1}", prompt: prompt}

      case Client.send_prompt(acp_pid, req, acp_opts) do
        {:ok, %PromptResult{} = res} ->
          PlannerCredits.settle_planner_credits!(
            repo,
            fresh_run.id,
            planner_model,
            active_cfg.effort,
            est_micros,
            res.usage
          )

          OpusPlanner.apply_planner_reply(
            task_state,
            fresh_run,
            planner_model,
            active_cfg.effort,
            nil,
            res,
            opts
          )

        {:error, reason} ->
          # Failed turn before usage report: mark metering delayed so outstanding hold stays accounted for
          PlannerCredits.settle_planner_credits!(
            repo,
            fresh_run.id,
            planner_model,
            active_cfg.effort,
            est_micros,
            nil
          )

          {{:error, reason}, %{planner_model: planner_model}}
      end
    end
  end
end
