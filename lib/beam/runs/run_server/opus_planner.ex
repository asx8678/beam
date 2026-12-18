defmodule Beam.Runs.RunServer.OpusPlanner do
  @moduledoc false
  alias Beam.Runs.RunServer.PlannerCredits
  import Ecto.Query
  alias Beam.Approvals
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.ACP.Client
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Client.SessionSpec
  alias Beam.Routing.Policy
  alias Beam.Routing.RiskEngine
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  alias Beam.Workflow.RevisionEngine

  def dispatch_opus_planner_acp(task_state, run, reservation, choice, brief, opts) do
    acp_opts = Keyword.merge(task_state.acp_opts, Keyword.get(opts, :acp_opts, []))

    spec = %SessionSpec{
      session_id: "opus_planner_#{reservation.id}",
      run_id: run.id,
      role: :planner,
      allow_workspace_write: false,
      metadata: %{
        planner: "opus_5_5",
        reservation_id: reservation.id,
        purpose: reservation.purpose
      }
    }

    case Client.start_session(spec, acp_opts) do
      {:ok, acp_pid, _caps} ->
        try do
          case Client.configure_session(acp_pid, choice.acp_target, 10_000, acp_opts) do
            {:ok, active_cfg} ->
              case Budget.mark_turn_dispatched(reservation.id,
                     verified_effort: active_cfg.effort,
                     brief_sha256: brief.brief_sha256,
                     repo: task_state.repo,
                     dynamic_repo: task_state.dynamic_repo
                   ) do
                {:ok, _} ->
                  req = %PromptRequest{
                    turn_id: "opus_turn_#{reservation.id}",
                    prompt: brief.text,
                    brief_sha256: brief.brief_sha256
                  }

                  case Client.send_prompt(acp_pid, req, acp_opts) do
                    {:ok, %PromptResult{} = res} ->
                      approved? = is_map(res.structured) and res.structured["approved"] == true

                      _ =
                        Budget.complete_opus_turn(
                          reservation.id,
                          %{
                            usage: res.usage,
                            approved: approved?,
                            candidate_commit_sha: run.candidate_commit_sha || run.head_commit_sha,
                            verified_effort: active_cfg.effort
                          },
                          repo: task_state.repo,
                          dynamic_repo: task_state.dynamic_repo
                        )

                      if reservation.purpose == "final_review" and
                           not PlannerCredits.has_proposal_payload?(res.structured) do
                        {{:ok,
                          %{
                            planner: "opus_5_5",
                            purpose: "final_review",
                            approved: approved?,
                            reservation: reservation,
                            result: res
                          }}, %{planner_model: "opus_5_5"}}
                      else
                        apply_planner_reply(
                          task_state,
                          run,
                          "opus_5_5",
                          active_cfg.effort,
                          reservation.id,
                          res,
                          opts
                        )
                      end

                    {:error, {:transport_dropped, reason}} ->
                      _ =
                        Budget.mark_turn_uncertain(reservation.id,
                          reason: reason,
                          repo: task_state.repo,
                          dynamic_repo: task_state.dynamic_repo
                        )

                      {{:error, {:opus_delivery_uncertain, reason}}, %{planner_model: "opus_5_5"}}

                    {:error, reason} ->
                      _ =
                        Budget.mark_turn_uncertain(reservation.id,
                          reason: reason,
                          repo: task_state.repo,
                          dynamic_repo: task_state.dynamic_repo
                        )

                      {{:error, {:opus_delivery_uncertain, reason}}, %{planner_model: "opus_5_5"}}
                  end

                {:error, reason} ->
                  {{:error, reason}, %{planner_model: "opus_5_5"}}
              end

            {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
              _ =
                Budget.release_unused_reservation(reservation.id,
                  reason: "opus_effort_mismatch",
                  effort_mismatch: mismatch,
                  repo: task_state.repo,
                  dynamic_repo: task_state.dynamic_repo
                )

              {:block_and_ask, decision} =
                Policy.handle_effort_mismatch("opus_5_5", mismatch, run.effort_fallback_policy)

              create_effort_mismatch_decision!(
                task_state.repo,
                task_state.dynamic_repo,
                run.id,
                nil,
                "opus_5_5",
                decision.mismatch_payload
              )

              {{:error, {:effort_mismatch_blocked, decision}}, %{planner_model: "opus_5_5"}}

            {:error, reason} ->
              _ =
                Budget.release_unused_reservation(reservation.id,
                  reason: inspect(reason),
                  repo: task_state.repo,
                  dynamic_repo: task_state.dynamic_repo
                )

              {{:error, reason}, %{planner_model: "opus_5_5"}}
          end
        after
          _ = Client.stop_session(acp_pid, :normal, acp_opts)
        end

      {:error, reason} ->
        _ =
          Budget.release_unused_reservation(reservation.id,
            reason: inspect(reason),
            repo: task_state.repo,
            dynamic_repo: task_state.dynamic_repo
          )

        {{:error, reason}, %{planner_model: "opus_5_5"}}
    end
  end

  def apply_planner_reply(
        task_state,
        run,
        planner_model,
        effort,
        budget_reservation_id,
        %PromptResult{} = res,
        opts
      ) do
    raw_proposal =
      cond do
        is_map(res.structured) -> res.structured
        is_binary(res.text) -> res.text
        true -> %{}
      end

    case RevisionEngine.apply_proposal(
           run.id,
           raw_proposal,
           repo: task_state.repo,
           dynamic_repo: task_state.dynamic_repo,
           planner_model: planner_model,
           planner_effort: effort,
           budget_reservation_id: budget_reservation_id,
           runner_capabilities: Keyword.get(opts, :runner_capabilities),
           validator_opts: Keyword.get(opts, :validator_opts, [])
         ) do
      {:ok, rev_result} ->
        update_run_active_planner!(task_state.repo, run.id, planner_model, effort)

        {{:ok, Map.put(rev_result, :planner_model, planner_model)},
         %{planner_model: planner_model}}

      {:error, err} ->
        {{:error, err}, %{planner_model: planner_model}}
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  def reserve_for_planner(
        run_id,
        decision_id,
        purpose,
        active_sha,
        brief_sha,
        repo,
        dynamic_repo
      ) do
    case Budget.reserve_opus_turn(
           run_id,
           decision_id,
           purpose,
           candidate_commit_sha: active_sha,
           brief_sha256: brief_sha,
           repo: repo,
           dynamic_repo: dynamic_repo
         ) do
      {:ok, %BudgetReservation{status: "reserved"} = res} ->
        {:ok, res}

      {:ok, :idempotent_existing, %BudgetReservation{status: "reserved"} = res} ->
        {:ok, res}

      {:ok, :idempotent_existing, %BudgetReservation{status: other_status}} ->
        {:error, {:reservation_already_consumed, other_status}}

      {:ok, %BudgetReservation{status: other_status}} ->
        {:error, {:reservation_already_consumed, other_status}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def maybe_reassess_risk(repo, run, project, tasks, evidence, opts) do
    paths =
      tasks
      |> Enum.flat_map(fn t ->
        case Jason.decode(t.write_paths_json || "[]") do
          {:ok, list} when is_list(list) -> list
          _ -> []
        end
      end)
      |> Kernel.++(Keyword.get(opts, :paths, []))

    ctx = %{
      goal: run.goal,
      paths: paths,
      affected_systems: Keyword.get(opts, :affected_systems, []),
      findings: Enum.map(evidence, & &1.summary_redacted),
      proposed_risk: Keyword.get(opts, :proposed_risk)
    }

    reassessment = RiskEngine.reassess(run.risk_category, project, ctx)

    if reassessment.elevated? do
      case Budget.reclassify_risk(run.id, reassessment.risk_category,
             reason: reassessment.reason_summary,
             repo: repo
           ) do
        {:ok, updated} -> updated
        _ -> run
      end
    else
      run
    end
  end

  def build_planner_prompt(run, tasks, evidence, corrections, followups) do
    task_lines =
      Enum.map_join(tasks, "\n", fn t ->
        "- #{t.logical_key} [#{t.kind}] status=#{t.status} finding=#{t.finding_status}: #{t.objective}"
      end)

    ev_lines =
      Enum.map_join(evidence, "\n", fn e ->
        "- [#{e.certainty}] #{e.summary_redacted} (#{e.source_ref})"
      end)

    corr_lines =
      Enum.map_join(corrections, "\n", fn c ->
        "- #{Redactor.redact(inspect(c))}"
      end)

    followup_lines =
      Enum.map_join(followups, "\n", fn f ->
        "- #{Redactor.redact(inspect(f))}"
      end)

    """
    ## Planner Turn (based_on_revision=#{run.current_plan_revision}, mode=#{run.mode}, read_only=#{run.read_only_mode})
    Goal: #{Redactor.redact(run.goal)}

    ### Existing Tasks
    #{if task_lines == "", do: "None.", else: task_lines}

    ### Verified Evidence
    #{if ev_lines == "", do: "None.", else: ev_lines}

    ### Proposed Follow-Ups From Completed Workers
    #{if followup_lines == "", do: "None.", else: followup_lines}

    ### Queued Operator Corrections
    #{if corr_lines == "", do: "None.", else: corr_lines}

    Respond with a valid JSON proposal containing based_on_revision=#{run.current_plan_revision}.
    """
    |> String.trim()
  end

  defp update_run_active_planner!(repo, run_id, planner, effort) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.query!(
      """
      UPDATE runs
      SET active_planner = ?1,
          active_effort = ?2,
          status = CASE WHEN status IN ('initializing', 'planning') THEN 'running' ELSE status END,
          updated_at = ?3
      WHERE id = ?4
      """,
      [planner, effort, now_iso, run_id]
    )
  end

  def persist_run_effort_mismatch!(repo, run_id, mismatch_payload, action, badge) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)

    payload =
      Map.merge(mismatch_payload, %{"fallback_action" => to_string(action), "badge" => badge})

    json = payload |> Redactor.redact() |> Jason.encode!()

    case repo.transaction(
           fn ->
             repo.query!(
               "UPDATE runs SET effort_mismatch_json = ?1, updated_at = ?2 WHERE id = ?3",
               [json, now_iso, run_id]
             )

             Events.append_event!(
               run_id,
               %{
                 event_type: "effort_mismatch_detected",
                 entity_type: "run",
                 entity_id: run_id,
                 actor: "run_server",
                 occurred_at: now_utc,
                 payload: payload
               },
               repo: repo
             )
           end,
           mode: :immediate
         ) do
      {:ok, ev} -> Events.broadcast_after_commit(ev)
      _ -> :ok
    end
  end

  def create_effort_mismatch_decision!(
        repo,
        _dynamic_repo,
        run_id,
        task_id,
        planner_model,
        mismatch_payload
      ) do
    attrs = %{
      run_id: run_id,
      task_id: task_id,
      decision_kind: "effort_mismatch_fallback",
      action_type: "effort_mismatch_fallback",
      resource_canonical: Map.put(mismatch_payload, "planner_model", planner_model),
      exact_operation:
        "Resolve ACP effort mismatch for #{planner_model} (approve downgrade to Haiku standard or deny)",
      what_leaves_machine:
        "Nothing leaves the local machine; updates local effort fallback policy.",
      what_test_receives: "No test execution; clears mismatch blocker and unblocks work.",
      agent_rationale:
        "Requested effort was not verified by Kiro ACP; awaiting operator approval (never silently spends Opus)."
    }

    _ = Approvals.create_request(attrs, repo: repo)
    :ok
  rescue
    _ -> :ok
  end

  def ensure_human_critical_review_decision!(repo, %Run{} = run) do
    active_sha = run.candidate_commit_sha || run.head_commit_sha

    existing? =
      PendingDecision
      |> where(
        [d],
        d.run_id == ^run.id and
          d.decision_kind == "human_critical_review" and
          d.status == "pending" and
          d.candidate_commit_sha == ^active_sha
      )
      |> repo.exists?()

    if not existing? do
      _ =
        Approvals.create_request(
          %{
            run_id: run.id,
            decision_kind: "human_critical_review",
            action_type: "human_critical_review",
            resource_canonical: %{
              "kind" => "human_critical_review",
              "run_id" => run.id,
              "candidate_commit_sha" => active_sha
            },
            exact_operation:
              "Record explicit human Critical final review for commit #{active_sha} (or increase Opus budget by +1 turn)",
            what_leaves_machine:
              "Nothing leaves the local machine; records local operator sign-off.",
            what_test_receives:
              "No test execution; sets human_critical_review_candidate_sha on the run.",
            agent_rationale:
              "Critical run completed all tasks with 0 remaining Opus turns; human Critical review or +1 Opus turn is required."
          },
          repo: repo
        )
    end

    :ok
  rescue
    _ -> :ok
  end
end
