defmodule BeamWeb.RunLive.Blockers do
  @moduledoc false
  alias BeamWeb.RunLive.Presentation
  alias Beam.Schemas.Run
  alias BeamWeb.RunComponents
  use BeamWeb, :html

  def build_blockers(
        run,
        tasks,
        evidence_items,
        pending_decisions,
        budget_summary,
        effort_mismatch
      ) do
    []
    |> maybe_add_run_blocker_summary(run)
    |> maybe_add_effort_mismatch_blocker(effort_mismatch, pending_decisions)
    |> add_pending_decision_blockers(pending_decisions, run)
    |> maybe_add_missing_critical_review_blocker(run, budget_summary, pending_decisions)
    |> add_stalled_or_blocked_task_blockers(tasks, pending_decisions)
    |> add_unknown_evidence_blockers(tasks, evidence_items)
    |> maybe_add_credit_threshold_blocker(budget_summary)
  end

  defp maybe_add_run_blocker_summary(acc, %Run{blocker_summary: summary})
       when is_binary(summary) and summary != "" do
    acc ++
      [
        %{
          id: "run-blocker-summary",
          severity: :warn,
          kind: "blocked",
          badge: "blocker",
          title: "Run blocker reported",
          summary: summary,
          remediation: "Attach a newer sanitized snapshot or queue an operator correction.",
          actions: [
            %{label: "Attach newer snapshot", event: "toggle_snapshot_form", variant: :primary}
          ]
        }
      ]
  end

  defp maybe_add_run_blocker_summary(acc, _run), do: acc

  defp maybe_add_effort_mismatch_blocker(acc, nil, _pending_decisions), do: acc

  defp maybe_add_effort_mismatch_blocker(acc, mismatch, pending_decisions)
       when is_map(mismatch) do
    has_pending_effort_decision? =
      Enum.any?(pending_decisions, fn d ->
        d.status == "pending" and d.decision_kind == "effort_mismatch_fallback"
      end)

    if has_pending_effort_decision? do
      # Deduplicate: the matching pending effort_mismatch_fallback decision below
      # already carries the concrete approval/resolution CTA.
      acc
    else
      acc ++
        [
          %{
            id: "effort-mismatch-blocker",
            severity: :warn,
            kind: "effort_mismatch",
            badge: "effort_mismatch",
            title: "ACP reasoning effort mismatch (zero silent Opus spend)",
            summary:
              mismatch["message"] ||
                "Requested reasoning effort could not be verified on the active ACP session. Zero silent Opus turns were spent.",
            remediation:
              "Resolve the effort mismatch or confirm fallback policy before continuing.",
            actions: [
              %{
                label: "Resolve effort mismatch",
                event: "resolve_effort_mismatch",
                disable_with: "Resolving...",
                variant: :primary
              }
            ]
          }
        ]
    end
  end

  defp add_pending_decision_blockers(acc, decisions, run) do
    relevant = Enum.filter(decisions, &(&1.status in ["pending", "blocked_no_override"]))

    items =
      Enum.map(relevant, fn d ->
        blocked? = d.status == "blocked_no_override"

        actions =
          cond do
            blocked? ->
              [
                %{
                  label: "View blocked action →",
                  href: ~p"/runs/#{run.id}/permissions#blocked-decision-#{d.id}"
                },
                %{label: "Attach newer snapshot", event: "toggle_snapshot_form"}
              ]

            d.decision_kind == "human_critical_review" ->
              [
                %{
                  label: "Review & sign off →",
                  href: ~p"/runs/#{run.id}/review#publish-gates-section",
                  variant: :primary
                },
                %{
                  label: "Increase Opus budget (+1 turn)",
                  event: "increase_opus_budget",
                  disable_with: "Adding turn...",
                  confirm: "Approve +1 additional Opus turn for this run?"
                }
              ]

            d.decision_kind == "budget_increase" ->
              [
                %{
                  label: "Increase Opus budget (+1 turn)",
                  event: "increase_opus_budget",
                  disable_with: "Adding turn...",
                  confirm: "Approve +1 additional Opus turn for this run?",
                  variant: :primary
                }
              ]

            d.decision_kind == "effort_mismatch_fallback" ->
              [
                %{
                  label: "Resolve effort mismatch",
                  event: "resolve_effort_mismatch",
                  disable_with: "Resolving...",
                  variant: :primary
                },
                %{
                  label: "View request →",
                  href: ~p"/runs/#{run.id}/permissions#pending-decision-#{d.id}",
                  variant: :secondary
                }
              ]

            true ->
              [
                %{
                  label: "Review request →",
                  href: ~p"/runs/#{run.id}/permissions#pending-decision-#{d.id}"
                },
                %{label: "Attach newer snapshot", event: "toggle_snapshot_form"}
              ]
          end

        %{
          id: "decision-#{d.id}",
          severity: if(blocked?, do: :danger, else: :warn),
          kind: d.decision_kind,
          badge: d.status,
          title: decision_blocker_title(d),
          summary: Presentation.clean_backticks(d.exact_operation),
          remediation: Presentation.clean_backticks(d.blocker_remediation),
          actions: actions
        }
      end)

    acc ++ items
  end

  defp maybe_add_missing_critical_review_blocker(acc, run, budget_summary, pending_decisions) do
    already_listed? =
      Enum.any?(pending_decisions, fn d ->
        d.status == "pending" and d.decision_kind == "human_critical_review"
      end)

    if run.opus_final_review_required and not budget_summary.final_review_satisfied? and
         budget_summary.opus_turns_remaining == 0 and not already_listed? do
      active_sha = run.candidate_commit_sha || run.head_commit_sha

      acc ++
        [
          %{
            id: "critical-review-needed",
            severity: :danger,
            kind: "human_critical_review",
            badge: "critical_review",
            title: "Critical final review required (0 Opus turns remaining)",
            summary:
              "Candidate commit #{RunComponents.short_sha(active_sha)} requires Critical final review before publication and 0 Opus turns remain.",
            remediation:
              "Inspect diffs and checks on Review & Deliver to record explicit human Critical review, or approve +1 Opus turn.",
            actions: [
              %{
                label: "Review & sign off →",
                href: ~p"/runs/#{run.id}/review#publish-gates-section",
                variant: :primary
              },
              %{
                label: "Increase Opus budget (+1 turn)",
                event: "increase_opus_budget",
                disable_with: "Adding turn...",
                confirm: "Approve +1 additional Opus turn for this run?"
              }
            ]
          }
        ]
    else
      acc
    end
  end

  defp add_stalled_or_blocked_task_blockers(acc, tasks, pending_decisions) do
    decision_task_ids =
      pending_decisions
      |> Enum.filter(&(&1.status in ["pending", "blocked_no_override"] and is_binary(&1.task_id)))
      |> MapSet.new(& &1.task_id)

    stalled =
      Enum.filter(tasks, fn t ->
        (t.status == "blocked" or t.no_new_evidence_streak >= 2) and
          not MapSet.member?(decision_task_ids, t.id)
      end)

    items =
      Enum.map(stalled, fn t ->
        %{
          id: "task-blocked-#{t.id}",
          severity: :warn,
          kind: "task_blocked",
          badge: if(t.no_new_evidence_streak >= 2, do: "stalled", else: "blocked"),
          title: "Task #{t.logical_key} requires operator input",
          summary:
            if(t.no_new_evidence_streak >= 2,
              do:
                "Investigation stalled after #{t.no_new_evidence_streak} consecutive attempts with zero new verified evidence.",
              else: "Task #{t.logical_key} is blocked (finding status: #{t.finding_status})."
            ),
          remediation:
            "Attach a newer sanitized snapshot or queue an operator correction to unblock downstream work.",
          actions: [
            %{label: "Attach newer snapshot", event: "toggle_snapshot_form", variant: :primary}
          ]
        }
      end)

    acc ++ items
  end

  defp add_unknown_evidence_blockers(acc, tasks, evidence_items) do
    task_by_id = Map.new(tasks, &{&1.id, &1})

    all_unknowns =
      Enum.filter(
        evidence_items,
        &(&1.certainty == "unknown" and &1.applicability_status == "valid")
      )

    shown_unknowns = Enum.take(all_unknowns, 3)
    remaining_count = length(all_unknowns) - length(shown_unknowns)

    items =
      Enum.map(shown_unknowns, fn ev ->
        task = Map.get(task_by_id, ev.task_id)
        key = (task && task.logical_key) || "investigation"

        %{
          id: "unknown-evidence-#{ev.id}",
          severity: :warn,
          kind: "accepted_unknown",
          badge: "accepted_unknown",
          title: "Unconfirmed evidence in #{key} blocks strict confirmation",
          summary: ev.summary_redacted,
          remediation:
            ev.uncertainty_notes ||
              "Attach a newer sanitized snapshot or authorize a scoped read-only repository check.",
          actions: [
            %{label: "Attach newer snapshot", event: "toggle_snapshot_form", variant: :primary}
          ]
        }
      end)

    overflow =
      if remaining_count > 0 do
        [
          %{
            id: "unknown-evidence-overflow",
            severity: :warn,
            kind: "accepted_unknown",
            badge: "accepted_unknown",
            title:
              "+#{remaining_count} more unconfirmed evidence #{if remaining_count == 1, do: "item", else: "items"}",
            summary:
              "#{remaining_count} additional unconfirmed evidence #{if remaining_count == 1, do: "finding blocks", else: "findings block"} strict confirmation. Open individual tasks in the list or graph below to inspect each uncertainty note.",
            remediation:
              "Attach updated sanitized snapshots or resolve each task's missing evidence.",
            actions: [
              %{label: "Attach newer snapshot", event: "toggle_snapshot_form"}
            ]
          }
        ]
      else
        []
      end

    acc ++ items ++ overflow
  end

  defp maybe_add_credit_threshold_blocker(acc, budget_summary) do
    if budget_summary.credit_threshold_reached? do
      acc ++
        [
          %{
            id: "credit-threshold-reached",
            severity: :danger,
            kind: "credit_threshold",
            badge: "credit_limit",
            title: "Paid dispatches halted at spending threshold",
            summary:
              "Reported + outstanding estimates (#{RunComponents.format_credits(budget_summary.credits_projected_total_micros)}) reached the effective cap (#{RunComponents.format_credits(budget_summary.effective_credit_stop_cap_micros)}).",
            remediation:
              "Wait for delayed provider usage to settle or review completed findings before cancelling.",
            actions: []
          }
        ]
    else
      acc
    end
  end

  defp decision_blocker_title(%{status: "blocked_no_override", check_name: check})
       when is_binary(check),
       do: "Policy blocked check #{check} (no override)"

  defp decision_blocker_title(%{status: "blocked_no_override"}),
    do: "Action prohibited by policy (no override)"

  defp decision_blocker_title(%{decision_kind: "test_access_fetch", check_name: check})
       when is_binary(check),
       do: "Approval needed for scoped read-only fetch (#{check})"

  defp decision_blocker_title(%{decision_kind: "human_critical_review"}),
    do: "Human Critical review required for exact candidate commit"

  defp decision_blocker_title(%{decision_kind: kind}),
    do: "Pending operator decision (#{RunComponents.format_blocker_atom(kind)})"
end
