defmodule BeamWeb.RunLive.Snapshot do
  @moduledoc false
  alias BeamWeb.RunLive.Artifacts
  alias BeamWeb.RunLive.Presentation
  alias BeamWeb.RunLive.Telemetry
  import Ecto.Query
  alias Beam.Repo
  alias Beam.Runs
  alias Beam.Schemas.Run
  alias Beam.Schemas.TaskWriteReservation
  alias BeamWeb.NavHooks
  @max_events_in_memory 200
  use BeamWeb, :html

  def load_full_run_assigns(run_id) do
    case Runs.get_run_snapshot(run_id) do
      {:ok, {snapshot, snapshot_seq}} ->
        write_reservations =
          TaskWriteReservation
          |> where([r], r.run_id == ^run_id)
          |> order_by([r], asc: r.path_norm)
          |> Repo.all()
          |> Enum.group_by(& &1.task_id)

        reported_by_model = Telemetry.load_reported_credits_by_model(run_id)
        scheduler_status = Telemetry.safe_scheduler_status()

        {:ok,
         %{
           snapshot: snapshot,
           last_applied_seq: snapshot_seq,
           write_reservations_by_task: write_reservations,
           reported_credits_by_model: reported_by_model,
           scheduler_status: scheduler_status
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def reload_full_snapshot(socket) do
    case load_full_run_assigns(socket.assigns.run.id) do
      {:ok, run_assigns} ->
        socket
        |> apply_run_assigns(run_assigns)
        |> select_task_by_param(socket.assigns.selected_task_id)
        |> NavHooks.refresh_nav_assigns(socket.assigns.run.id)

      {:error, _} ->
        socket
    end
  end

  def apply_run_assigns(socket, %{
        snapshot: snap,
        last_applied_seq: last_seq,
        write_reservations_by_task: write_res_map,
        reported_credits_by_model: reported_by_model,
        scheduler_status: scheduler_status
      }) do
    run = snap.run
    tasks = snap.tasks
    dependencies = snap.dependencies
    attempts = snap.attempts
    evidence_items = snap.evidence_items
    pending_decisions = snap.pending_decisions
    plan_revisions = snap.plan_revisions
    budget_summary = snap.budget_summary

    events =
      snap.events
      |> Enum.uniq_by(& &1.seq)
      |> Enum.sort_by(& &1.seq)
      |> Enum.take(-@max_events_in_memory)

    dep_states =
      compute_dep_states(run, tasks, dependencies, attempts, evidence_items, pending_decisions)

    task_rows =
      build_task_rows(
        tasks,
        dependencies,
        dep_states,
        attempts,
        evidence_items,
        pending_decisions
      )

    effort_mismatch =
      Presentation.decode_effort_mismatch(run.effort_mismatch_json)

    blockers =
      BeamWeb.RunLive.Blockers.build_blockers(
        run,
        tasks,
        evidence_items,
        pending_decisions,
        budget_summary,
        effort_mismatch
      )

    continuing_tasks = Enum.filter(tasks, &(&1.status in ["ready", "claimed", "running"]))

    worker_metrics =
      Telemetry.compute_worker_metrics(tasks, attempts, plan_revisions)

    escalation_reasons =
      Telemetry.build_escalation_reasons(budget_summary.reservations, events)

    risk_reclassified? = Enum.any?(events, &(&1.event_type == "risk_reclassified"))
    run_pending_decisions_count = Enum.count(pending_decisions, &(&1.status == "pending"))

    has_permission_blockers? =
      Enum.any?(pending_decisions, &(&1.status in ["pending", "blocked_no_override"]))

    has_pending_effort_decision? =
      Enum.any?(
        pending_decisions,
        &(&1.status == "pending" and &1.decision_kind == "effort_mismatch_fallback")
      )

    socket
    |> assign(:run, run)
    |> assign(:project, snap.project)
    |> assign(:tasks, tasks)
    |> assign(:dependencies, dependencies)
    |> assign(:dep_states, dep_states)
    |> assign(:task_rows, task_rows)
    |> assign(:attempts, attempts)
    |> assign(:evidence_items, evidence_items)
    |> assign(:pending_decisions, pending_decisions)
    |> assign(:run_pending_decisions_count, run_pending_decisions_count)
    |> assign(:has_permission_blockers?, has_permission_blockers?)
    |> assign(:has_pending_effort_decision?, has_pending_effort_decision?)
    |> assign(:plan_revisions, plan_revisions)
    |> assign(:budget_summary, budget_summary)
    |> assign(:events, events)
    |> assign(:last_applied_seq, last_seq)
    |> assign(:write_reservations_by_task, write_res_map)
    |> assign(:reported_credits_by_model, reported_by_model)
    |> assign(:scheduler_status, scheduler_status)
    |> assign(:effort_mismatch, effort_mismatch)
    |> assign(:blockers, blockers)
    |> assign(:continuing_tasks, continuing_tasks)
    |> assign(:worker_metrics, worker_metrics)
    |> assign(:escalation_reasons, escalation_reasons)
    |> assign(:risk_reclassified?, risk_reclassified?)
    |> assign(:run_terminal?, run.status in Run.terminal_statuses())
  end

  def select_task_by_param(socket, nil) do
    socket
    |> assign(:selected_task_id, nil)
    |> assign(:selected_task, nil)
    |> assign(:selected_task_write_paths, [])
    |> assign(:selected_task_input_refs, [])
    |> assign(:selected_task_attempts, [])
    |> assign(:selected_task_evidence, [])
    |> assign(:selected_task_artifacts, [])
  end

  def select_task_by_param(socket, task_param) when is_binary(task_param) do
    task =
      Enum.find(socket.assigns.tasks, fn t ->
        t.id == task_param or t.logical_key == task_param
      end)

    case task do
      nil ->
        select_task_by_param(socket, nil)

      found ->
        write_paths =
          Artifacts.resolve_task_write_paths(
            found,
            socket.assigns.write_reservations_by_task
          )

        input_refs = Presentation.decode_json_list(found.input_refs_json)

        task_attempts =
          socket.assigns.attempts
          |> Enum.filter(&(&1.task_id == found.id))
          |> Enum.sort_by(& &1.attempt_number)

        task_evidence =
          socket.assigns.evidence_items
          |> Enum.filter(&(&1.task_id == found.id))

        task_artifacts =
          Artifacts.load_task_artifacts(socket.assigns.run.id, found.id)

        socket
        |> assign(:selected_task_id, found.id)
        |> assign(:selected_task, found)
        |> assign(:selected_task_write_paths, write_paths)
        |> assign(:selected_task_input_refs, input_refs)
        |> assign(:selected_task_attempts, task_attempts)
        |> assign(:selected_task_evidence, task_evidence)
        |> assign(:selected_task_artifacts, task_artifacts)
    end
  end

  # ---------------------------------------------------------------------------
  # Dependency State Evaluation (Matches Beam.Scheduler §3.4(a))
  # ---------------------------------------------------------------------------

  defp compute_dep_states(run, tasks, dependencies, attempts, evidence_items, pending_decisions) do
    task_by_id = Map.new(tasks, &{&1.id, &1})
    attempts_by_task = Enum.group_by(attempts, & &1.task_id)
    evidence_by_task = Enum.group_by(evidence_items, & &1.task_id)

    approval_blocked_task_ids =
      pending_decisions
      |> Enum.filter(&(&1.status in ["pending", "blocked_no_override"] and is_binary(&1.task_id)))
      |> MapSet.new(& &1.task_id)

    active_sha = run.candidate_commit_sha || run.head_commit_sha

    Map.new(dependencies, fn dep ->
      state =
        case Map.get(task_by_id, dep.depends_on_task_id) do
          nil ->
            "waiting"

          up ->
            evaluate_dependency_state(
              up,
              dep.satisfaction_mode,
              active_sha,
              Map.get(attempts_by_task, up.id, []),
              Map.get(evidence_by_task, up.id, []),
              approval_blocked_task_ids
            )
        end

      {{dep.task_id, dep.depends_on_task_id}, state}
    end)
  end

  defp evaluate_dependency_state(
         up,
         mode,
         active_sha,
         up_attempts,
         up_evidence,
         approval_blocked_ids
       ) do
    met? =
      case mode do
        "completed_confirmed" ->
          up.status == "completed" and up.finding_status == "accepted_confirmed"

        "completed_any_finding" ->
          up.status == "completed" and
            up.finding_status in ["accepted_confirmed", "accepted_unknown"]

        "integrated_edit" ->
          up.kind == "edit" and up.status == "completed" and
            Enum.any?(up_attempts, fn a ->
              a.outcome_status == "completed_valid" and is_binary(a.result_commit_sha)
            end)

        "reproduced_failure" ->
          up.kind == "reproduce" and up.status == "completed" and
            up.finding_status == "accepted_confirmed"

        "verified_candidate" ->
          up.kind == "verify" and up.status == "completed" and
            Enum.any?(up_evidence, fn ev ->
              ev.evidence_kind == "verification_check" and
                ev.applicability_status == "valid" and
                ev.assertions_passed == true and
                ev.commit_sha == active_sha
            end)

        "published" ->
          up.kind == "publish" and up.status == "completed"

        _ ->
          up.status == "completed"
      end

    cond do
      met? ->
        "met"

      up.status == "awaiting_approval" or MapSet.member?(approval_blocked_ids, up.id) ->
        "blocked: approval"

      up.finding_status == "accepted_unknown" or up.status in ["blocked", "failed"] ->
        "blocked: unknown"

      true ->
        "waiting"
    end
  end

  defp build_task_rows(
         tasks,
         dependencies,
         dep_states,
         attempts,
         evidence_items,
         pending_decisions
       ) do
    task_by_id = Map.new(tasks, &{&1.id, &1})
    deps_by_task = Enum.group_by(dependencies, & &1.task_id)
    attempts_by_task = Enum.group_by(attempts, & &1.task_id)
    evidence_by_task = Enum.group_by(evidence_items, & &1.task_id)

    decisions_by_task =
      pending_decisions
      |> Enum.filter(&(&1.status in ["pending", "blocked_no_override"] and is_binary(&1.task_id)))
      |> Enum.group_by(& &1.task_id)

    Enum.map(tasks, fn task ->
      t_deps =
        deps_by_task
        |> Map.get(task.id, [])
        |> Enum.map(fn dep ->
          up = Map.get(task_by_id, dep.depends_on_task_id)

          %{
            upstream_id: dep.depends_on_task_id,
            upstream_key: (up && up.logical_key) || dep.depends_on_task_id,
            satisfaction_mode: dep.satisfaction_mode,
            state: Map.get(dep_states, {task.id, dep.depends_on_task_id}, "waiting")
          }
        end)

      t_attempts =
        attempts_by_task
        |> Map.get(task.id, [])
        |> Enum.sort_by(& &1.attempt_number)

      t_evidence = Map.get(evidence_by_task, task.id, [])
      t_decisions = Map.get(decisions_by_task, task.id, [])

      %{
        task: task,
        dependencies: t_deps,
        latest_attempt: List.last(t_attempts),
        has_superseded_attempt?:
          Enum.any?(
            t_attempts,
            &(&1.outcome_status == "superseded" or not is_nil(&1.superseded_at))
          ),
        latest_evidence: List.last(t_evidence),
        active_decision: List.first(t_decisions)
      }
    end)
  end
end
