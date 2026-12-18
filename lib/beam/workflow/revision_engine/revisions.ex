defmodule Beam.Workflow.RevisionEngine.Revisions do
  @moduledoc false
  alias Beam.Workflow.RevisionEngine.Admission
  alias Beam.Workflow.RevisionEngine.Decisions
  alias Beam.Workflow.RevisionEngine.RevisionContext
  alias Beam.Workflow.RevisionEngine.VerificationOps
  import Ecto.Query
  alias Beam.Approvals
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Schemas.PlanRevision
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def persist_accepted_revision(
        repo,
        run,
        project,
        existing_tasks,
        validated,
        planner_model,
        planner_effort,
        actor,
        now_utc,
        now_iso,
        opts
      ) do
    proposal = validated.proposal
    new_rev_num = run.current_plan_revision + 1

    kind =
      RevisionContext.resolve_revision_kind(
        opts,
        proposal.based_on_revision
      )

    rev =
      %PlanRevision{}
      |> PlanRevision.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        revision_number: new_rev_num,
        based_on_revision: proposal.based_on_revision,
        kind: kind,
        planner_model: planner_model,
        planner_effort: planner_effort,
        reason: proposal.reason,
        requested_workers: proposal.requested_workers || 1,
        worker_profile: proposal.worker_profile,
        proposal_json: proposal.raw_json,
        operations_summary_json: Jason.encode!(validated.operations_summary),
        budget_reservation_id: Keyword.get(opts, :budget_reservation_id),
        status: "accepted",
        created_at: now_utc
      })
      |> repo.insert!()

    # Advance current_plan_revision only — NEVER touch opus_turn_allowance or counters!
    repo.query!(
      "UPDATE runs SET current_plan_revision = ?1, updated_at = ?2 WHERE id = ?3",
      [new_rev_num, now_iso, run.id]
    )

    events = []

    # 1. Supersede tasks & mark live attempts superseded (unrelated tasks untouched!)
    {cancelled_attempts, supersede_events} =
      apply_supersessions!(
        repo,
        run,
        validated.superseded_tasks,
        new_rev_num,
        actor,
        now_utc,
        now_iso
      )

    events = events ++ supersede_events

    # 2. Insert admitted tasks & write reservations (ONLY for edit tasks)
    existing_key_to_id = Map.new(existing_tasks, &{&1.logical_key, &1.id})

    {inserted_tasks, key_to_id, task_decisions, task_decision_events} =
      Admission.insert_admitted_tasks!(
        repo,
        run,
        project,
        rev,
        validated.admitted_tasks,
        existing_key_to_id,
        actor,
        now_utc
      )

    events = events ++ task_decision_events

    # Include alias for skipped duplicates so dependent tasks can reference existing keys
    dup_aliases =
      Map.new(validated.skipped_duplicates, fn d ->
        {d.proposed_logical_key, d.existing_task_id}
      end)

    full_ref_to_id =
      existing_key_to_id
      |> Map.merge(key_to_id)
      |> Map.merge(dup_aliases)
      |> Map.merge(Map.new(existing_tasks, &{&1.id, &1.id}))

    # 3. Insert dependencies (new tasks + explicit add_dependency) & invalidate affected pending decisions
    inserted_deps =
      Admission.insert_dependencies!(
        repo,
        run.id,
        validated.new_dependencies,
        full_ref_to_id,
        new_rev_num,
        now_utc,
        now_iso
      )

    # 4. Handle require_evidence freshness sweeps
    Admission.apply_require_evidence!(
      repo,
      run.id,
      validated.require_evidence_ops,
      full_ref_to_id,
      now_utc,
      now_iso
    )

    # 4b. Materialize request_verification ops into verify tasks & policy decisions
    {verify_tasks, verify_deps, verify_decisions, verify_events} =
      VerificationOps.apply_verification_ops!(
        repo,
        run,
        project,
        rev,
        validated.verification_ops,
        full_ref_to_id,
        existing_tasks ++ inserted_tasks,
        new_rev_num,
        actor,
        now_utc
      )

    events = events ++ verify_events

    # 5. Handle request_test_access policy decisions (:approval_needed / :blocked)
    {access_decisions, access_events} =
      VerificationOps.apply_test_access_ops!(
        repo,
        run,
        project,
        validated.test_access_ops,
        full_ref_to_id,
        actor,
        now_utc,
        now_iso
      )

    events = events ++ access_events

    # 6. Handle escalate operations (read-only Opus eligibility check or human_blocker; no orphaned reserved turns)
    {escalate_results, escalate_events} =
      Decisions.apply_escalate_ops!(
        repo,
        run,
        validated.escalate_ops,
        actor,
        now_utc
      )

    events = events ++ escalate_events

    # 7. Handle inline complete_task operations
    {completion_results, completion_events} =
      Decisions.apply_complete_task_ops!(
        repo,
        validated.complete_task_ops,
        actor,
        now_utc,
        now_iso,
        opts
      )

    events = events ++ completion_events

    # 8. Emit duplicate_task_rejected audit events for skipped batch duplicates
    dup_events =
      Enum.map(validated.skipped_duplicates, fn dup ->
        Events.append_event!(
          run.id,
          %{
            event_type: "duplicate_task_rejected",
            entity_type: "plan_revision",
            entity_id: rev.id,
            actor: actor,
            occurred_at: now_utc,
            payload: %{
              plan_revision_id: rev.id,
              proposed_logical_key: dup.proposed_logical_key,
              existing_task_id: dup.existing_task_id,
              existing_logical_key: dup.existing_logical_key,
              query_fingerprint: dup.query_fingerprint
            }
          },
          repo: repo
        )
      end)

    all_inserted_tasks = inserted_tasks ++ verify_tasks

    # 9. Emit plan_revision_accepted
    accepted_event =
      Events.append_event!(
        run.id,
        %{
          event_type: "plan_revision_accepted",
          entity_type: "plan_revision",
          entity_id: rev.id,
          actor: actor,
          occurred_at: now_utc,
          payload: %{
            plan_revision_id: rev.id,
            revision_number: new_rev_num,
            based_on_revision: proposal.based_on_revision,
            planner_model: planner_model,
            planner_effort: planner_effort,
            admitted_task_count: length(all_inserted_tasks),
            skipped_duplicate_count: length(validated.skipped_duplicates),
            superseded_task_count: length(validated.superseded_tasks),
            requested_workers: proposal.requested_workers
          }
        },
        repo: repo
      )

    all_events = events ++ dup_events ++ [accepted_event]

    result = %{
      plan_revision: rev,
      revision_number: new_rev_num,
      tasks: all_inserted_tasks,
      dependencies: inserted_deps ++ verify_deps,
      skipped_duplicates: validated.skipped_duplicates,
      superseded_tasks: validated.superseded_tasks,
      cancelled_attempt_ids: cancelled_attempts,
      pending_decisions: task_decisions ++ verify_decisions ++ access_decisions,
      escalations: escalate_results,
      completions: completion_results,
      events: all_events
    }

    {:ok, {:accepted, result, all_events}}
  end

  defp apply_supersessions!(_repo, _run, [], _new_rev, _actor, _now_utc, _now_iso), do: {[], []}

  defp apply_supersessions!(repo, run, superseded_tasks, new_rev, actor, now_utc, now_iso) do
    Enum.reduce(superseded_tasks, {[], []}, fn task, {cancelled_acc, ev_acc} ->
      live_attempts =
        TaskAttempt
        |> where([a], a.task_id == ^task.id and a.outcome_status == "in_progress")
        |> repo.all()

      for att <- live_attempts do
        repo.query!(
          """
          UPDATE task_attempts
          SET outcome_status = 'superseded',
              superseded_at = ?1,
              finished_at = COALESCE(finished_at, ?1)
          WHERE id = ?2
          """,
          [now_iso, att.id]
        )

        # Release unsettled credit estimate holds for superseded attempts
        {:ok, _} = Budget.release_attempt_estimate_holds(repo, run.id, att.id, now_utc: now_utc)
      end

      repo.query!(
        """
        UPDATE tasks
        SET status = 'superseded',
            superseded_by_revision = ?1,
            active_attempt_id = NULL,
            updated_at = ?2
        WHERE id = ?3
        """,
        [new_rev, now_iso, task.id]
      )

      repo.query!(
        "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
        [now_iso, task.id]
      )

      inv_events =
        case Approvals.invalidate_for_drift(run.id, :task_superseded,
               task_id: task.id,
               actor: actor,
               now_utc: now_utc,
               broadcast: false,
               repo: repo
             ) do
          {:ok, %{events: evs}} -> evs
          _ -> []
        end

      ev =
        Events.append_event!(
          run.id,
          %{
            event_type: "task_superseded",
            entity_type: "task",
            entity_id: task.id,
            actor: actor,
            occurred_at: now_utc,
            payload: %{
              task_id: task.id,
              logical_key: task.logical_key,
              superseded_by_revision: new_rev,
              superseded_attempt_ids: Enum.map(live_attempts, & &1.id)
            }
          },
          repo: repo
        )

      {cancelled_acc ++ Enum.map(live_attempts, & &1.id), ev_acc ++ inv_events ++ [ev]}
    end)
  end
end
