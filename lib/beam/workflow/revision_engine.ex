defmodule Beam.Workflow.RevisionEngine do
  @moduledoc """
  Atomic SQLite `BEGIN IMMEDIATE` workflow revision and task-completion engine
  (`IMPLEMENTATION_PLAN.md` §4.4, M3/M5).

  Guarantees:
  - Accepted proposals/amendments commit `plan_revisions`, `tasks`,
    `task_dependencies`, `task_write_reservations`, `pending_decisions`,
    superseded attempt markings, and `run_events` in ONE atomic transaction.
  - Rejected proposals persist an audit `plan_revisions` row with
    `revision_number: nil`, `status: "rejected"`, and `plan_revision_rejected`
    (plus `duplicate_task_rejected` when applicable) without mutating the DAG.
  - Superseding tasks marks their live attempts with `superseded_at`, keeping
    unrelated running tasks undisturbed, preserving original
    `opus_turn_allowance` and unaffected `evidence_items`, and causing any late
    results from superseded attempts to record `outcome_status = 'late_ignored'`
    with zero state or evidence mutation.
  """

  import Ecto.Query

  alias Beam.{Budget, Events, Redactor, Repo}
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Sandbox.Policy.PolicyDecision

  alias Beam.Schemas.{
    EvidenceItem,
    PendingDecision,
    PlanRevision,
    Project,
    Run,
    Task,
    TaskAttempt,
    TaskDependency,
    TaskWriteReservation,
    Validations
  }

  alias Beam.Workflow.{LoopGuard, Validator}

  @max_summary_bytes 16_384
  @default_decision_ttl_sec 300

  @doc """
  Validates and atomically applies an initial proposal or runtime amendment to
  `run_id` inside ONE SQLite `BEGIN IMMEDIATE` transaction.

  Options:
  - `:planner_model` — `"haiku_5_5" | "haiku_max" | "opus_5_5" | "operator" | "system"` (default `"haiku_max"`)
  - `:planner_effort` — effort string (default `"default"` or `"max"` for `haiku_max`)
  - `:kind` — `"initial" | "amendment" | "user_correction" | "system_replan"`
  - `:budget_reservation_id` — optional linked Opus reservation UUID
  - `:actor` — audit actor string (default `planner_model`)
  - `:now_utc` — `%DateTime{}` override for deterministic tests
  - `:repo`, `:dynamic_repo`, `:broadcast` (default `true`)
  - `:runner_capabilities` — forwarded to `Sandbox.Policy` during validation
  - `:validator_opts` — keyword options forwarded to `Validator.validate/3`
  """
  @spec apply_proposal(String.t(), String.t() | map(), keyword()) ::
          {:ok, map()} | {:error, map() | term()}
  def apply_proposal(run_id, raw_proposal, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      planner_model = opts |> Keyword.get(:planner_model, "haiku_max") |> to_string()
      default_effort = default_effort_for_planner(planner_model)
      planner_effort = opts |> Keyword.get(:planner_effort, default_effort) |> to_string()
      actor = opts |> Keyword.get(:actor, planner_model) |> to_string()

      tx_res =
        run_in_immediate_tx(repo, fn ->
          case repo.get(Run, run_id) do
            nil ->
              {:error, :run_not_found}

            %Run{} = run ->
              project = repo.get!(Project, run.project_id)

              tasks =
                Task
                |> where([t], t.run_id == ^run_id)
                |> order_by([t], asc: t.inserted_at)
                |> repo.all()

              deps =
                TaskDependency
                |> where([d], d.run_id == ^run_id)
                |> repo.all()

              val_opts =
                opts
                |> Keyword.get(:validator_opts, [])
                |> Keyword.put_new(:now_utc, now_utc)
                |> maybe_put_kw(:runner_capabilities, Keyword.get(opts, :runner_capabilities))

              state = %{run: run, project: project, tasks: tasks, dependencies: deps}

              case Validator.validate(raw_proposal, state, val_opts) do
                {:error, err} ->
                  persist_rejected_revision(
                    repo,
                    run,
                    raw_proposal,
                    err,
                    planner_model,
                    planner_effort,
                    actor,
                    now_utc,
                    opts
                  )

                {:ok, validated} ->
                  persist_accepted_revision(
                    repo,
                    run,
                    project,
                    tasks,
                    validated,
                    planner_model,
                    planner_effort,
                    actor,
                    now_utc,
                    now_iso,
                    opts
                  )
              end
          end
        end)

      case tx_res do
        {:ok, {:accepted, result, events}} ->
          maybe_broadcast(repo, broadcast?, events)
          {:ok, result}

        {:ok, {:rejected, err, events}} ->
          maybe_broadcast(repo, broadcast?, events)
          {:error, err}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  @doc """
  Records a worker task completion (or late result from a superseded attempt)
  atomically inside `BEGIN IMMEDIATE`.

  If `attempt_id != task.active_attempt_id` OR `attempt.outcome_status != "in_progress"`
  OR `attempt.superseded_at != nil`:
  - Marks the attempt `outcome_status = 'late_ignored'`
  - Emits `late_result_ignored`
  - Performs **zero** task or evidence mutations and returns `{:ok, :late_ignored, attempt}`.

  Otherwise:
  - Redacts and persists cited `evidence_items` (enforcing the 16 KiB summary cap)
  - Updates `tasks.status`, `tasks.finding_status` (`accepted_confirmed` or
    `accepted_unknown`), `tasks.no_new_evidence_streak` (blocking via
    `LoopGuard.evaluate_stall/3` if stalled), and clears `tasks.active_attempt_id`
  - Emits `task_completed` (or `task_stalled`) and broadcasts post-commit.
  """
  @spec record_task_completion(String.t(), String.t(), map(), keyword()) ::
          {:ok, map()} | {:ok, :late_ignored, TaskAttempt.t()} | {:error, term()}
  def record_task_completion(task_id, attempt_id, completion, opts \\ [])
      when is_binary(task_id) and is_binary(attempt_id) and is_map(completion) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      actor = opts |> Keyword.get(:actor, "worker") |> to_string()

      tx_res =
        run_in_immediate_tx(repo, fn ->
          do_record_task_completion(repo, task_id, attempt_id, completion, actor, now_utc, now_iso, opts)
        end)

      case tx_res do
        {:ok, {:late_ignored, attempt, events}} ->
          maybe_broadcast(repo, broadcast?, events)
          {:ok, :late_ignored, attempt}

        {:ok, {:recorded, result, events}} ->
          maybe_broadcast(repo, broadcast?, events)
          {:ok, result}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Rejected Revision Persistence
  # ---------------------------------------------------------------------------

  defp persist_rejected_revision(repo, run, raw_proposal, err, planner_model, planner_effort, actor, now_utc, opts) do
    based_on = extract_based_on_revision(raw_proposal, run.current_plan_revision)
    proposal_json = encode_raw_proposal(raw_proposal)
    kind = resolve_revision_kind(opts, based_on)

    rev =
      %PlanRevision{}
      |> PlanRevision.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        revision_number: nil,
        based_on_revision: based_on,
        kind: kind,
        planner_model: planner_model,
        planner_effort: planner_effort,
        reason: err.reason,
        requested_workers: 0,
        proposal_json: proposal_json,
        operations_summary_json: "[]",
        budget_reservation_id: Keyword.get(opts, :budget_reservation_id),
        status: "rejected",
        rejection_reason: "#{err.code}: #{err.reason}",
        created_at: now_utc
      })
      |> repo.insert!()

    dup_events =
      if err.code == :duplicate_task_rejected do
        [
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
                duplicates: Map.get(err.details, :duplicates, [])
              }
            },
            repo: repo
          )
        ]
      else
        []
      end

    rej_event =
      Events.append_event!(
        run.id,
        %{
          event_type: "plan_revision_rejected",
          entity_type: "plan_revision",
          entity_id: rev.id,
          actor: actor,
          occurred_at: now_utc,
          payload: %{
            plan_revision_id: rev.id,
            based_on_revision: based_on,
            current_plan_revision: run.current_plan_revision,
            code: to_string(err.code),
            reason: err.reason
          }
        },
        repo: repo
      )

    {:ok, {:rejected, Map.put(err, :plan_revision_id, rev.id), dup_events ++ [rej_event]}}
  end

  # ---------------------------------------------------------------------------
  # Accepted Revision Atomic Commit
  # ---------------------------------------------------------------------------

  defp persist_accepted_revision(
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
    kind = resolve_revision_kind(opts, proposal.based_on_revision)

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
      apply_supersessions!(repo, run, validated.superseded_tasks, new_rev_num, actor, now_utc, now_iso)

    events = events ++ supersede_events

    # 2. Insert admitted tasks & write reservations (ONLY for edit tasks)
    existing_key_to_id = Map.new(existing_tasks, &{&1.logical_key, &1.id})

    {inserted_tasks, key_to_id, task_decisions, task_decision_events} =
      insert_admitted_tasks!(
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
      insert_dependencies!(repo, run.id, validated.new_dependencies, full_ref_to_id, new_rev_num, now_utc, now_iso)

    # 4. Handle require_evidence freshness sweeps
    apply_require_evidence!(repo, run.id, validated.require_evidence_ops, full_ref_to_id, now_utc, now_iso)

    # 5. Handle request_test_access policy decisions (:approval_needed / :blocked)
    {access_decisions, access_events} =
      apply_test_access_ops!(repo, run, project, validated.test_access_ops, full_ref_to_id, actor, now_utc, now_iso)

    events = events ++ access_events

    # 6. Handle escalate operations (Opus budget check or human_blocker)
    {escalate_results, escalate_events} =
      apply_escalate_ops!(repo, run, validated.escalate_ops, actor, now_utc)

    events = events ++ escalate_events

    # 7. Handle inline complete_task operations
    {completion_results, completion_events} =
      apply_complete_task_ops!(repo, validated.complete_task_ops, actor, now_utc, now_iso, opts)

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
            admitted_task_count: length(inserted_tasks),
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
      tasks: inserted_tasks,
      dependencies: inserted_deps,
      skipped_duplicates: validated.skipped_duplicates,
      superseded_tasks: validated.superseded_tasks,
      cancelled_attempt_ids: cancelled_attempts,
      pending_decisions: task_decisions ++ access_decisions,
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

      repo.query!(
        """
        UPDATE pending_decisions
        SET status = 'invalidated', updated_at = ?1
        WHERE task_id = ?2 AND status = 'pending'
        """,
        [now_iso, task.id]
      )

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

      {cancelled_acc ++ Enum.map(live_attempts, & &1.id), ev_acc ++ [ev]}
    end)
  end

  defp insert_admitted_tasks!(repo, run, project, rev, admitted_specs, existing_key_to_id, actor, now_utc) do
    # Pre-assign UUIDs so sibling parent_task_id or dependencies within the same revision resolve cleanly
    key_to_id =
      Map.new(admitted_specs, fn spec ->
        {spec["logical_key"], Validations.uuid7()}
      end)

    combined_key_to_id = Map.merge(existing_key_to_id, key_to_id)

    {tasks_rev, decisions_rev, events_rev} =
      Enum.reduce(admitted_specs, {[], [], []}, fn spec, {t_acc, d_acc, e_acc} ->
        task_id = Map.fetch!(key_to_id, spec["logical_key"])
        gate = spec["approval_gate"] || %{required?: false}
        deps = spec["depends_on"] || []

        initial_status =
          cond do
            gate.required? -> "awaiting_approval"
            deps == [] -> "ready"
            true -> "pending"
          end

        parent_id =
          case spec["parent_task_id"] do
            nil -> nil
            ref -> Map.get(combined_key_to_id, ref, ref)
          end

        deadline_at =
          case spec["deadline_sec"] do
            sec when is_integer(sec) and sec > 0 -> DateTime.add(now_utc, sec, :second)
            _ -> nil
          end

        task_attrs = %{
          id: task_id,
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: spec["logical_key"],
          parent_task_id: parent_id,
          subplan_depth: spec["subplan_depth"] || 0,
          kind: spec["kind"],
          objective: spec["objective"],
          expected_deliverable: spec["deliverable"],
          acceptance_criteria_json: Jason.encode!(spec["acceptance_criteria"] || []),
          worker_profile: spec["worker_profile"],
          requires_worktree: spec["kind"] == "edit",
          write_paths_json: Jason.encode!(spec["write_paths"] || []),
          input_refs_json: Jason.encode!(spec["input_refs"] || []),
          query_fingerprint: spec["query_fingerprint"],
          check_name: spec["check_name"],
          permissions_json: Jason.encode!(spec["permissions"] || %{}),
          priority: spec["priority"] || 100,
          status: initial_status,
          finding_status: "none",
          budget_cap_micros: spec["budget_cap_micros"],
          deadline_at: deadline_at
        }

        task =
          %Task{}
          |> Task.changeset(task_attrs)
          |> repo.insert!()

        if task.kind == "edit" do
          for path_norm <- spec["write_paths"] || [] do
            %TaskWriteReservation{}
            |> TaskWriteReservation.changeset(%{
              id: Validations.uuid7(),
              run_id: run.id,
              task_id: task.id,
              path_norm: path_norm,
              is_active: false
            })
            |> repo.insert!()
          end
        end

        if gate.required? and gate.decision_kind == "scope_expansion" do
          decision = insert_scope_expansion_decision!(repo, run, project, task, gate, now_utc)

          ev =
            Events.append_event!(
              run.id,
              %{
                event_type: "decision_requested",
                entity_type: "pending_decision",
                entity_id: decision.id,
                actor: actor,
                occurred_at: now_utc,
                payload: %{
                  decision_id: decision.id,
                  decision_kind: decision.decision_kind,
                  task_id: task.id,
                  logical_key: task.logical_key,
                  reason: gate.reason
                }
              },
              repo: repo
            )

          {[task | t_acc], [decision | d_acc], [ev | e_acc]}
        else
          {[task | t_acc], d_acc, e_acc}
        end
      end)

    {Enum.reverse(tasks_rev), key_to_id, Enum.reverse(decisions_rev), Enum.reverse(events_rev)}
  end

  defp insert_scope_expansion_decision!(repo, run, project, task, gate, now_utc) do
    active_sha = run.candidate_commit_sha || run.head_commit_sha
    input_refs = Jason.decode!(task.input_refs_json || "[]")
    inputs_digest = SandboxPolicy.compute_inputs_digest(input_refs)
    policy_version = project.policy_version || run.policy_version_snapshot

    resource_canonical = %{
      "kind" => "scope_expansion",
      "task_id" => task.id,
      "logical_key" => task.logical_key,
      "write_paths" => Jason.decode!(task.write_paths_json || "[]"),
      "check_name" => task.check_name
    }

    binding_digest =
      SandboxPolicy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: task.id,
        attempt_id: nil,
        check_name: task.check_name,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: active_sha,
        target_revision_sha: nil,
        inputs_digest: inputs_digest,
        policy_version: policy_version,
        runner_profile: SandboxPolicy.default_profile(),
        action_type: "scope_expansion",
        resource_canonical: resource_canonical
      })

    %PendingDecision{}
    |> PendingDecision.changeset(%{
      id: Validations.uuid7(),
      run_id: run.id,
      task_id: task.id,
      decision_kind: "scope_expansion",
      policy_outcome: "approval_needed",
      check_name: task.check_name,
      runner_profile: SandboxPolicy.default_profile(),
      policy_version: policy_version,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: active_sha,
      inputs_digest: inputs_digest,
      request_binding_digest: binding_digest,
      action_type: "scope_expansion",
      resource_canonical: resource_canonical,
      exact_operation: "Approve scope expansion for task `#{task.logical_key}` (#{task.kind})",
      what_leaves_machine: "Nothing leaves the local machine; this expands local task scope only.",
      what_test_receives: "Unblocks task `#{task.logical_key}` within its declared reservations.",
      agent_rationale: Redactor.redact(gate.reason || task.objective),
      blocker_remediation: "Approve once to admit this scope expansion, or deny to keep task blocked.",
      status: "pending",
      expires_at: DateTime.add(now_utc, @default_decision_ttl_sec, :second)
    })
    |> repo.insert!()
  end

  defp insert_dependencies!(repo, run_id, new_deps, ref_to_id, rev_num, now_utc, now_iso) do
    new_deps
    |> Enum.uniq_by(fn d -> {Map.fetch!(ref_to_id, d.task_ref), Map.fetch!(ref_to_id, d.depends_on_ref)} end)
    |> Enum.flat_map(fn d ->
      task_id = Map.fetch!(ref_to_id, d.task_ref)
      dep_id = Map.fetch!(ref_to_id, d.depends_on_ref)

      case repo.get_by(TaskDependency, task_id: task_id, depends_on_task_id: dep_id) do
        %TaskDependency{} ->
          []

        nil ->
          dep =
            %TaskDependency{}
            |> TaskDependency.changeset(%{
              id: Validations.uuid7(),
              run_id: run_id,
              task_id: task_id,
              depends_on_task_id: dep_id,
              satisfaction_mode: d.satisfaction_mode,
              added_in_revision: rev_num,
              created_at: now_utc
            })
            |> repo.insert!()

          # Invalidate pending decisions on target task if its prerequisite graph changed
          repo.query!(
            """
            UPDATE pending_decisions
            SET status = 'invalidated', updated_at = ?1
            WHERE task_id = ?2 AND status = 'pending' AND decision_kind != 'scope_expansion'
            """,
            [now_iso, task_id]
          )

          [dep]
      end
    end)
  end

  defp apply_require_evidence!(_repo, _run_id, [], _ref_to_id, _now_utc, _now_iso), do: :ok

  defp apply_require_evidence!(repo, run_id, ops, ref_to_id, now_utc, now_iso) do
    Enum.each(ops, fn op ->
      task_id = Map.fetch!(ref_to_id, op["resolved_task_ref"])

      if is_integer(op["max_age_sec"]) and op["max_age_sec"] > 0 do
        cutoff_iso = now_utc |> DateTime.add(-op["max_age_sec"], :second) |> Validations.iso8601_usec()

        repo.query!(
          """
          UPDATE evidence_items
          SET applicability_status = 'stale_age',
              invalidated_at = ?1,
              invalidation_reason = 'exceeded_freshness_ttl'
          WHERE run_id = ?2
            AND task_id = ?3
            AND evidence_kind = ?4
            AND applicability_status = 'valid'
            AND observed_at < ?5
          """,
          [now_iso, run_id, task_id, op["evidence_kind"], cutoff_iso]
        )
      end
    end)

    :ok
  end

  defp apply_test_access_ops!(_repo, _run, _project, [], _ref_to_id, _actor, _now_utc, _now_iso),
    do: {[], []}

  defp apply_test_access_ops!(repo, run, project, ops, ref_to_id, actor, now_utc, now_iso) do
    Enum.reduce(ops, {[], []}, fn op, {dec_acc, ev_acc} ->
      task_id = Map.fetch!(ref_to_id, op["resolved_task_ref"])
      active_sha = run.candidate_commit_sha || run.head_commit_sha

      case op["policy_result"] do
        {:automatic, _decision} ->
          {dec_acc, ev_acc}

        {:approval_needed, %PolicyDecision{} = pd} ->
          decision = insert_policy_pending_decision!(repo, run, project, task_id, "test_access_fetch", "approval_needed", "pending", pd, op, active_sha, now_utc)

          repo.query!(
            "UPDATE tasks SET status = 'awaiting_approval', updated_at = ?1 WHERE id = ?2",
            [now_iso, task_id]
          )

          ev =
            Events.append_event!(
              run.id,
              %{
                event_type: "decision_requested",
                entity_type: "pending_decision",
                entity_id: decision.id,
                actor: actor,
                occurred_at: now_utc,
                payload: %{
                  decision_id: decision.id,
                  decision_kind: "test_access_fetch",
                  task_id: task_id,
                  check_name: op["check_name"]
                }
              },
              repo: repo
            )

          {dec_acc ++ [decision], ev_acc ++ [ev]}

        {:blocked, %PolicyDecision{} = pd} ->
          decision = insert_policy_pending_decision!(repo, run, project, task_id, "test_access_fetch", "blocked", "blocked_no_override", pd, op, active_sha, now_utc)

          repo.query!(
            "UPDATE tasks SET status = 'blocked', finding_status = 'unverified', updated_at = ?1 WHERE id = ?2",
            [now_iso, task_id]
          )

          ev =
            Events.append_event!(
              run.id,
              %{
                event_type: "decision_blocked",
                entity_type: "pending_decision",
                entity_id: decision.id,
                actor: actor,
                occurred_at: now_utc,
                payload: %{
                  decision_id: decision.id,
                  decision_kind: "test_access_fetch",
                  task_id: task_id,
                  policy_rule: to_string(pd.policy_rule),
                  reason: pd.reason
                }
              },
              repo: repo
            )

          {dec_acc ++ [decision], ev_acc ++ [ev]}
      end
    end)
  end

  defp insert_policy_pending_decision!(repo, run, project, task_id, decision_kind, outcome, status, pd, op, active_sha, now_utc) do
    inputs_digest = pd.inputs_digest || SandboxPolicy.compute_inputs_digest(op["pinned_inputs"] || [])
    resource_canonical = pd.resource_canonical || op["resource"] || %{}
    policy_version = pd.policy_version || project.policy_version || run.policy_version_snapshot

    binding_digest =
      pd.binding_digest ||
        SandboxPolicy.compute_request_binding_digest(%{
          run_id: run.id,
          task_id: task_id,
          attempt_id: nil,
          check_name: op["check_name"],
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: active_sha,
          target_revision_sha: pd.target_revision_sha,
          inputs_digest: inputs_digest,
          policy_version: policy_version,
          runner_profile: pd.profile || SandboxPolicy.default_profile(),
          action_type: pd.action_type || op["operation"] || "read_file",
          resource_canonical: resource_canonical
        })

    %PendingDecision{}
    |> PendingDecision.changeset(%{
      id: Validations.uuid7(),
      run_id: run.id,
      task_id: task_id,
      decision_kind: decision_kind,
      policy_outcome: outcome,
      check_name: op["check_name"],
      runner_profile: pd.profile || SandboxPolicy.default_profile(),
      policy_version: policy_version,
      base_commit_sha: pd.base_commit_sha || run.base_commit_sha,
      candidate_commit_sha: pd.candidate_commit_sha || active_sha,
      target_revision_sha: pd.target_revision_sha,
      inputs_digest: inputs_digest,
      request_binding_digest: binding_digest,
      action_type: pd.action_type || op["operation"] || "read_file",
      resource_canonical: resource_canonical,
      exact_operation: pd.exact_operation || pd.reason || "Policy evaluation for #{op["check_name"]}",
      what_leaves_machine: pd.what_leaves_machine || "None (blocked by policy)",
      what_test_receives: pd.what_test_receives || "None (blocked by policy)",
      agent_rationale: Redactor.redact(op["purpose"] || ""),
      blocker_remediation: pd.remediation,
      status: status,
      expires_at: pd.expires_at || DateTime.add(now_utc, op["ttl_sec"] || @default_decision_ttl_sec, :second)
    })
    |> repo.insert!()
  end

  defp apply_escalate_ops!(_repo, _run, [], _actor, _now_utc), do: {[], []}

  defp apply_escalate_ops!(repo, run, ops, actor, now_utc) do
    Enum.reduce(ops, {[], []}, fn op, {res_acc, ev_acc} ->
      case op["target"] do
        target when target in ["opus_strategy", "opus_final_review"] ->
          purpose = if target == "opus_final_review", do: "final_review", else: "strategy"

          case Budget.reserve_opus_turn(run.id, op["decision_id"], purpose, repo: repo, broadcast: false, now_utc: now_utc, actor: actor) do
            {:ok, reservation} ->
              {res_acc ++ [%{decision_id: op["decision_id"], status: :reserved, reservation: reservation}], ev_acc}

            {:ok, :idempotent_existing, reservation} ->
              {res_acc ++ [%{decision_id: op["decision_id"], status: :idempotent_existing, reservation: reservation}], ev_acc}

            {:error, reason} ->
              ev =
                Events.append_event!(
                  run.id,
                  %{
                    event_type: "escalation_blocked",
                    entity_type: "run",
                    entity_id: run.id,
                    actor: actor,
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: op["decision_id"],
                      target: target,
                      reason: to_string(reason),
                      question: op["decision_question"]
                    }
                  },
                  repo: repo
                )

              {res_acc ++ [%{decision_id: op["decision_id"], status: :blocked, reason: reason}], ev_acc ++ [ev]}
          end

        "human_blocker" ->
          ev =
            Events.append_event!(
              run.id,
              %{
                event_type: "human_escalation_requested",
                entity_type: "run",
                entity_id: run.id,
                actor: actor,
                occurred_at: now_utc,
                payload: %{
                  decision_id: op["decision_id"],
                  reason: op["reason"],
                  question: op["decision_question"],
                  alternatives: op["alternatives"] || []
                }
              },
              repo: repo
            )

          {res_acc ++ [%{decision_id: op["decision_id"], status: :human_blocker}], ev_acc ++ [ev]}
      end
    end)
  end

  defp apply_complete_task_ops!(_repo, [], _actor, _now_utc, _now_iso, _opts), do: {[], []}

  defp apply_complete_task_ops!(repo, ops, actor, now_utc, now_iso, opts) do
    Enum.reduce(ops, {[], []}, fn op, {res_acc, ev_acc} ->
      task = op["resolved_task"]

      case do_record_task_completion(repo, task.id, op["attempt_id"], op, actor, now_utc, now_iso, opts) do
        {:ok, {:late_ignored, attempt, evs}} ->
          {res_acc ++ [%{task_id: task.id, status: :late_ignored, attempt: attempt}], ev_acc ++ evs}

        {:ok, {:recorded, rec, evs}} ->
          {res_acc ++ [rec], ev_acc ++ evs}

        {:error, reason} ->
          {res_acc ++ [%{task_id: task.id, status: :error, reason: reason}], ev_acc}
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Decoupled Task Completion & Late-Superseded-Attempt Guard
  # ---------------------------------------------------------------------------

  defp do_record_task_completion(repo, task_id, attempt_id, completion, actor, now_utc, now_iso, opts) do
    with %Task{} = task <- repo.get(Task, task_id) || {:error, :task_not_found},
         %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id) || {:error, :attempt_not_found} do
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
        result_status = fetch_str(completion, "result_status", "unknown")
        summary_raw = fetch_str(completion, "deliverable_summary", "")
        summary = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content
        citations = fetch_list(completion, "citations")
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
            proposed_followups: fetch_list(completion, "proposed_followups")
          }, events}}
      end
    end
  end

  defp insert_completion_evidence!(repo, run, task, attempt, result_status, summary, citations, active_sha, now_utc) do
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
          s when is_binary(s) and s != "" -> Redactor.redact_and_truncate(s, @max_summary_bytes).content
          _ -> summary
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
        uncertainty_notes: if(is_binary(uncertainty), do: Redactor.redact(uncertainty), else: nil),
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
    case LoopGuard.evaluate_stall(task, new_evidence_count, Keyword.put_new(opts, :now_utc, now_utc)) do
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

  # ---------------------------------------------------------------------------
  # Transaction & Helpers
  # ---------------------------------------------------------------------------

  defp default_effort_for_planner("haiku_max"), do: "max"
  defp default_effort_for_planner("opus_5_5"), do: "low"
  defp default_effort_for_planner(_), do: "default"

  defp resolve_revision_kind(opts, based_on) do
    case Keyword.get(opts, :kind) do
      k when k in ["initial", "amendment", "user_correction", "system_replan"] -> k
      k when k in [:initial, :amendment, :user_correction, :system_replan] -> Atom.to_string(k)
      _ -> if(based_on == 0, do: "initial", else: "amendment")
    end
  end

  defp extract_based_on_revision(raw, fallback) when is_map(raw) do
    case Map.get(raw, :based_on_revision) || Map.get(raw, "based_on_revision") do
      n when is_integer(n) and n >= 0 -> n
      _ -> fallback
    end
  end

  defp extract_based_on_revision(json, fallback) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> extract_based_on_revision(map, fallback)
      _ -> fallback
    end
  end

  defp extract_based_on_revision(_, fallback), do: fallback

  defp encode_raw_proposal(raw) when is_binary(raw) do
    case Jason.decode(raw) do
      {:ok, _} -> raw
      _ -> Jason.encode!(%{"raw" => Redactor.redact(raw)})
    end
  end

  defp encode_raw_proposal(raw) when is_map(raw) do
    raw |> Redactor.redact() |> Jason.encode!()
  end

  defp encode_raw_proposal(other), do: Jason.encode!(%{"raw" => inspect(other)})

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> {:ok, val}
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, {:ok, val}} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp maybe_broadcast(repo, true, events) when is_list(events) and events != [] do
    if not repo.in_transaction?() do
      Events.broadcast_after_commit(events)
    end

    :ok
  end

  defp maybe_broadcast(_repo, _broadcast?, _events), do: :ok

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    previous = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(previous)
    end
  end

  defp maybe_put_kw(kw, _key, nil), do: kw
  defp maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  defp fetch_str(map, key, default) do
    val =
      Map.get(map, key) ||
        try do
          Map.get(map, String.to_existing_atom(key))
        rescue
          ArgumentError -> nil
        end

    case val do
      s when is_binary(s) -> s
      a when is_atom(a) and not is_nil(a) -> Atom.to_string(a)
      _ -> default
    end
  end

  defp fetch_list(map, key) do
    val =
      Map.get(map, key) ||
        try do
          Map.get(map, String.to_existing_atom(key))
        rescue
          ArgumentError -> nil
        end

    if is_list(val), do: val, else: []
  end
end
