defmodule Beam.Workflow.RevisionEngine.VerificationOps do
  @moduledoc false
  alias Beam.Workflow.RevisionEngine.Decisions
  alias Beam.Events
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskDependency
  alias Beam.Schemas.Validations
  alias Beam.Workflow.LoopGuard
  alias Beam.Workflow.ProposalSchema

  def apply_verification_ops!(
        _repo,
        _run,
        _project,
        _rev,
        [],
        _ref_to_id,
        _all_tasks,
        _rev_num,
        _actor,
        _now_utc
      ),
      do: {[], [], [], []}

  def apply_verification_ops!(
        repo,
        run,
        project,
        rev,
        ops,
        ref_to_id,
        all_tasks,
        rev_num,
        actor,
        now_utc
      ) do
    active_sha = run.candidate_commit_sha || run.head_commit_sha
    existing_keys = MapSet.new(all_tasks, & &1.logical_key)
    active_fp_index = LoopGuard.build_active_fingerprint_index(all_tasks)
    tasks_by_id = Map.new(all_tasks, &{&1.id, &1})

    {tasks_rev, deps_rev, decs_rev, evs_rev, _keys, _fps} =
      ops
      |> Enum.with_index(1)
      |> Enum.reduce({[], [], [], [], existing_keys, active_fp_index}, fn {op, idx},
                                                                          {t_acc, dep_acc, d_acc,
                                                                           e_acc, keys_acc,
                                                                           fp_acc} ->
        check_name = op["check_name"]
        input_refs = op["input_refs"] || []
        target_task_id = op["task_id"] && Map.get(ref_to_id, op["task_id"])
        target_task = target_task_id && Map.get(tasks_by_id, target_task_id)

        objective =
          if target_task do
            "Verify check `#{check_name}` for `#{target_task.logical_key}`"
          else
            "Verify registered check `#{check_name}` on active commit"
          end

        spec = %{
          "kind" => "verify",
          "objective" => objective,
          "input_refs" => input_refs,
          "write_paths" => [],
          "check_name" => check_name
        }

        fp = ProposalSchema.query_fingerprint(spec)

        case LoopGuard.check_duplicate(Map.put(spec, "query_fingerprint", fp), fp_acc) do
          {:duplicate, _dup} ->
            {t_acc, dep_acc, d_acc, e_acc, keys_acc, fp_acc}

          :ok ->
            logical_key = unique_verify_logical_key(check_name, rev_num, idx, keys_acc)
            needs_dep? = target_task != nil and target_task.status != "completed"

            {initial_status, finding_status, decision_spec} =
              case op["policy_result"] do
                {:automatic, _pd} ->
                  {if(needs_dep?, do: "pending", else: "ready"), "none", nil}

                {:approval_needed, %PolicyDecision{} = pd} ->
                  dec_kind =
                    if pd.action_type in ["read_file", "connector_fetch"],
                      do: "test_access_fetch",
                      else: "scope_expansion"

                  {"awaiting_approval", "none", {:approval_needed, dec_kind, pd}}

                {:blocked, %PolicyDecision{} = pd} ->
                  {"blocked", "unverified", {:blocked, "test_access_fetch", pd}}

                _ ->
                  {if(needs_dep?, do: "pending", else: "ready"), "none", nil}
              end

            task =
              %Task{}
              |> Task.changeset(%{
                id: Validations.uuid7(),
                run_id: run.id,
                plan_revision_id: rev.id,
                logical_key: logical_key,
                parent_task_id: target_task_id,
                subplan_depth: 0,
                kind: "verify",
                objective: objective,
                expected_deliverable: "Verification result for check `#{check_name}`",
                acceptance_criteria_json: "[]",
                worker_profile: "deterministic_sandbox",
                requires_worktree: false,
                write_paths_json: "[]",
                input_refs_json: Jason.encode!(input_refs),
                query_fingerprint: fp,
                check_name: check_name,
                permissions_json: "{}",
                priority: 50,
                status: initial_status,
                finding_status: finding_status
              })
              |> repo.insert!()

            new_deps =
              if needs_dep? do
                sat_mode =
                  if target_task.kind == "edit",
                    do: "integrated_edit",
                    else: "completed_confirmed"

                dep =
                  %TaskDependency{}
                  |> TaskDependency.changeset(%{
                    id: Validations.uuid7(),
                    run_id: run.id,
                    task_id: task.id,
                    depends_on_task_id: target_task.id,
                    satisfaction_mode: sat_mode,
                    added_in_revision: rev_num,
                    created_at: now_utc
                  })
                  |> repo.insert!()

                [dep]
              else
                []
              end

            {new_decs, new_evs} =
              case decision_spec do
                nil ->
                  {[], []}

                {:approval_needed, dec_kind, pd} ->
                  {dec, inserted?} =
                    Decisions.insert_policy_pending_decision!(
                      repo,
                      run,
                      project,
                      task.id,
                      dec_kind,
                      "approval_needed",
                      "pending",
                      pd,
                      op,
                      active_sha,
                      now_utc
                    )

                  evs =
                    if inserted? do
                      [
                        Events.append_event!(
                          run.id,
                          %{
                            event_type: "decision_requested",
                            entity_type: "pending_decision",
                            entity_id: dec.id,
                            actor: actor,
                            occurred_at: now_utc,
                            payload: %{
                              decision_id: dec.id,
                              decision_kind: dec_kind,
                              task_id: task.id,
                              check_name: check_name
                            }
                          },
                          repo: repo
                        )
                      ]
                    else
                      []
                    end

                  {[dec], evs}

                {:blocked, dec_kind, pd} ->
                  {dec, _inserted?} =
                    Decisions.insert_policy_pending_decision!(
                      repo,
                      run,
                      project,
                      task.id,
                      dec_kind,
                      "blocked",
                      "blocked_no_override",
                      pd,
                      op,
                      active_sha,
                      now_utc
                    )

                  ev =
                    Events.append_event!(
                      run.id,
                      %{
                        event_type: "decision_blocked",
                        entity_type: "pending_decision",
                        entity_id: dec.id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          decision_id: dec.id,
                          decision_kind: dec_kind,
                          task_id: task.id,
                          policy_rule: to_string(pd.policy_rule),
                          reason: pd.reason
                        }
                      },
                      repo: repo
                    )

                  {[dec], [ev]}
              end

            {
              [task | t_acc],
              Enum.reverse(new_deps) ++ dep_acc,
              Enum.reverse(new_decs) ++ d_acc,
              Enum.reverse(new_evs) ++ e_acc,
              MapSet.put(keys_acc, logical_key),
              Map.put(fp_acc, fp, task)
            }
        end
      end)

    {Enum.reverse(tasks_rev), Enum.reverse(deps_rev), Enum.reverse(decs_rev),
     Enum.reverse(evs_rev)}
  end

  defp unique_verify_logical_key(check_name, rev_num, idx, existing_keys) do
    slug =
      check_name
      |> String.downcase()
      |> String.replace(~r/[^a-z0-9_-]+/, "_")
      |> String.trim("_")
      |> case do
        "" -> "check"
        s -> String.slice(s, 0, 36)
      end

    base = "verify_#{slug}_r#{rev_num}_#{idx}"

    if MapSet.member?(existing_keys, base) do
      "verify_#{String.slice(slug, 0, 24)}_r#{rev_num}_#{System.unique_integer([:positive, :monotonic])}"
    else
      base
    end
  end

  def apply_test_access_ops!(_repo, _run, _project, [], _ref_to_id, _actor, _now_utc, _now_iso),
    do: {[], []}

  def apply_test_access_ops!(repo, run, project, ops, ref_to_id, actor, now_utc, now_iso) do
    Enum.reduce(ops, {[], []}, fn op, {dec_acc, ev_acc} ->
      task_id = Map.fetch!(ref_to_id, op["resolved_task_ref"])
      active_sha = run.candidate_commit_sha || run.head_commit_sha

      case op["policy_result"] do
        {:automatic, _decision} ->
          {dec_acc, ev_acc}

        {:approval_needed, %PolicyDecision{} = pd} ->
          {decision, inserted?} =
            Decisions.insert_policy_pending_decision!(
              repo,
              run,
              project,
              task_id,
              "test_access_fetch",
              "approval_needed",
              "pending",
              pd,
              op,
              active_sha,
              now_utc
            )

          repo.query!(
            "UPDATE tasks SET status = 'awaiting_approval', updated_at = ?1 WHERE id = ?2 AND status NOT IN ('completed', 'failed', 'cancelled', 'superseded')",
            [now_iso, task_id]
          )

          new_evs =
            if inserted? do
              [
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
              ]
            else
              []
            end

          {dec_acc ++ [decision], ev_acc ++ new_evs}

        {:blocked, %PolicyDecision{} = pd} ->
          {decision, _inserted?} =
            Decisions.insert_policy_pending_decision!(
              repo,
              run,
              project,
              task_id,
              "test_access_fetch",
              "blocked",
              "blocked_no_override",
              pd,
              op,
              active_sha,
              now_utc
            )

          repo.query!(
            "UPDATE tasks SET status = 'blocked', finding_status = 'unverified', updated_at = ?1 WHERE id = ?2 AND status NOT IN ('completed', 'failed', 'cancelled', 'superseded')",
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
end
