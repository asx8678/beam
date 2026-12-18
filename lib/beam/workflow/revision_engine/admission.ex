defmodule Beam.Workflow.RevisionEngine.Admission do
  @moduledoc false

  import Ecto.Query
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskDependency
  alias Beam.Schemas.TaskWriteReservation
  alias Beam.Schemas.Validations
  @default_decision_ttl_sec 300

  def insert_admitted_tasks!(
        repo,
        run,
        project,
        rev,
        admitted_specs,
        existing_key_to_id,
        actor,
        now_utc
      ) do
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

        cond do
          gate.required? and gate.decision_kind == "scope_expansion" ->
            {decision, inserted?} =
              insert_scope_expansion_decision!(repo, run, project, task, gate, now_utc)

            if inserted? do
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
              {[task | t_acc], [decision | d_acc], e_acc}
            end

          gate.required? and gate.decision_kind == "git_publish_pr" ->
            {decision, inserted?} =
              insert_publish_pr_decision!(repo, run, project, task, gate, now_utc)

            if inserted? do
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
                      decision_kind: "git_publish_pr",
                      task_id: task.id,
                      logical_key: task.logical_key,
                      reason: gate.reason
                    }
                  },
                  repo: repo
                )

              {[task | t_acc], [decision | d_acc], [ev | e_acc]}
            else
              {[task | t_acc], [decision | d_acc], e_acc}
            end

          true ->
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

    case find_existing_pending_decision(repo, run.id, binding_digest) do
      %PendingDecision{} = existing ->
        {existing, false}

      nil ->
        dec =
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
            exact_operation:
              "Approve scope expansion for task `#{task.logical_key}` (#{task.kind})",
            what_leaves_machine:
              "Nothing leaves the local machine; this expands local task scope only.",
            what_test_receives:
              "Unblocks task `#{task.logical_key}` within its declared reservations.",
            agent_rationale: Redactor.redact(gate.reason || task.objective),
            blocker_remediation:
              "Approve once to admit this scope expansion, or deny to keep task blocked.",
            status: "pending",
            expires_at: DateTime.add(now_utc, @default_decision_ttl_sec, :second)
          })
          |> repo.insert!()

        {dec, true}
    end
  end

  defp insert_publish_pr_decision!(repo, run, project, task, gate, now_utc) do
    active_sha = run.candidate_commit_sha || run.head_commit_sha
    input_refs = Jason.decode!(task.input_refs_json || "[]")
    inputs_digest = SandboxPolicy.compute_inputs_digest(input_refs)
    policy_version = project.policy_version || run.policy_version_snapshot

    perms =
      case Jason.decode(task.permissions_json || "{}") do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    prefix =
      if is_binary(project.safe_publish_branch_prefix) and
           String.trim(project.safe_publish_branch_prefix) != "" do
        project.safe_publish_branch_prefix
      else
        "beam/"
      end

    target_branch =
      non_empty_perm(perms, "target_branch") ||
        non_empty_perm(perms, "head_branch") ||
        "#{prefix}run-#{String.slice(run.id, 0, 8)}"

    base_branch = non_empty_perm(perms, "base_branch") || project.default_branch
    target_repo = non_empty_perm(perms, "target_repo") || project.repo_url

    resource_canonical = %{
      "kind" => "git_publish_pr",
      "run_id" => run.id,
      "task_id" => task.id,
      "logical_key" => task.logical_key,
      "repo" => target_repo,
      "target_repo" => target_repo,
      "base_branch" => base_branch,
      "target_branch" => target_branch,
      "head_branch" => target_branch,
      "candidate_commit_sha" => active_sha
    }

    binding_digest =
      SandboxPolicy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: task.id,
        attempt_id: nil,
        check_name: nil,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: active_sha,
        target_revision_sha: nil,
        inputs_digest: inputs_digest,
        policy_version: policy_version,
        runner_profile: SandboxPolicy.default_profile(),
        action_type: "git_publish_pr",
        resource_canonical: resource_canonical
      })

    case find_existing_pending_decision(repo, run.id, binding_digest) do
      %PendingDecision{} = existing ->
        {existing, false}

      nil ->
        dec =
          %PendingDecision{}
          |> PendingDecision.changeset(%{
            id: Validations.uuid7(),
            run_id: run.id,
            task_id: task.id,
            decision_kind: "git_publish_pr",
            policy_outcome: "approval_needed",
            runner_profile: SandboxPolicy.default_profile(),
            policy_version: policy_version,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: active_sha,
            inputs_digest: inputs_digest,
            request_binding_digest: binding_digest,
            action_type: "git_publish_pr",
            resource_canonical: resource_canonical,
            exact_operation:
              "Push candidate commit #{active_sha} to branch #{target_branch} on #{target_repo} and open a Draft PR against #{base_branch}",
            what_leaves_machine:
              "Commits between #{run.base_commit_sha} and #{active_sha} pushed to #{target_repo} as a Draft PR.",
            what_test_receives: "No test execution; authorizes single-use Draft PR publication.",
            agent_rationale: Redactor.redact(gate.reason || task.objective),
            blocker_remediation:
              "Review verified candidate diff and checks on /review, then approve once to publish Draft PR or deny.",
            status: "pending",
            expires_at: DateTime.add(now_utc, @default_decision_ttl_sec, :second)
          })
          |> repo.insert!()

        {dec, true}
    end
  end

  defp non_empty_perm(map, key) when is_map(map) do
    case Map.get(map, key) do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  def find_existing_pending_decision(repo, run_id, binding_digest) do
    repo.one(
      from d in PendingDecision,
        where:
          d.run_id == ^run_id and
            d.request_binding_digest == ^binding_digest and
            d.status == "pending"
    )
  end

  def insert_dependencies!(repo, run_id, new_deps, ref_to_id, rev_num, now_utc, now_iso) do
    new_deps
    |> Enum.uniq_by(fn d ->
      {Map.fetch!(ref_to_id, d.task_ref), Map.fetch!(ref_to_id, d.depends_on_ref)}
    end)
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

  def apply_require_evidence!(_repo, _run_id, [], _ref_to_id, _now_utc, _now_iso), do: :ok

  def apply_require_evidence!(repo, run_id, ops, ref_to_id, now_utc, now_iso) do
    Enum.each(ops, fn op ->
      task_id = Map.fetch!(ref_to_id, op["resolved_task_ref"])

      if is_integer(op["max_age_sec"]) and op["max_age_sec"] > 0 do
        cutoff_iso =
          now_utc |> DateTime.add(-op["max_age_sec"], :second) |> Validations.iso8601_usec()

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
end
