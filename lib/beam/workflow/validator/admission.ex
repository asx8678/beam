defmodule Beam.Workflow.Validator.Admission do
  @moduledoc false
  alias Beam.Workflow.Validator.Authorization
  alias Beam.Workflow.Validator.Dependencies
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  alias Beam.Workflow.LoopGuard
  alias Beam.Workflow.ProposalSchema

  def validate(raw_proposal, state, opts \\ []) when is_map(state) do
    with {:ok, proposal} <- ensure_parsed(raw_proposal),
         :ok <- check_revision_lock(proposal, state.run) do
      do_validate(proposal, state, opts)
    end
  end

  def kahn_sort(nodes, edges) do
    node_set = MapSet.new(nodes)

    {adj, in_deg} =
      Enum.reduce(node_set, {%{}, %{}}, fn n, {a, d} ->
        {Map.put(a, n, []), Map.put(d, n, 0)}
      end)

    unique_edges =
      edges
      |> Enum.uniq()
      |> Enum.filter(fn {u, v} -> MapSet.member?(node_set, u) and MapSet.member?(node_set, v) end)

    {adj, in_deg} =
      Enum.reduce(unique_edges, {adj, in_deg}, fn {u, v}, {a, d} ->
        {Map.update!(a, u, &[v | &1]), Map.update!(d, v, &(&1 + 1))}
      end)

    zero_queue =
      in_deg
      |> Enum.filter(fn {_n, deg} -> deg == 0 end)
      |> Enum.map(&elem(&1, 0))
      |> Enum.sort()
      |> :queue.from_list()

    Dependencies.do_kahn(
      zero_queue,
      adj,
      in_deg,
      [],
      MapSet.size(node_set)
    )
  end

  def paths_overlap?(a, b) when is_binary(a) and is_binary(b) do
    a == b or
      a == "." or
      b == "." or
      String.starts_with?(a, b <> "/") or
      String.starts_with?(b, a <> "/")
  end

  # ---------------------------------------------------------------------------
  # Core Validation Pipeline
  # ---------------------------------------------------------------------------

  defp ensure_parsed(%{operations: ops, based_on_revision: rev} = parsed)
       when is_list(ops) and is_integer(rev) do
    {:ok, parsed}
  end

  defp ensure_parsed(raw), do: ProposalSchema.parse(raw)

  defp check_revision_lock(%{based_on_revision: based_on, proposal_type: ptype}, %Run{
         current_plan_revision: current
       }) do
    cond do
      based_on != current ->
        Dependencies.err(
          :stale_plan_revision,
          "Amendment based_on_revision=#{based_on} does not match run current_plan_revision=#{current}",
          %{based_on_revision: based_on, current_plan_revision: current}
        )

      current > 0 and ptype == "initial" ->
        Dependencies.err(
          :invalid_proposal_type,
          "proposal_type \"initial\" is forbidden when current_plan_revision=#{current} > 0",
          %{based_on_revision: based_on, current_plan_revision: current}
        )

      true ->
        :ok
    end
  end

  defp do_validate(proposal, %{run: %Run{} = run, project: %Project{} = project} = state, opts) do
    existing_tasks = Map.get(state, :tasks, [])
    existing_deps = Map.get(state, :dependencies, [])
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    named_checks =
      Dependencies.decode_named_checks(project.named_checks_json)

    check_names_set = MapSet.new(named_checks, & &1["name"])
    existing_by_id = Map.new(existing_tasks, &{&1.id, &1})
    existing_by_key = Map.new(existing_tasks, &{&1.logical_key, &1})
    existing_active_fp = LoopGuard.build_active_fingerprint_index(existing_tasks)

    authorized_write_paths =
      Authorization.compute_authorized_write_paths(existing_tasks, opts)

    init_acc = %{
      new_tasks: [],
      new_tasks_by_key: %{},
      active_fp_index: existing_active_fp,
      skipped_duplicates: [],
      superseded_tasks: [],
      superseded_ids: MapSet.new(),
      new_edges: [],
      parallelize_checks: [],
      require_evidence_ops: [],
      verification_ops: [],
      test_access_ops: [],
      escalate_ops: [],
      complete_task_ops: [],
      worker_requests: [],
      has_non_task_ops?: false
    }

    ctx = %{
      run: run,
      project: project,
      now_utc: now_utc,
      proposal: proposal,
      existing_tasks: existing_tasks,
      existing_by_id: existing_by_id,
      existing_by_key: existing_by_key,
      check_names_set: check_names_set,
      named_checks: named_checks,
      authorized_write_paths: authorized_write_paths,
      opts: opts
    }

    with {:ok, acc} <- process_operations(proposal.operations, init_acc, ctx),
         :ok <- Authorization.check_duplicate_only_rejection(acc, opts),
         :ok <- Authorization.check_fanout_caps(acc, existing_tasks, opts),
         :ok <-
           Authorization.check_superseded_dependents(
             existing_tasks,
             existing_deps,
             acc
           ),
         {:ok, all_edges, node_keys} <-
           Authorization.build_full_dag(
             existing_tasks,
             existing_deps,
             acc
           ),
         {:ok, _topo} <-
           Dependencies.check_dag_acyclic(node_keys, all_edges),
         :ok <-
           Dependencies.validate_parallelize_ops(
             acc.parallelize_checks,
             existing_tasks,
             acc,
             all_edges
           ) do
      {:ok,
       %{
         proposal: proposal,
         admitted_tasks: Enum.reverse(acc.new_tasks),
         skipped_duplicates: Enum.reverse(acc.skipped_duplicates),
         superseded_tasks: Enum.reverse(acc.superseded_tasks),
         new_dependencies: Enum.reverse(acc.new_edges),
         parallelize_ops: Enum.reverse(acc.parallelize_checks),
         require_evidence_ops: Enum.reverse(acc.require_evidence_ops),
         verification_ops: Enum.reverse(acc.verification_ops),
         test_access_ops: Enum.reverse(acc.test_access_ops),
         escalate_ops: Enum.reverse(acc.escalate_ops),
         complete_task_ops: Enum.reverse(acc.complete_task_ops),
         worker_requests: Enum.reverse(acc.worker_requests),
         operations_summary: Enum.map(proposal.operations, &%{"op" => &1["op"]})
       }}
    end
  end

  defp process_operations(ops, acc, ctx) do
    Enum.reduce_while(ops, {:ok, acc}, fn op, {:ok, curr} ->
      case validate_op(op, curr, ctx) do
        {:ok, next_acc} -> {:cont, {:ok, next_acc}}
        {:error, err} -> {:halt, {:error, err}}
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Individual Operation Validation
  # ---------------------------------------------------------------------------

  defp validate_op(%{"op" => "create_task", "task" => task_spec}, acc, ctx) do
    admit_task_spec(task_spec, nil, nil, acc, ctx)
  end

  defp validate_op(%{"op" => "create_subplan"} = op, acc, ctx) do
    parent_ref = op["parent_task_id"]

    with {:ok, parent_task, subplan_depth} <-
           Authorization.resolve_subplan_parent(parent_ref, acc, ctx),
         :ok <- LoopGuard.check_depth(subplan_depth, ctx.opts),
         :ok <-
           Authorization.check_subplan_permissions(
             op["permissions"] || %{},
             ctx.run
           ),
         :ok <-
           Authorization.check_subplan_budget(
             op["budget_cap_micros"],
             ctx.run
           ),
         :ok <-
           Authorization.check_subplan_deadline(
             op["deadline_sec"],
             ctx.run,
             ctx.now_utc
           ) do
      parent_id = parent_task && parent_task.id
      subplan_deps = op["depends_on"] || []

      Enum.reduce_while(op["tasks"], {:ok, acc}, fn raw_child, {:ok, curr} ->
        child =
          raw_child
          |> Map.put("subplan_depth", subplan_depth)
          |> Map.update("depends_on", subplan_deps, fn existing -> existing ++ subplan_deps end)
          |> Dependencies.maybe_inherit_budget(op["budget_cap_micros"])
          |> Dependencies.maybe_inherit_deadline(op["deadline_sec"])

        case admit_task_spec(child, parent_id, subplan_depth, curr, ctx) do
          {:ok, next} -> {:cont, {:ok, next}}
          {:error, err} -> {:halt, {:error, err}}
        end
      end)
    end
  end

  defp validate_op(%{"op" => "request_workers"} = op, acc, _ctx) do
    {:ok, %{acc | worker_requests: [op | acc.worker_requests], has_non_task_ops?: true}}
  end

  defp validate_op(%{"op" => "parallelize"} = op, acc, _ctx) do
    {:ok, %{acc | parallelize_checks: [op | acc.parallelize_checks], has_non_task_ops?: true}}
  end

  defp validate_op(%{"op" => "add_dependency"} = op, acc, ctx) do
    target_ref = op["task_id"]
    dep_ref = op["depends_on_task_id"]
    mode = op["satisfaction_mode"]

    with {:ok, target_key, target_status} <-
           Dependencies.resolve_target_task_for_dep(target_ref, acc, ctx),
         :ok <-
           Dependencies.ensure_mutable_for_dep(target_ref, target_status),
         {:ok, dep_key} <-
           Dependencies.resolve_any_non_superseded_task(dep_ref, acc, ctx) do
      if target_key == dep_key do
        Dependencies.err(
          :self_dependency,
          "Task #{target_key} cannot depend on itself"
        )
      else
        edge = %{
          task_ref: target_key,
          depends_on_ref: dep_key,
          satisfaction_mode: mode
        }

        {:ok, %{acc | new_edges: [edge | acc.new_edges], has_non_task_ops?: true}}
      end
    end
  end

  defp validate_op(%{"op" => "revise_plan"} = op, acc, ctx) do
    with {:ok, acc} <-
           Authorization.validate_supersede_list(
             op["supersede_task_ids"],
             acc,
             ctx
           ) do
      Enum.reduce_while(op["replacement_tasks"], {:ok, %{acc | has_non_task_ops?: true}}, fn repl,
                                                                                             {:ok,
                                                                                              curr} ->
        case admit_task_spec(repl, nil, nil, curr, ctx) do
          {:ok, next} -> {:cont, {:ok, next}}
          {:error, err} -> {:halt, {:error, err}}
        end
      end)
    end
  end

  defp validate_op(%{"op" => "require_evidence"} = op, acc, ctx) do
    with {:ok, task_key} <-
           Dependencies.resolve_any_non_superseded_task(
             op["task_id"],
             acc,
             ctx
           ) do
      {:ok,
       %{
         acc
         | require_evidence_ops: [
             Map.put(op, "resolved_task_ref", task_key) | acc.require_evidence_ops
           ],
           has_non_task_ops?: true
       }}
    end
  end

  defp validate_op(%{"op" => "request_verification"} = op, acc, ctx) do
    check_name = op["check_name"]
    active_sha = ctx.run.candidate_commit_sha || ctx.run.head_commit_sha

    cond do
      not MapSet.member?(ctx.check_names_set, check_name) ->
        Dependencies.err(
          :unregistered_check,
          "Verification check `#{check_name}` is not registered in project named_checks"
        )

      is_binary(op["candidate_commit_sha"]) and
          String.downcase(op["candidate_commit_sha"]) != active_sha ->
        Dependencies.err(
          :commit_sha_mismatch,
          "Verification candidate_commit_sha does not match active run commit #{active_sha}"
        )

      is_binary(op["baseline_commit_sha"]) and
          String.downcase(op["baseline_commit_sha"]) != ctx.run.base_commit_sha ->
        Dependencies.err(
          :commit_sha_mismatch,
          "Verification baseline_commit_sha does not match pinned base commit #{ctx.run.base_commit_sha}"
        )

      true ->
        policy_result =
          Dependencies.evaluate_sandbox_policy(
            %{
              check_name: check_name,
              base_commit_sha: ctx.run.base_commit_sha,
              candidate_commit_sha: active_sha,
              pinned_inputs: op["input_refs"] || []
            },
            ctx
          )

        {:ok,
         %{
           acc
           | verification_ops: [
               Map.put(op, "policy_result", policy_result) | acc.verification_ops
             ],
             has_non_task_ops?: true
         }}
    end
  end

  defp validate_op(%{"op" => "request_test_access"} = op, acc, ctx) do
    with {:ok, task_key} <-
           Dependencies.resolve_non_terminal_task(op["task_id"], acc, ctx) do
      active_sha = ctx.run.candidate_commit_sha || ctx.run.head_commit_sha

      policy_result =
        Dependencies.evaluate_sandbox_policy(
          %{
            check_name: op["check_name"],
            operation: op["operation"],
            resource: op["resource"],
            purpose: op["purpose"],
            agent_rationale: op["purpose"],
            runner_profile: op["runner_profile"],
            ttl_sec: op["ttl_sec"],
            pinned_inputs: op["pinned_inputs"] || [],
            run_id: ctx.run.id,
            task_id: Dependencies.resolve_task_uuid_if_existing(task_key, ctx),
            base_commit_sha: ctx.run.base_commit_sha,
            candidate_commit_sha: active_sha
          },
          ctx
        )

      entry =
        op
        |> Map.put("resolved_task_ref", task_key)
        |> Map.put("policy_result", policy_result)

      {:ok, %{acc | test_access_ops: [entry | acc.test_access_ops], has_non_task_ops?: true}}
    end
  end

  defp validate_op(%{"op" => "escalate"} = op, acc, _ctx) do
    {:ok, %{acc | escalate_ops: [op | acc.escalate_ops], has_non_task_ops?: true}}
  end

  defp validate_op(%{"op" => "complete_task"} = op, acc, ctx) do
    case Dependencies.resolve_existing_task(op["task_id"], ctx) do
      nil ->
        Dependencies.err(
          :task_not_found,
          "complete_task references unknown task #{inspect(op["task_id"])}"
        )

      task ->
        {:ok,
         %{
           acc
           | complete_task_ops: [Map.put(op, "resolved_task", task) | acc.complete_task_ops],
             has_non_task_ops?: true
         }}
    end
  end

  # ---------------------------------------------------------------------------
  # Task Admission & Policy Gating
  # ---------------------------------------------------------------------------

  defp admit_task_spec(spec, explicit_parent_id, explicit_depth, acc, ctx) do
    key = spec["logical_key"]
    kind = spec["kind"]
    run = ctx.run

    with :ok <- check_read_only_mode(run, kind, key),
         :ok <- check_non_opus_worker_profile(spec, key),
         :ok <-
           Authorization.check_publish_authorization_rules(
             spec,
             kind,
             key,
             ctx
           ),
         :ok <- Authorization.check_unique_logical_key(key, acc, ctx),
         :ok <-
           Authorization.check_registered_check(
             kind,
             spec["check_name"],
             key,
             ctx.check_names_set
           ),
         {:ok, parent_id, depth} <-
           Authorization.resolve_task_parent_and_depth(
             spec,
             explicit_parent_id,
             explicit_depth,
             acc,
             ctx
           ),
         :ok <- LoopGuard.check_depth(depth, ctx.opts) do
      case LoopGuard.check_duplicate(spec, acc.active_fp_index) do
        {:duplicate, dup_info} ->
          {:ok, %{acc | skipped_duplicates: [dup_info | acc.skipped_duplicates]}}

        :ok ->
          approval_gate =
            Authorization.compute_task_approval_gate(spec, kind, ctx)

          admitted =
            spec
            |> Map.put("parent_task_id", parent_id)
            |> Map.put("subplan_depth", depth)
            |> Map.put("approval_gate", approval_gate)

          dep_edges =
            Enum.map(spec["depends_on"] || [], fn dep ->
              %{
                task_ref: key,
                depends_on_ref: dep["task_id"],
                satisfaction_mode: dep["satisfaction_mode"]
              }
            end)

          fp = spec["query_fingerprint"]

          next_acc = %{
            acc
            | new_tasks: [admitted | acc.new_tasks],
              new_tasks_by_key: Map.put(acc.new_tasks_by_key, key, admitted),
              active_fp_index: Map.put(acc.active_fp_index, fp, admitted),
              new_edges: Enum.reverse(dep_edges) ++ acc.new_edges
          }

          {:ok, next_acc}
      end
    end
  end

  defp check_read_only_mode(%Run{read_only_mode: true}, kind, key)
       when kind in ["edit", "publish"] do
    Dependencies.err(
      :read_only_mode_forbids_write_or_publish,
      "Cannot admit #{kind} task `#{key}` on a read-only run (read_only_mode=true)"
    )
  end

  defp check_read_only_mode(_run, _kind, _key), do: :ok

  defp check_non_opus_worker_profile(%{"worker_profile" => profile}, key)
       when profile in ["opus_planner", "opus_reviewer"] do
    Dependencies.err(
      :unbudgeted_opus_profile_forbidden,
      "Task `#{key}` cannot use Opus worker_profile #{inspect(profile)}; Opus turns must run through Budget-guarded RunServer planner/review flow"
    )
  end

  defp check_non_opus_worker_profile(_spec, _key), do: :ok
end
