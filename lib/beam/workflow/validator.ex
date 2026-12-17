defmodule Beam.Workflow.Validator do
  @moduledoc """
  Pure server-side validator for planner proposals and runtime workflow
  amendments (`IMPLEMENTATION_PLAN.md` §4.4).

  Enforces all global admission invariants before `RevisionEngine` mutates SQLite:
  - Optimistic concurrency lock: `based_on_revision == run.current_plan_revision`.
  - Full-DAG Kahn topological sort rejecting cycles across existing + new edges.
  - Zero history rewrites: forbids superseding `completed` tasks.
  - Read-only enforcement: rejects `edit` and `publish` tasks when
    `run.read_only_mode == true`.
  - Never authorizes publication via amendment (`publish` tasks always start in
    `awaiting_approval` and reject `authorize_publish: true`).
  - Read-only auto-admission vs. scope-expansion approval gating (`edit`
    amendments introducing new write paths outside already-authorized write scope
    start in `awaiting_approval` with a `scope_expansion` decision).
  - Duplicate `query_fingerprint` deduplication (admitting only missing tasks in
    a discovery fan-out batch, or rejecting duplicate-only proposals).
  - Subplan depth (`<= 3`), fan-out caps, budget & deadline bounds, and
    `parallelize` independence + non-overlapping write-path checks.
  """

  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.{Project, Run, Validations}
  alias Beam.Workflow.{LoopGuard, ProposalSchema}

  @terminal_task_statuses MapSet.new(["completed", "failed", "superseded", "cancelled"])

  @doc """
  Validates a raw or parsed proposal against `state` (`%{run, project, tasks, dependencies}`).

  Returns `{:ok, validated_plan}` or `{:error, %{code: atom(), reason: String.t(), details: map()}}`.
  """
  @spec validate(String.t() | map(), map(), keyword()) :: {:ok, map()} | {:error, map()}
  def validate(raw_proposal, state, opts \\ []) when is_map(state) do
    with {:ok, proposal} <- ensure_parsed(raw_proposal),
         :ok <- check_revision_lock(proposal, state.run) do
      do_validate(proposal, state, opts)
    end
  end

  @doc """
  Runs Kahn's topological sort on a directed graph (`nodes` list/MapSet, `edges`
  list of `{from_dep, to_dependent}` tuples).

  Returns `{:ok, topo_order}` or `{:error, :cycle_detected}`.
  """
  @spec kahn_sort(Enumerable.t(), [{String.t(), String.t()}]) ::
          {:ok, [String.t()]} | {:error, :cycle_detected}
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

    do_kahn(zero_queue, adj, in_deg, [], MapSet.size(node_set))
  end

  @doc """
  Checks whether two normalized POSIX write paths overlap using the exact
  prefix rule enforced by `Beam.Scheduler`.
  """
  @spec paths_overlap?(String.t(), String.t()) :: boolean()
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

  defp check_revision_lock(%{based_on_revision: based_on}, %Run{current_plan_revision: current}) do
    if based_on == current do
      :ok
    else
      err(
        :stale_plan_revision,
        "Amendment based_on_revision=#{based_on} does not match run current_plan_revision=#{current}",
        %{based_on_revision: based_on, current_plan_revision: current}
      )
    end
  end

  defp do_validate(proposal, %{run: %Run{} = run, project: %Project{} = project} = state, opts) do
    existing_tasks = Map.get(state, :tasks, [])
    existing_deps = Map.get(state, :dependencies, [])
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    named_checks = decode_named_checks(project.named_checks_json)
    check_names_set = MapSet.new(named_checks, & &1["name"])
    existing_by_id = Map.new(existing_tasks, &{&1.id, &1})
    existing_by_key = Map.new(existing_tasks, &{&1.logical_key, &1})
    existing_active_fp = LoopGuard.build_active_fingerprint_index(existing_tasks)
    authorized_write_paths = compute_authorized_write_paths(existing_tasks, opts)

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
         :ok <- check_duplicate_only_rejection(acc, opts),
         :ok <- check_fanout_caps(acc, existing_tasks, opts),
         {:ok, all_edges, node_keys} <- build_full_dag(existing_tasks, existing_deps, acc),
         {:ok, _topo} <- check_dag_acyclic(node_keys, all_edges),
         :ok <- validate_parallelize_ops(acc.parallelize_checks, existing_tasks, acc, all_edges) do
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

    with {:ok, parent_task, subplan_depth} <- resolve_subplan_parent(parent_ref, acc, ctx),
         :ok <- LoopGuard.check_depth(subplan_depth, ctx.opts),
         :ok <- check_subplan_permissions(op["permissions"] || %{}, ctx.run),
         :ok <- check_subplan_budget(op["budget_cap_micros"], ctx.run),
         :ok <- check_subplan_deadline(op["deadline_sec"], ctx.run, ctx.now_utc) do
      parent_id = parent_task && parent_task.id
      subplan_deps = op["depends_on"] || []

      Enum.reduce_while(op["tasks"], {:ok, acc}, fn raw_child, {:ok, curr} ->
        child =
          raw_child
          |> Map.put("subplan_depth", subplan_depth)
          |> Map.update("depends_on", subplan_deps, fn existing -> existing ++ subplan_deps end)
          |> maybe_inherit_budget(op["budget_cap_micros"])
          |> maybe_inherit_deadline(op["deadline_sec"])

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

    with {:ok, target_key, target_status} <- resolve_target_task_for_dep(target_ref, acc, ctx),
         :ok <- ensure_mutable_for_dep(target_ref, target_status),
         {:ok, dep_key} <- resolve_any_non_superseded_task(dep_ref, acc, ctx) do
      if target_key == dep_key do
        err(:self_dependency, "Task #{target_key} cannot depend on itself")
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
    with {:ok, acc} <- validate_supersede_list(op["supersede_task_ids"], acc, ctx) do
      Enum.reduce_while(op["replacement_tasks"], {:ok, %{acc | has_non_task_ops?: true}}, fn repl, {:ok, curr} ->
        case admit_task_spec(repl, nil, nil, curr, ctx) do
          {:ok, next} -> {:cont, {:ok, next}}
          {:error, err} -> {:halt, {:error, err}}
        end
      end)
    end
  end

  defp validate_op(%{"op" => "require_evidence"} = op, acc, ctx) do
    with {:ok, task_key} <- resolve_any_non_superseded_task(op["task_id"], acc, ctx) do
      {:ok,
       %{
         acc
         | require_evidence_ops: [Map.put(op, "resolved_task_ref", task_key) | acc.require_evidence_ops],
           has_non_task_ops?: true
       }}
    end
  end

  defp validate_op(%{"op" => "request_verification"} = op, acc, ctx) do
    check_name = op["check_name"]
    active_sha = ctx.run.candidate_commit_sha || ctx.run.head_commit_sha

    cond do
      not MapSet.member?(ctx.check_names_set, check_name) ->
        err(:unregistered_check, "Verification check `#{check_name}` is not registered in project named_checks")

      is_binary(op["candidate_commit_sha"]) and
          String.downcase(op["candidate_commit_sha"]) != active_sha ->
        err(
          :commit_sha_mismatch,
          "Verification candidate_commit_sha does not match active run commit #{active_sha}"
        )

      is_binary(op["baseline_commit_sha"]) and
          String.downcase(op["baseline_commit_sha"]) != ctx.run.base_commit_sha ->
        err(
          :commit_sha_mismatch,
          "Verification baseline_commit_sha does not match pinned base commit #{ctx.run.base_commit_sha}"
        )

      true ->
        policy_result =
          evaluate_sandbox_policy(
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
           | verification_ops: [Map.put(op, "policy_result", policy_result) | acc.verification_ops],
             has_non_task_ops?: true
         }}
    end
  end

  defp validate_op(%{"op" => "request_test_access"} = op, acc, ctx) do
    with {:ok, task_key} <- resolve_any_non_superseded_task(op["task_id"], acc, ctx) do
      active_sha = ctx.run.candidate_commit_sha || ctx.run.head_commit_sha

      policy_result =
        evaluate_sandbox_policy(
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
            task_id: resolve_task_uuid_if_existing(task_key, ctx),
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
    case resolve_existing_task(op["task_id"], ctx) do
      nil ->
        err(:task_not_found, "complete_task references unknown task #{inspect(op["task_id"])}")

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
         :ok <- check_publish_authorization_rules(spec, kind, key, ctx),
         :ok <- check_unique_logical_key(key, acc, ctx),
         :ok <- check_registered_check(kind, spec["check_name"], key, ctx.check_names_set),
         {:ok, parent_id, depth} <- resolve_task_parent_and_depth(spec, explicit_parent_id, explicit_depth, acc, ctx),
         :ok <- LoopGuard.check_depth(depth, ctx.opts) do
      case LoopGuard.check_duplicate(spec, acc.active_fp_index) do
        {:duplicate, dup_info} ->
          {:ok, %{acc | skipped_duplicates: [dup_info | acc.skipped_duplicates]}}

        :ok ->
          approval_gate = compute_task_approval_gate(spec, kind, ctx)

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

  defp check_read_only_mode(%Run{read_only_mode: true}, kind, key) when kind in ["edit", "publish"] do
    err(
      :read_only_mode_forbids_write_or_publish,
      "Cannot admit #{kind} task `#{key}` on a read-only run (read_only_mode=true)"
    )
  end

  defp check_read_only_mode(_run, _kind, _key), do: :ok

  defp check_publish_authorization_rules(spec, "publish", key, ctx) do
    cond do
      spec["authorize_publish"] == true ->
        err(
          :cannot_authorize_publish_via_amendment,
          "Task `#{key}` cannot authorize publication via plan amendment; separate human git_publish_pr approval is mandatory"
        )

      Keyword.get(ctx.opts, :forbid_publish_in_amendment, false) and ctx.proposal.proposal_type == "amendment" ->
        err(
          :cannot_authorize_publish_via_amendment,
          "Amendments cannot authorize publish task `#{key}`"
        )

      true ->
        :ok
    end
  end

  defp check_publish_authorization_rules(_spec, _kind, _key, _ctx), do: :ok

  defp check_unique_logical_key(key, acc, ctx) do
    cond do
      Map.has_key?(acc.new_tasks_by_key, key) ->
        err(:duplicate_logical_key, "Duplicate task logical_key `#{key}` within proposal")

      Map.has_key?(ctx.existing_by_key, key) ->
        err(:duplicate_logical_key, "Task logical_key `#{key}` already exists in this run")

      true ->
        :ok
    end
  end

  defp check_registered_check(kind, check_name, key, check_names_set)
       when kind in ["reproduce", "verify"] do
    if MapSet.member?(check_names_set, check_name) do
      :ok
    else
      err(
        :unregistered_check,
        "Task `#{key}` references unregistered check_name `#{check_name}`"
      )
    end
  end

  defp check_registered_check(_kind, _check_name, _key, _set), do: :ok

  defp resolve_task_parent_and_depth(spec, explicit_parent_id, explicit_depth, acc, ctx) do
    cond do
      not is_nil(explicit_depth) ->
        {:ok, explicit_parent_id, explicit_depth}

      is_binary(spec["parent_task_id"]) ->
        case resolve_parent_task(spec["parent_task_id"], acc, ctx) do
          {:ok, parent_id, parent_depth} ->
            depth = spec["subplan_depth"] || parent_depth + 1
            {:ok, parent_id, depth}

          {:error, err} ->
            {:error, err}
        end

      true ->
        {:ok, nil, spec["subplan_depth"] || 0}
    end
  end

  defp resolve_subplan_parent(nil, _acc, _ctx), do: {:ok, nil, 1}

  defp resolve_subplan_parent(parent_ref, acc, ctx) do
    case resolve_existing_task(parent_ref, ctx) do
      nil ->
        case Map.get(acc.new_tasks_by_key, parent_ref) do
          nil ->
            err(:parent_task_not_found, "Subplan parent_task_id #{inspect(parent_ref)} not found")

          new_parent ->
            {:ok, %{id: nil, logical_key: parent_ref}, (new_parent["subplan_depth"] || 0) + 1}
        end

      task ->
        if MapSet.member?(@terminal_task_statuses, task.status) or MapSet.member?(acc.superseded_ids, task.id) do
          err(:parent_task_terminal, "Cannot create subplan under terminal task `#{task.logical_key}` (status=#{task.status})")
        else
          {:ok, task, task.subplan_depth + 1}
        end
    end
  end

  defp resolve_parent_task(parent_ref, acc, ctx) do
    case resolve_existing_task(parent_ref, ctx) do
      nil ->
        case Map.get(acc.new_tasks_by_key, parent_ref) do
          nil ->
            err(:parent_task_not_found, "Parent task #{inspect(parent_ref)} not found")

          new_parent ->
            {:ok, nil, new_parent["subplan_depth"] || 0}
        end

      task ->
        if MapSet.member?(@terminal_task_statuses, task.status) or MapSet.member?(acc.superseded_ids, task.id) do
          err(:parent_task_terminal, "Parent task `#{task.logical_key}` is terminal (status=#{task.status})")
        else
          {:ok, task.id, task.subplan_depth}
        end
    end
  end

  defp compute_task_approval_gate(_spec, "publish", _ctx) do
    %{
      required?: true,
      decision_kind: "git_publish_pr",
      reason: "Publication always requires a separate human git_publish_pr approval bound to exact candidate commit"
    }
  end

  defp compute_task_approval_gate(spec, "edit", ctx) do
    is_amendment? = ctx.proposal.proposal_type == "amendment" and ctx.run.current_plan_revision > 0
    gate_expansions? = Keyword.get(ctx.opts, :gate_write_expansion, true)
    write_paths = spec["write_paths"] || []

    expanded_paths =
      if is_amendment? and gate_expansions? do
        Enum.reject(write_paths, fn p ->
          Enum.any?(ctx.authorized_write_paths, &path_covered_by?(p, &1))
        end)
      else
        []
      end

    if expanded_paths != [] do
      %{
        required?: true,
        decision_kind: "scope_expansion",
        expanded_paths: expanded_paths,
        reason:
          "Amendment expands writable scope to paths outside current plan: #{Enum.join(expanded_paths, ", ")}"
      }
    else
      %{required?: false}
    end
  end

  defp compute_task_approval_gate(spec, kind, ctx) when kind in ["reproduce", "verify"] do
    check = Enum.find(ctx.named_checks, &(&1["name"] == spec["check_name"]))

    if check && check["preapproved_offline"] == true do
      %{required?: false}
    else
      %{
        required?: true,
        decision_kind: "scope_expansion",
        reason: "Check `#{spec["check_name"]}` is not marked preapproved_offline"
      }
    end
  end

  defp compute_task_approval_gate(_spec, _kind, _ctx), do: %{required?: false}

  defp path_covered_by?(candidate, authorized) do
    authorized == "." or candidate == authorized or String.starts_with?(candidate, authorized <> "/")
  end

  defp compute_authorized_write_paths(existing_tasks, opts) do
    explicit = Keyword.get(opts, :authorized_write_paths, [])

    from_tasks =
      existing_tasks
      |> Enum.filter(&(&1.kind == "edit" and &1.status not in ["superseded", "cancelled", "awaiting_approval"]))
      |> Enum.flat_map(fn t ->
        case Jason.decode(t.write_paths_json || "[]") do
          {:ok, list} when is_list(list) -> list
          _ -> []
        end
      end)

    (explicit ++ from_tasks) |> Enum.uniq()
  end

  # ---------------------------------------------------------------------------
  # Subplan, Supersede, Duplicate & Fan-out Checks
  # ---------------------------------------------------------------------------

  defp check_subplan_permissions(perms, %Run{read_only_mode: true}) do
    if perms["write"] == true or perms["publish"] == true or perms["network"] == true do
      err(:subplan_permission_escalation, "Subplan permissions cannot exceed read-only run permissions")
    else
      :ok
    end
  end

  defp check_subplan_permissions(perms, _run) do
    if perms["publish"] == true or perms["production"] == true do
      err(:subplan_permission_escalation, "Subplan cannot grant publish or production permissions")
    else
      :ok
    end
  end

  defp check_subplan_budget(nil, _run), do: :ok

  defp check_subplan_budget(cap, %Run{} = run) do
    remaining = max(0, run.credit_limit_micros - run.credits_reported_total_micros - run.credits_estimated_outstanding_micros)

    if cap <= remaining do
      :ok
    else
      err(
        :subplan_budget_exceeds_remaining,
        "Subplan budget_cap_micros (#{cap}) exceeds remaining run credit budget (#{remaining})"
      )
    end
  end

  defp check_subplan_deadline(nil, _run, _now_utc), do: :ok

  defp check_subplan_deadline(sec, %Run{deadline_at: run_deadline}, now_utc) do
    subplan_dl = DateTime.add(now_utc, sec, :second)

    if DateTime.compare(subplan_dl, run_deadline) != :gt do
      :ok
    else
      err(:subplan_deadline_exceeds_run, "Subplan deadline extends beyond run deadline_at")
    end
  end

  defp validate_supersede_list(refs, acc, ctx) do
    Enum.reduce_while(refs, {:ok, acc}, fn ref, {:ok, curr} ->
      case resolve_existing_task(ref, ctx) do
        nil ->
          {:halt, err(:task_not_found, "revise_plan cannot supersede unknown task #{inspect(ref)}")}

        task ->
          cond do
            task.status == "completed" ->
              {:halt,
               err(
                 :cannot_supersede_completed_task,
                 "Cannot supersede completed task `#{task.logical_key}` (completed history is immutable)",
                 %{task_id: task.id, logical_key: task.logical_key}
               )}

            task.status in ["superseded", "cancelled"] ->
              {:cont, {:ok, curr}}

            true ->
              next_fp =
                Map.delete(curr.active_fp_index, task.query_fingerprint)

              {:cont,
               {:ok,
                %{
                  curr
                  | superseded_tasks: [task | curr.superseded_tasks],
                    superseded_ids: MapSet.put(curr.superseded_ids, task.id),
                    active_fp_index: next_fp
                }}}
          end
      end
    end)
  end

  defp check_duplicate_only_rejection(acc, opts) do
    reject_all_dups? = Keyword.get(opts, :reject_duplicate_only, true)

    if reject_all_dups? and acc.new_tasks == [] and acc.skipped_duplicates != [] and not acc.has_non_task_ops? do
      err(
        :duplicate_task_rejected,
        "All proposed tasks duplicate active tasks with identical query_fingerprint",
        %{duplicates: Enum.reverse(acc.skipped_duplicates)}
      )
    else
      :ok
    end
  end

  defp check_fanout_caps(acc, existing_tasks, opts) do
    existing_active =
      Enum.count(existing_tasks, fn t ->
        t.status not in ["superseded", "cancelled", "failed"] and
          not MapSet.member?(acc.superseded_ids, t.id)
      end)

    LoopGuard.check_fanout(length(acc.new_tasks), existing_active, opts)
  end

  # ---------------------------------------------------------------------------
  # Full-DAG Construction, Cycle Detection & Parallelize Validation
  # ---------------------------------------------------------------------------

  defp build_full_dag(existing_tasks, existing_deps, acc) do
    active_existing =
      Enum.reject(existing_tasks, fn t ->
        t.status in ["superseded", "cancelled"] or MapSet.member?(acc.superseded_ids, t.id)
      end)

    id_to_key = Map.new(active_existing, &{&1.id, &1.logical_key})
    existing_keys = MapSet.new(active_existing, & &1.logical_key)
    new_keys = acc.new_tasks_by_key |> Map.keys() |> MapSet.new()
    all_keys = MapSet.union(existing_keys, new_keys)

    # Also allow referencing tasks that were skipped as duplicates via their existing logical_key
    dup_key_alias =
      Map.new(acc.skipped_duplicates, fn d ->
        {d.proposed_logical_key, d.existing_logical_key}
      end)

    resolve_node = fn ref ->
      cond do
        MapSet.member?(all_keys, ref) -> {:ok, ref}
        Map.has_key?(id_to_key, ref) -> {:ok, Map.fetch!(id_to_key, ref)}
        Map.has_key?(dup_key_alias, ref) -> {:ok, Map.fetch!(dup_key_alias, ref)}
        true -> {:error, ref}
      end
    end

    # Existing edges: {depends_on_key, task_key}
    base_edges =
      for dep <- existing_deps,
          Map.has_key?(id_to_key, dep.task_id),
          Map.has_key?(id_to_key, dep.depends_on_task_id) do
        {Map.fetch!(id_to_key, dep.depends_on_task_id), Map.fetch!(id_to_key, dep.task_id)}
      end

    Enum.reduce_while(acc.new_edges, {:ok, base_edges}, fn edge, {:ok, edges_acc} ->
      with {:ok, from_key} <- resolve_node.(edge.depends_on_ref),
           {:ok, to_key} <- resolve_node.(edge.task_ref) do
        if from_key == to_key do
          {:halt, err(:self_dependency, "Task `#{to_key}` cannot depend on itself")}
        else
          {:cont, {:ok, [{from_key, to_key} | edges_acc]}}
        end
      else
        {:error, missing_ref} ->
          {:halt,
           err(
             :unknown_dependency_task,
             "Dependency references unknown or superseded task #{inspect(missing_ref)}"
           )}
      end
    end)
    |> case do
      {:ok, edges} -> {:ok, edges, all_keys}
      {:error, err} -> {:error, err}
    end
  end

  defp check_dag_acyclic(node_keys, all_edges) do
    case kahn_sort(node_keys, all_edges) do
      {:ok, order} ->
        {:ok, order}

      {:error, :cycle_detected} ->
        err(:dependency_cycle_detected, "Proposed dependencies introduce a cycle in the task DAG")
    end
  end

  defp validate_parallelize_ops([], _existing_tasks, _acc, _all_edges), do: :ok

  defp validate_parallelize_ops(ops, existing_tasks, acc, all_edges) do
    existing_by_id = Map.new(existing_tasks, &{&1.id, &1})
    existing_by_key = Map.new(existing_tasks, &{&1.logical_key, &1})

    adj =
      Enum.reduce(all_edges, %{}, fn {u, v}, map ->
        Map.update(map, u, [v], &[v | &1])
      end)

    Enum.reduce_while(ops, :ok, fn op, :ok ->
      case validate_single_parallelize(op["task_ids"], existing_by_id, existing_by_key, acc, adj) do
        :ok -> {:cont, :ok}
        {:error, err} -> {:halt, {:error, err}}
      end
    end)
  end

  defp validate_single_parallelize(refs, existing_by_id, existing_by_key, acc, adj) do
    resolved =
      Enum.reduce_while(refs, {:ok, []}, fn ref, {:ok, list} ->
        cond do
          Map.has_key?(acc.new_tasks_by_key, ref) ->
            t = Map.fetch!(acc.new_tasks_by_key, ref)
            {:cont, {:ok, [{ref, t["kind"], t["write_paths"] || []} | list]}}

          Map.has_key?(existing_by_key, ref) ->
            t = Map.fetch!(existing_by_key, ref)
            {:cont, {:ok, [{t.logical_key, t.kind, decode_json_list(t.write_paths_json)} | list]}}

          Map.has_key?(existing_by_id, ref) ->
            t = Map.fetch!(existing_by_id, ref)
            {:cont, {:ok, [{t.logical_key, t.kind, decode_json_list(t.write_paths_json)} | list]}}

          true ->
            {:halt, err(:task_not_found, "parallelize references unknown task #{inspect(ref)}")}
        end
      end)

    with {:ok, items} <- resolved do
      pairs =
        for {a, i} <- Enum.with_index(items),
            {b, j} <- Enum.with_index(items),
            i < j do
          {a, b}
        end

      Enum.reduce_while(pairs, :ok, fn {{k1, kind1, wp1}, {k2, kind2, wp2}}, :ok ->
        cond do
          reachable?(adj, k1, k2) or reachable?(adj, k2, k1) ->
            {:halt,
             err(
               :parallelize_dependent_tasks,
               "Cannot parallelize dependent tasks `#{k1}` and `#{k2}`"
             )}

          kind1 == "edit" and kind2 == "edit" and any_paths_overlap?(wp1, wp2) ->
            {:halt,
             err(
               :parallelize_overlapping_write_paths,
               "Cannot parallelize edit tasks `#{k1}` and `#{k2}` with overlapping write paths"
             )}

          true ->
            {:cont, :ok}
        end
      end)
    end
  end

  defp reachable?(adj, start_node, target_node) do
    bfs(:queue.in(start_node, :queue.new()), MapSet.new([start_node]), adj, target_node)
  end

  defp bfs(queue, visited, adj, target) do
    case :queue.out(queue) do
      {:empty, _} ->
        false

      {{:value, curr}, rest} ->
        neighbors = Map.get(adj, curr, [])

        if target in neighbors do
          true
        else
          {next_q, next_vis} =
            Enum.reduce(neighbors, {rest, visited}, fn n, {q, vis} ->
              if MapSet.member?(vis, n) do
                {q, vis}
              else
                {:queue.in(n, q), MapSet.put(vis, n)}
              end
            end)

          bfs(next_q, next_vis, adj, target)
        end
    end
  end

  defp any_paths_overlap?(paths1, paths2) do
    Enum.any?(paths1, fn p1 -> Enum.any?(paths2, &paths_overlap?(p1, &1)) end)
  end

  defp do_kahn(queue, adj, in_deg, order, total) do
    case :queue.out(queue) do
      {:empty, _} ->
        if length(order) == total do
          {:ok, Enum.reverse(order)}
        else
          {:error, :cycle_detected}
        end

      {{:value, node}, rest} ->
        neighbors = Map.get(adj, node, [])

        {next_q, next_deg} =
          Enum.reduce(neighbors, {rest, in_deg}, fn n, {q, deg_map} ->
            new_d = Map.fetch!(deg_map, n) - 1
            next_map = Map.put(deg_map, n, new_d)
            if new_d == 0, do: {:queue.in(n, q), next_map}, else: {q, next_map}
          end)

        do_kahn(next_q, adj, next_deg, [node | order], total)
    end
  end

  # ---------------------------------------------------------------------------
  # Resolution & Sandbox Policy Helpers
  # ---------------------------------------------------------------------------

  defp resolve_existing_task(ref, ctx) do
    Map.get(ctx.existing_by_id, ref) || Map.get(ctx.existing_by_key, ref)
  end

  defp resolve_task_uuid_if_existing(ref, ctx) do
    case resolve_existing_task(ref, ctx) do
      nil -> nil
      t -> t.id
    end
  end

  defp resolve_target_task_for_dep(ref, acc, ctx) do
    cond do
      Map.has_key?(acc.new_tasks_by_key, ref) ->
        {:ok, ref, "pending"}

      task = resolve_existing_task(ref, ctx) ->
        if MapSet.member?(acc.superseded_ids, task.id) do
          err(:task_superseded, "Cannot add dependency to superseded task `#{task.logical_key}`")
        else
          {:ok, task.logical_key, task.status}
        end

      true ->
        err(:task_not_found, "add_dependency target task #{inspect(ref)} not found")
    end
  end

  defp ensure_mutable_for_dep(ref, status) when status in ["completed", "cancelled", "superseded"] do
    err(:cannot_modify_terminal_task, "Cannot add dependency to #{status} task `#{ref}`")
  end

  defp ensure_mutable_for_dep(_ref, _status), do: :ok

  defp resolve_any_non_superseded_task(ref, acc, ctx) do
    cond do
      Map.has_key?(acc.new_tasks_by_key, ref) ->
        {:ok, ref}

      task = resolve_existing_task(ref, ctx) ->
        if task.status in ["superseded", "cancelled"] or MapSet.member?(acc.superseded_ids, task.id) do
          err(:task_superseded, "Referenced task `#{task.logical_key}` is #{task.status}")
        else
          {:ok, task.logical_key}
        end

      true ->
        err(:task_not_found, "Referenced task #{inspect(ref)} not found")
    end
  end

  defp evaluate_sandbox_policy(req, ctx) do
    policy_ctx =
      %{
        project: ctx.project,
        base_commit_sha: ctx.run.base_commit_sha,
        candidate_commit_sha: ctx.run.candidate_commit_sha || ctx.run.head_commit_sha,
        environment_digest: ctx.run.environment_digest
      }
      |> then(fn map ->
        case Keyword.get(ctx.opts, :runner_capabilities) do
          nil -> map
          caps -> Map.put(map, :runner_capabilities, caps)
        end
      end)

    SandboxPolicy.evaluate(req, policy_ctx)
  end

  defp decode_named_checks(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_named_checks(_), do: []

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  defp maybe_inherit_budget(task, nil), do: task
  defp maybe_inherit_budget(task, cap), do: Map.put_new(task, "budget_cap_micros", cap)

  defp maybe_inherit_deadline(task, nil), do: task
  defp maybe_inherit_deadline(task, sec), do: Map.put_new(task, "deadline_sec", sec)

  defp err(code, reason, details \\ %{}) do
    {:error, %{code: code, reason: reason, details: details}}
  end
end
