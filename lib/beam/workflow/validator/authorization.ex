defmodule Beam.Workflow.Validator.Authorization do
  @moduledoc false
  alias Beam.Workflow.Validator.Dependencies
  alias Beam.Schemas.Run
  alias Beam.Workflow.LoopGuard
  @terminal_task_statuses MapSet.new(["completed", "failed", "superseded", "cancelled"])

  def check_publish_authorization_rules(spec, "publish", key, ctx) do
    cond do
      spec["authorize_publish"] == true ->
        Dependencies.err(
          :cannot_authorize_publish_via_amendment,
          "Task `#{key}` cannot authorize publication via plan amendment; separate human git_publish_pr approval is mandatory"
        )

      Keyword.get(ctx.opts, :forbid_publish_in_amendment, false) and
          ctx.run.current_plan_revision > 0 ->
        Dependencies.err(
          :cannot_authorize_publish_via_amendment,
          "Amendments cannot authorize publish task `#{key}`"
        )

      true ->
        :ok
    end
  end

  def check_publish_authorization_rules(_spec, _kind, _key, _ctx), do: :ok

  def check_unique_logical_key(key, acc, ctx) do
    cond do
      Map.has_key?(acc.new_tasks_by_key, key) ->
        Dependencies.err(
          :duplicate_logical_key,
          "Duplicate task logical_key `#{key}` within proposal"
        )

      Map.has_key?(ctx.existing_by_key, key) ->
        Dependencies.err(
          :duplicate_logical_key,
          "Task logical_key `#{key}` already exists in this run"
        )

      true ->
        :ok
    end
  end

  def check_registered_check(kind, check_name, key, check_names_set)
      when kind in ["reproduce", "verify"] do
    if MapSet.member?(check_names_set, check_name) do
      :ok
    else
      Dependencies.err(
        :unregistered_check,
        "Task `#{key}` references unregistered check_name `#{check_name}`"
      )
    end
  end

  def check_registered_check(_kind, _check_name, _key, _set), do: :ok

  def resolve_task_parent_and_depth(spec, explicit_parent_id, explicit_depth, acc, ctx) do
    cond do
      not is_nil(explicit_depth) ->
        {:ok, explicit_parent_id, explicit_depth}

      is_binary(spec["parent_task_id"]) ->
        case resolve_parent_task(spec["parent_task_id"], acc, ctx) do
          {:ok, parent_id, parent_depth} ->
            # Strictly server-derived depth; ignore planner-supplied subplan_depth
            {:ok, parent_id, parent_depth + 1}

          {:error, err} ->
            {:error, err}
        end

      true ->
        {:ok, nil, 0}
    end
  end

  def resolve_subplan_parent(nil, _acc, _ctx), do: {:ok, nil, 1}

  def resolve_subplan_parent(parent_ref, acc, ctx) do
    case Dependencies.resolve_existing_task(parent_ref, ctx) do
      nil ->
        case Map.get(acc.new_tasks_by_key, parent_ref) do
          nil ->
            Dependencies.err(
              :parent_task_not_found,
              "Subplan parent_task_id #{inspect(parent_ref)} not found"
            )

          new_parent ->
            {:ok, %{id: parent_ref, logical_key: parent_ref},
             (new_parent["subplan_depth"] || 0) + 1}
        end

      task ->
        cond do
          MapSet.member?(@terminal_task_statuses, task.status) or
              MapSet.member?(acc.superseded_ids, task.id) ->
            Dependencies.err(
              :parent_task_terminal,
              "Cannot create subplan under terminal task `#{task.logical_key}` (status=#{task.status})"
            )

          task.status == "blocked" ->
            Dependencies.err(
              :parent_task_blocked,
              "Cannot create subplan under blocked task `#{task.logical_key}`"
            )

          true ->
            case LoopGuard.check_task_runaway(task, ctx.opts) do
              :ok ->
                {:ok, task, task.subplan_depth + 1}

              {:stalled, info} ->
                Dependencies.err(
                  :parent_task_stalled,
                  info.blocker_summary,
                  info
                )
            end
        end
    end
  end

  defp resolve_parent_task(parent_ref, acc, ctx) do
    case Dependencies.resolve_existing_task(parent_ref, ctx) do
      nil ->
        case Map.get(acc.new_tasks_by_key, parent_ref) do
          nil ->
            Dependencies.err(
              :parent_task_not_found,
              "Parent task #{inspect(parent_ref)} not found"
            )

          new_parent ->
            {:ok, parent_ref, new_parent["subplan_depth"] || 0}
        end

      task ->
        cond do
          MapSet.member?(@terminal_task_statuses, task.status) or
              MapSet.member?(acc.superseded_ids, task.id) ->
            Dependencies.err(
              :parent_task_terminal,
              "Parent task `#{task.logical_key}` is terminal (status=#{task.status})"
            )

          task.status == "blocked" ->
            Dependencies.err(
              :parent_task_blocked,
              "Parent task `#{task.logical_key}` is blocked"
            )

          true ->
            case LoopGuard.check_task_runaway(task, ctx.opts) do
              :ok ->
                {:ok, task.id, task.subplan_depth}

              {:stalled, info} ->
                Dependencies.err(
                  :parent_task_stalled,
                  info.blocker_summary,
                  info
                )
            end
        end
    end
  end

  def compute_task_approval_gate(_spec, "publish", _ctx) do
    %{
      required?: true,
      decision_kind: "git_publish_pr",
      reason:
        "Publication always requires a separate human git_publish_pr approval bound to exact candidate commit"
    }
  end

  def compute_task_approval_gate(spec, "edit", ctx) do
    # Derive amendment semantics strictly from run.current_plan_revision > 0
    is_amendment? = ctx.run.current_plan_revision > 0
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

  def compute_task_approval_gate(spec, kind, ctx) when kind in ["reproduce", "verify"] do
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

  def compute_task_approval_gate(_spec, _kind, _ctx), do: %{required?: false}

  defp path_covered_by?(candidate, authorized) do
    authorized == "." or candidate == authorized or
      String.starts_with?(candidate, authorized <> "/")
  end

  def compute_authorized_write_paths(existing_tasks, opts) do
    explicit = Keyword.get(opts, :authorized_write_paths, [])

    from_tasks =
      existing_tasks
      |> Enum.filter(
        &(&1.kind == "edit" and &1.status not in ["superseded", "cancelled", "awaiting_approval"])
      )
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

  def check_subplan_permissions(perms, %Run{read_only_mode: true}) do
    if perms["write"] == true or perms["publish"] == true or perms["network"] == true do
      Dependencies.err(
        :subplan_permission_escalation,
        "Subplan permissions cannot exceed read-only run permissions"
      )
    else
      :ok
    end
  end

  def check_subplan_permissions(perms, _run) do
    if perms["publish"] == true or perms["production"] == true do
      Dependencies.err(
        :subplan_permission_escalation,
        "Subplan cannot grant publish or production permissions"
      )
    else
      :ok
    end
  end

  def check_subplan_budget(nil, _run), do: :ok

  def check_subplan_budget(cap, %Run{} = run) do
    remaining =
      max(
        0,
        run.credit_limit_micros - run.credits_reported_total_micros -
          run.credits_estimated_outstanding_micros
      )

    if cap <= remaining do
      :ok
    else
      Dependencies.err(
        :subplan_budget_exceeds_remaining,
        "Subplan budget_cap_micros (#{cap}) exceeds remaining run credit budget (#{remaining})"
      )
    end
  end

  def check_subplan_deadline(nil, _run, _now_utc), do: :ok

  def check_subplan_deadline(sec, %Run{deadline_at: run_deadline}, now_utc) do
    subplan_dl = DateTime.add(now_utc, sec, :second)

    if DateTime.compare(subplan_dl, run_deadline) != :gt do
      :ok
    else
      Dependencies.err(
        :subplan_deadline_exceeds_run,
        "Subplan deadline extends beyond run deadline_at"
      )
    end
  end

  def validate_supersede_list(refs, acc, ctx) do
    Enum.reduce_while(refs, {:ok, acc}, fn ref, {:ok, curr} ->
      case Dependencies.resolve_existing_task(ref, ctx) do
        nil ->
          {:halt,
           Dependencies.err(
             :task_not_found,
             "revise_plan cannot supersede unknown task #{inspect(ref)}"
           )}

        task ->
          cond do
            task.status == "completed" ->
              {:halt,
               Dependencies.err(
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

  def check_duplicate_only_rejection(acc, opts) do
    reject_all_dups? = Keyword.get(opts, :reject_duplicate_only, true)

    if reject_all_dups? and acc.new_tasks == [] and acc.skipped_duplicates != [] and
         not acc.has_non_task_ops? do
      Dependencies.err(
        :duplicate_task_rejected,
        "All proposed tasks duplicate active tasks with identical query_fingerprint",
        %{duplicates: Enum.reverse(acc.skipped_duplicates)}
      )
    else
      :ok
    end
  end

  def check_fanout_caps(acc, existing_tasks, opts) do
    existing_active =
      Enum.count(existing_tasks, fn t ->
        t.status not in ["superseded", "cancelled", "failed"] and
          not MapSet.member?(acc.superseded_ids, t.id)
      end)

    LoopGuard.check_fanout(length(acc.new_tasks), existing_active, opts)
  end

  def check_superseded_dependents(existing_tasks, existing_deps, acc) do
    if MapSet.size(acc.superseded_ids) == 0 do
      :ok
    else
      by_id = Map.new(existing_tasks, &{&1.id, &1})

      conflict =
        Enum.find_value(existing_deps, fn dep ->
          if MapSet.member?(acc.superseded_ids, dep.depends_on_task_id) do
            downstream = Map.get(by_id, dep.task_id)
            upstream = Map.get(by_id, dep.depends_on_task_id)

            if downstream != nil and
                 not MapSet.member?(@terminal_task_statuses, downstream.status) and
                 not MapSet.member?(acc.superseded_ids, downstream.id) do
              {upstream, downstream}
            end
          end
        end)

      case conflict do
        nil ->
          :ok

        {upstream, downstream} ->
          Dependencies.err(
            :superseded_task_has_active_dependents,
            "Cannot supersede task `#{upstream.logical_key}` while active downstream task `#{downstream.logical_key}` depends on it; supersede downstream dependents in the same revision",
            %{
              superseded_task: upstream.logical_key,
              dependent_task: downstream.logical_key,
              dependent_status: downstream.status
            }
          )
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Full-DAG Construction, Cycle Detection & Parallelize Validation
  # ---------------------------------------------------------------------------

  def build_full_dag(existing_tasks, existing_deps, acc) do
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
          {:halt,
           Dependencies.err(
             :self_dependency,
             "Task `#{to_key}` cannot depend on itself"
           )}
        else
          {:cont, {:ok, [{from_key, to_key} | edges_acc]}}
        end
      else
        {:error, missing_ref} ->
          {:halt,
           Dependencies.err(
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
end
