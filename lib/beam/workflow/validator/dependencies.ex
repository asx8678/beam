defmodule Beam.Workflow.Validator.Dependencies do
  @moduledoc false
  alias Beam.Workflow.Validator.Admission
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  @terminal_task_statuses MapSet.new(["completed", "failed", "superseded", "cancelled"])

  def check_dag_acyclic(node_keys, all_edges) do
    case Admission.kahn_sort(node_keys, all_edges) do
      {:ok, order} ->
        {:ok, order}

      {:error, :cycle_detected} ->
        err(:dependency_cycle_detected, "Proposed dependencies introduce a cycle in the task DAG")
    end
  end

  def validate_parallelize_ops([], _existing_tasks, _acc, _all_edges), do: :ok

  def validate_parallelize_ops(ops, existing_tasks, acc, all_edges) do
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
    Enum.any?(paths1, fn p1 ->
      Enum.any?(paths2, &Admission.paths_overlap?(p1, &1))
    end)
  end

  def do_kahn(queue, adj, in_deg, order, total) do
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

  def resolve_existing_task(ref, ctx) do
    Map.get(ctx.existing_by_id, ref) || Map.get(ctx.existing_by_key, ref)
  end

  def resolve_task_uuid_if_existing(ref, ctx) do
    case resolve_existing_task(ref, ctx) do
      nil -> nil
      t -> t.id
    end
  end

  def resolve_target_task_for_dep(ref, acc, ctx) do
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

  def ensure_mutable_for_dep(ref, status)
      when status in ["completed", "failed", "cancelled", "superseded"] do
    err(:cannot_modify_terminal_task, "Cannot add dependency to #{status} task `#{ref}`")
  end

  def ensure_mutable_for_dep(ref, status)
      when status in ["claimed", "running", "awaiting_integration"] do
    err(
      :cannot_modify_in_flight_task,
      "Cannot add dependency to in-flight task `#{ref}` (status=#{status}); supersede it instead"
    )
  end

  def ensure_mutable_for_dep(_ref, _status), do: :ok

  def resolve_non_terminal_task(ref, acc, ctx) do
    cond do
      Map.has_key?(acc.new_tasks_by_key, ref) ->
        {:ok, ref}

      task = resolve_existing_task(ref, ctx) ->
        if MapSet.member?(@terminal_task_statuses, task.status) or
             MapSet.member?(acc.superseded_ids, task.id) do
          err(
            :cannot_modify_terminal_task,
            "Cannot request test access for terminal task `#{task.logical_key}` (status=#{task.status})"
          )
        else
          {:ok, task.logical_key}
        end

      true ->
        err(:task_not_found, "Referenced task #{inspect(ref)} not found")
    end
  end

  def resolve_any_non_superseded_task(ref, acc, ctx) do
    cond do
      Map.has_key?(acc.new_tasks_by_key, ref) ->
        {:ok, ref}

      task = resolve_existing_task(ref, ctx) ->
        if task.status in ["superseded", "cancelled"] or
             MapSet.member?(acc.superseded_ids, task.id) do
          err(:task_superseded, "Referenced task `#{task.logical_key}` is #{task.status}")
        else
          {:ok, task.logical_key}
        end

      true ->
        err(:task_not_found, "Referenced task #{inspect(ref)} not found")
    end
  end

  def evaluate_sandbox_policy(req, ctx) do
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

  def decode_named_checks(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  def decode_named_checks(_), do: []

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  def maybe_inherit_budget(task, nil), do: task

  def maybe_inherit_budget(task, cap), do: Map.put_new(task, "budget_cap_micros", cap)

  def maybe_inherit_deadline(task, nil), do: task

  def maybe_inherit_deadline(task, sec), do: Map.put_new(task, "deadline_sec", sec)

  def err(code, reason, details \\ %{}) do
    {:error, %{code: code, reason: reason, details: details}}
  end
end
