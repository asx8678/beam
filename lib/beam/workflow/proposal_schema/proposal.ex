defmodule Beam.Workflow.ProposalSchema.Proposal do
  @moduledoc false
  alias Beam.Workflow.ProposalSchema.Fields
  alias Beam.Redactor
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  @logical_key_regex ~r/\A[a-z0-9][a-z0-9_-]{0,63}\z/
  @allowed_top_keys MapSet.new([
                      "schema_version",
                      "proposal_type",
                      "based_on_revision",
                      "goal",
                      "reason",
                      "requested_workers",
                      "worker_profile",
                      "tasks",
                      "operations"
                    ])
  @supported_ops MapSet.new([
                   "create_task",
                   "create_subplan",
                   "request_workers",
                   "parallelize",
                   "add_dependency",
                   "revise_plan",
                   "require_evidence",
                   "request_verification",
                   "request_test_access",
                   "escalate",
                   "complete_task"
                 ])
  @allowed_task_profiles MapSet.new([
                           "haiku_read_only",
                           "haiku_edit",
                           "haiku_reviewer",
                           "haiku_max_planner",
                           "deterministic_sandbox",
                           "deterministic_git"
                         ])

  def supported_operations, do: Enum.sort(@supported_ops)

  def parse(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) ->
        parse(map)

      {:ok, _other} ->
        Fields.schema_error(
          :invalid_envelope,
          "Proposal JSON must be an object"
        )

      {:error, err} ->
        Fields.schema_error(
          :invalid_json,
          "Invalid proposal JSON: #{Exception.message(err)}"
        )
    end
  end

  def parse(raw) when is_map(raw) do
    map = Fields.stringify_keys(raw)

    with :ok <- validate_top_keys(map),
         :ok <- validate_schema_version(map),
         {:ok, based_on_revision} <- validate_based_on_revision(map),
         {:ok, proposal_type} <- validate_proposal_type(map, based_on_revision),
         {:ok, requested_workers} <- validate_optional_workers(map),
         {:ok, top_profile} <- validate_optional_profile(map["worker_profile"]),
         {:ok, shorthand_ops} <- normalize_shorthand_ops(map, requested_workers, top_profile),
         {:ok, explicit_ops} <- validate_operations(Map.get(map, "operations", []), top_profile) do
      all_ops = shorthand_ops ++ explicit_ops

      reason =
        Fields.non_empty_or_default(
          map["reason"],
          map["goal"] || "Planner #{proposal_type}"
        )

      {:ok,
       %{
         schema_version: Map.get(map, "schema_version", "1.0"),
         proposal_type: proposal_type,
         based_on_revision: based_on_revision,
         goal: map["goal"],
         reason: reason,
         requested_workers:
           requested_workers ||
             Fields.extract_requested_workers(all_ops),
         worker_profile: top_profile,
         operations: all_ops,
         raw_json: map |> Redactor.redact() |> Jason.encode!()
       }}
    end
  end

  def parse(_),
    do:
      Fields.schema_error(
        :invalid_envelope,
        "Proposal must be a JSON string or map"
      )

  def query_fingerprint(task_spec) when is_map(task_spec) do
    kind = Fields.fetch_str(task_spec, "kind", "investigate")

    norm_obj =
      task_spec
      |> Fields.fetch_str("objective", "")
      |> String.downcase()
      |> String.replace(~r/\s+/, " ")
      |> String.trim()

    input_refs =
      task_spec
      |> Fields.fetch_list("input_refs")
      |> Enum.map(&Validations.canonical_json/1)
      |> Enum.sort()

    write_paths =
      task_spec
      |> Fields.fetch_list("write_paths")
      |> Enum.map(&to_string/1)
      |> Enum.sort()

    check_name = Fields.fetch_val(task_spec, "check_name")

    %{
      "kind" => kind,
      "normalized_objective_key" => norm_obj,
      "sorted_input_refs" => input_refs,
      "check_name" => check_name,
      "write_paths" => write_paths
    }
    |> Validations.canonical_json()
    |> Validations.sha256_hex()
  end

  def normalize_task_spec(raw, default_profile \\ nil)

  def normalize_task_spec(raw, default_profile) when is_map(raw) do
    spec = Fields.stringify_keys(raw)
    id = spec["id"] || spec["logical_key"]
    kind = Map.get(spec, "kind", "investigate")
    objective = spec["objective"]
    deliverable = spec["deliverable"] || spec["expected_deliverable"]

    cond do
      not is_binary(id) or not Regex.match?(@logical_key_regex, id) ->
        Fields.schema_error(
          :invalid_task_id,
          "Task id #{inspect(id)} must match ^[a-z0-9][a-z0-9_-]{0,63}$"
        )

      kind not in Task.kinds() ->
        Fields.schema_error(
          :invalid_task_kind,
          "Unsupported task kind #{inspect(kind)}"
        )

      not Fields.non_empty_string?(objective) ->
        Fields.schema_error(
          :missing_objective,
          "Task #{id} requires a non-empty objective"
        )

      not Fields.non_empty_string?(deliverable) ->
        Fields.schema_error(
          :missing_deliverable,
          "Task #{id} requires a non-empty deliverable"
        )

      true ->
        with {:ok, deps} <-
               Fields.normalize_depends_on(
                 Map.get(spec, "depends_on", []),
                 id
               ),
             {:ok, write_paths} <-
               Fields.normalize_write_paths(
                 kind,
                 Map.get(spec, "write_paths", []),
                 id
               ),
             {:ok, profile} <-
               Fields.resolve_worker_profile(
                 kind,
                 spec["worker_profile"] || default_profile,
                 id
               ),
             {:ok, input_refs} <-
               Fields.validate_list_field(spec, "input_refs", id),
             {:ok, acceptance_criteria} <-
               Fields.validate_list_field(
                 spec,
                 "acceptance_criteria",
                 id
               ),
             {:ok, priority} <-
               Fields.validate_priority(
                 Map.get(spec, "priority", 100),
                 id
               ),
             {:ok, permissions} <-
               Fields.validate_permissions(
                 Map.get(spec, "permissions", %{}),
                 id
               ),
             :ok <-
               Fields.validate_optional_non_neg_int(
                 spec["budget_cap_micros"],
                 :budget_cap_micros,
                 id
               ),
             :ok <-
               Fields.validate_optional_pos_int(
                 spec["deadline_sec"],
                 :deadline_sec,
                 id
               ),
             :ok <-
               Fields.validate_optional_non_neg_int(
                 spec["subplan_depth"],
                 :subplan_depth,
                 id
               ),
             :ok <-
               Fields.validate_check_name_for_kind(
                 kind,
                 spec["check_name"],
                 id
               ) do
          normalized = %{
            "id" => id,
            "logical_key" => id,
            "kind" => kind,
            "objective" => String.trim(objective),
            "deliverable" => String.trim(deliverable),
            "depends_on" => deps,
            "worker_profile" => profile,
            "requires_worktree" => kind == "edit",
            "write_paths" => write_paths,
            "input_refs" => input_refs,
            "check_name" => spec["check_name"],
            "acceptance_criteria" => acceptance_criteria,
            "parent_task_id" => spec["parent_task_id"],
            "priority" => priority,
            "deadline_sec" => spec["deadline_sec"],
            "budget_cap_micros" => spec["budget_cap_micros"],
            "permissions" => permissions,
            "subplan_depth" => spec["subplan_depth"],
            "authorize_publish" => spec["authorize_publish"] == true
          }

          {:ok, Map.put(normalized, "query_fingerprint", query_fingerprint(normalized))}
        end
    end
  end

  def normalize_task_spec(_, _default_profile) do
    Fields.schema_error(
      :invalid_task_spec,
      "Task spec must be a JSON object"
    )
  end

  # ---------------------------------------------------------------------------
  # Envelope Validation Helpers
  # ---------------------------------------------------------------------------

  defp validate_top_keys(map) do
    unknown =
      map
      |> Map.keys()
      |> Enum.reject(&MapSet.member?(@allowed_top_keys, &1))

    if unknown == [] do
      :ok
    else
      Fields.schema_error(
        :unknown_properties,
        "Unknown top-level proposal fields: #{Enum.join(unknown, ", ")}"
      )
    end
  end

  defp validate_schema_version(%{"schema_version" => v}) when v != "1.0" do
    Fields.schema_error(
      :unsupported_schema_version,
      "Unsupported schema_version #{inspect(v)}; expected \"1.0\""
    )
  end

  defp validate_schema_version(_), do: :ok

  defp validate_proposal_type(%{"proposal_type" => "initial"}, based_on_revision)
       when is_integer(based_on_revision) and based_on_revision > 0 do
    Fields.schema_error(
      :invalid_proposal_type,
      "proposal_type \"initial\" is not allowed when based_on_revision > 0 (must be \"amendment\")"
    )
  end

  defp validate_proposal_type(%{"proposal_type" => t}, _based_on)
       when t in ["initial", "amendment"],
       do: {:ok, t}

  defp validate_proposal_type(%{"proposal_type" => t}, _based_on),
    do:
      Fields.schema_error(
        :invalid_proposal_type,
        "Invalid proposal_type #{inspect(t)}"
      )

  defp validate_proposal_type(_map, 0), do: {:ok, "initial"}

  defp validate_proposal_type(_map, _based_on), do: {:ok, "amendment"}

  defp validate_based_on_revision(%{"based_on_revision" => rev})
       when is_integer(rev) and rev >= 0 do
    {:ok, rev}
  end

  defp validate_based_on_revision(_) do
    Fields.schema_error(
      :missing_based_on_revision,
      "Proposal requires integer based_on_revision >= 0"
    )
  end

  defp validate_optional_workers(%{"requested_workers" => nil}), do: {:ok, nil}

  defp validate_optional_workers(%{"requested_workers" => n})
       when is_integer(n) and n >= 1 and n <= 32 do
    {:ok, n}
  end

  defp validate_optional_workers(%{"requested_workers" => n}) do
    Fields.schema_error(
      :invalid_requested_workers,
      "requested_workers must be integer 1..32, got #{inspect(n)}"
    )
  end

  defp validate_optional_workers(_), do: {:ok, nil}

  def validate_optional_profile(nil), do: {:ok, nil}

  def validate_optional_profile(profile) when is_binary(profile) do
    if MapSet.member?(@allowed_task_profiles, profile) do
      {:ok, profile}
    else
      Fields.schema_error(
        :invalid_worker_profile,
        "Unsupported worker_profile #{inspect(profile)}"
      )
    end
  end

  def validate_optional_profile(other) do
    Fields.schema_error(
      :invalid_worker_profile,
      "worker_profile must be a string, got #{inspect(other)}"
    )
  end

  defp normalize_shorthand_ops(map, requested_workers, top_profile) do
    worker_ops =
      if is_integer(requested_workers) do
        [
          %{
            "op" => "request_workers",
            "requested_workers" => requested_workers,
            "worker_profile" => top_profile,
            "reason" => map["reason"] || "Top-level requested_workers"
          }
        ]
      else
        []
      end

    case Map.get(map, "tasks") do
      nil ->
        {:ok, worker_ops}

      tasks when is_list(tasks) ->
        Enum.reduce_while(tasks, {:ok, []}, fn raw_task, {:ok, acc} ->
          case normalize_task_spec(raw_task, top_profile) do
            {:ok, norm_task} ->
              {:cont, {:ok, [%{"op" => "create_task", "task" => norm_task} | acc]}}

            {:error, err} ->
              {:halt, {:error, err}}
          end
        end)
        |> case do
          {:ok, task_ops} -> {:ok, worker_ops ++ Enum.reverse(task_ops)}
          {:error, err} -> {:error, err}
        end

      _ ->
        Fields.schema_error(
          :invalid_tasks,
          "Top-level tasks must be an array"
        )
    end
  end

  defp validate_operations(ops, _default_profile) when not is_list(ops) do
    Fields.schema_error(
      :invalid_operations,
      "operations must be a JSON array"
    )
  end

  defp validate_operations(ops, default_profile) do
    ops
    |> Enum.with_index()
    |> Enum.reduce_while({:ok, []}, fn {raw_op, idx}, {:ok, acc} ->
      case validate_single_operation(raw_op, idx, default_profile) do
        {:ok, norm_op} -> {:cont, {:ok, [norm_op | acc]}}
        {:error, err} -> {:halt, {:error, err}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, err} -> {:error, err}
    end
  end

  # ---------------------------------------------------------------------------
  # Per-Operation Validators (All 11 Operations)
  # ---------------------------------------------------------------------------

  defp validate_single_operation(raw, idx, default_profile) when is_map(raw) do
    op_map = Fields.stringify_keys(raw)
    op_name = op_map["op"]

    if not MapSet.member?(@supported_ops, op_name) do
      Fields.schema_error(
        :unsupported_operation,
        "Operation ##{idx} has unsupported op #{inspect(op_name)}"
      )
    else
      Beam.Workflow.ProposalSchema.Operations.do_validate_op(
        op_name,
        op_map,
        idx,
        default_profile
      )
    end
  end

  defp validate_single_operation(_raw, idx, _default_profile) do
    Fields.schema_error(
      :invalid_operation,
      "Operation ##{idx} must be a JSON object"
    )
  end
end
