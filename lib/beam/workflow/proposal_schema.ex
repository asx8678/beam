defmodule Beam.Workflow.ProposalSchema do
  @moduledoc """
  JSON schema parser and normalizer for dynamic planner proposals and
  amendments covering all 11 Section 4.4 runtime workflow operations:

  1. `create_task`
  2. `create_subplan`
  3. `request_workers`
  4. `parallelize`
  5. `add_dependency`
  6. `revise_plan`
  7. `require_evidence`
  8. `request_verification`
  9. `request_test_access`
  10. `escalate`
  11. `complete_task`

  Supports both shorthand top-level `requested_workers` + `tasks[]` envelopes
  and explicit typed `operations[]` envelopes, normalizing shorthand keys into
  canonical typed operations before `Beam.Workflow.Validator` runs.
  """

  alias Beam.Schemas.{EvidenceItem, Task, TaskDependency, Validations}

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
                           "opus_planner",
                           "opus_reviewer",
                           "deterministic_sandbox",
                           "deterministic_git"
                         ])

  @escalation_targets MapSet.new(["opus_strategy", "opus_final_review", "human_blocker"])

  @doc "Lists all 11 supported operation names."
  @spec supported_operations() :: [String.t()]
  def supported_operations, do: Enum.sort(@supported_ops)

  @doc """
  Parses and validates a raw JSON string or Elixir map proposal into a
  canonical normalized map with `operations` list.
  """
  @spec parse(String.t() | map()) :: {:ok, map()} | {:error, map()}
  def parse(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) ->
        parse(map)

      {:ok, _other} ->
        schema_error(:invalid_envelope, "Proposal JSON must be an object")

      {:error, err} ->
        schema_error(:invalid_json, "Invalid proposal JSON: #{Exception.message(err)}")
    end
  end

  def parse(raw) when is_map(raw) do
    map = stringify_keys(raw)

    with :ok <- validate_top_keys(map),
         :ok <- validate_schema_version(map),
         {:ok, proposal_type} <- validate_proposal_type(map),
         {:ok, based_on_revision} <- validate_based_on_revision(map),
         {:ok, requested_workers} <- validate_optional_workers(map),
         {:ok, top_profile} <- validate_optional_profile(map["worker_profile"]),
         {:ok, shorthand_ops} <- normalize_shorthand_ops(map, requested_workers, top_profile),
         {:ok, explicit_ops} <- validate_operations(Map.get(map, "operations", []), top_profile) do
      all_ops = shorthand_ops ++ explicit_ops
      reason = non_empty_or_default(map["reason"], map["goal"] || "Planner #{proposal_type}")

      {:ok,
       %{
         schema_version: Map.get(map, "schema_version", "1.0"),
         proposal_type: proposal_type,
         based_on_revision: based_on_revision,
         goal: map["goal"],
         reason: reason,
         requested_workers: requested_workers || extract_requested_workers(all_ops),
         worker_profile: top_profile,
         operations: all_ops,
         raw_json: Jason.encode!(map)
       }}
    end
  end

  def parse(_), do: schema_error(:invalid_envelope, "Proposal must be a JSON string or map")

  @doc """
  Computes the canonical 64-character lowercase hex SHA-256 `query_fingerprint`
  for duplicate-task detection (`Beam.Workflow.LoopGuard` & SQLite
  `idx_tasks_dedup_active`).
  """
  @spec query_fingerprint(map()) :: String.t()
  def query_fingerprint(task_spec) when is_map(task_spec) do
    kind = fetch_str(task_spec, "kind", "investigate")

    norm_obj =
      task_spec
      |> fetch_str("objective", "")
      |> String.downcase()
      |> String.replace(~r/\s+/, " ")
      |> String.trim()

    input_refs =
      task_spec
      |> fetch_list("input_refs")
      |> Enum.map(&Validations.canonical_json/1)
      |> Enum.sort()

    write_paths =
      task_spec
      |> fetch_list("write_paths")
      |> Enum.map(&to_string/1)
      |> Enum.sort()

    check_name = fetch_val(task_spec, "check_name")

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

  @doc """
  Validates and normalizes a single `task_spec` map.
  """
  @spec normalize_task_spec(map(), String.t() | nil) :: {:ok, map()} | {:error, map()}
  def normalize_task_spec(raw, default_profile \\ nil)

  def normalize_task_spec(raw, default_profile) when is_map(raw) do
    spec = stringify_keys(raw)
    id = spec["id"] || spec["logical_key"]
    kind = Map.get(spec, "kind", "investigate")
    objective = spec["objective"]
    deliverable = spec["deliverable"] || spec["expected_deliverable"]

    cond do
      not is_binary(id) or not Regex.match?(@logical_key_regex, id) ->
        schema_error(
          :invalid_task_id,
          "Task id #{inspect(id)} must match ^[a-z0-9][a-z0-9_-]{0,63}$"
        )

      kind not in Task.kinds() ->
        schema_error(:invalid_task_kind, "Unsupported task kind #{inspect(kind)}")

      not non_empty_string?(objective) ->
        schema_error(:missing_objective, "Task #{id} requires a non-empty objective")

      not non_empty_string?(deliverable) ->
        schema_error(:missing_deliverable, "Task #{id} requires a non-empty deliverable")

      true ->
        with {:ok, deps} <- normalize_depends_on(Map.get(spec, "depends_on", []), id),
             {:ok, write_paths} <- normalize_write_paths(kind, Map.get(spec, "write_paths", []), id),
             {:ok, profile} <- resolve_worker_profile(kind, spec["worker_profile"] || default_profile, id),
             {:ok, input_refs} <- validate_list_field(spec, "input_refs", id),
             {:ok, acceptance_criteria} <- validate_list_field(spec, "acceptance_criteria", id),
             {:ok, priority} <- validate_priority(Map.get(spec, "priority", 100), id),
             {:ok, permissions} <- validate_permissions(Map.get(spec, "permissions", %{}), id),
             :ok <- validate_optional_non_neg_int(spec["budget_cap_micros"], :budget_cap_micros, id),
             :ok <- validate_optional_pos_int(spec["deadline_sec"], :deadline_sec, id),
             :ok <- validate_optional_non_neg_int(spec["subplan_depth"], :subplan_depth, id),
             :ok <- validate_check_name_for_kind(kind, spec["check_name"], id) do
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
    schema_error(:invalid_task_spec, "Task spec must be a JSON object")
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
      schema_error(:unknown_properties, "Unknown top-level proposal fields: #{Enum.join(unknown, ", ")}")
    end
  end

  defp validate_schema_version(%{"schema_version" => v}) when v != "1.0" do
    schema_error(:unsupported_schema_version, "Unsupported schema_version #{inspect(v)}; expected \"1.0\"")
  end

  defp validate_schema_version(_), do: :ok

  defp validate_proposal_type(%{"proposal_type" => t}) when t in ["initial", "amendment"], do: {:ok, t}
  defp validate_proposal_type(%{"proposal_type" => t}), do: schema_error(:invalid_proposal_type, "Invalid proposal_type #{inspect(t)}")
  defp validate_proposal_type(%{"based_on_revision" => 0}), do: {:ok, "initial"}
  defp validate_proposal_type(_), do: {:ok, "amendment"}

  defp validate_based_on_revision(%{"based_on_revision" => rev})
       when is_integer(rev) and rev >= 0 do
    {:ok, rev}
  end

  defp validate_based_on_revision(_) do
    schema_error(:missing_based_on_revision, "Proposal requires integer based_on_revision >= 0")
  end

  defp validate_optional_workers(%{"requested_workers" => nil}), do: {:ok, nil}

  defp validate_optional_workers(%{"requested_workers" => n})
       when is_integer(n) and n >= 1 and n <= 32 do
    {:ok, n}
  end

  defp validate_optional_workers(%{"requested_workers" => n}) do
    schema_error(:invalid_requested_workers, "requested_workers must be integer 1..32, got #{inspect(n)}")
  end

  defp validate_optional_workers(_), do: {:ok, nil}

  defp validate_optional_profile(nil), do: {:ok, nil}

  defp validate_optional_profile(profile) when is_binary(profile) do
    if MapSet.member?(@allowed_task_profiles, profile) do
      {:ok, profile}
    else
      schema_error(:invalid_worker_profile, "Unsupported worker_profile #{inspect(profile)}")
    end
  end

  defp validate_optional_profile(other) do
    schema_error(:invalid_worker_profile, "worker_profile must be a string, got #{inspect(other)}")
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
            {:ok, norm_task} -> {:cont, {:ok, [%{"op" => "create_task", "task" => norm_task} | acc]}}
            {:error, err} -> {:halt, {:error, err}}
          end
        end)
        |> case do
          {:ok, task_ops} -> {:ok, worker_ops ++ Enum.reverse(task_ops)}
          {:error, err} -> {:error, err}
        end

      _ ->
        schema_error(:invalid_tasks, "Top-level tasks must be an array")
    end
  end

  defp validate_operations(ops, _default_profile) when not is_list(ops) do
    schema_error(:invalid_operations, "operations must be a JSON array")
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
    op_map = stringify_keys(raw)
    op_name = op_map["op"]

    if not MapSet.member?(@supported_ops, op_name) do
      schema_error(:unsupported_operation, "Operation ##{idx} has unsupported op #{inspect(op_name)}")
    else
      do_validate_op(op_name, op_map, idx, default_profile)
    end
  end

  defp validate_single_operation(_raw, idx, _default_profile) do
    schema_error(:invalid_operation, "Operation ##{idx} must be a JSON object")
  end

  defp do_validate_op("create_task", op, _idx, default_profile) do
    task_raw = op["task"] || Map.drop(op, ["op"])

    with {:ok, norm_task} <- normalize_task_spec(task_raw, default_profile) do
      {:ok, %{"op" => "create_task", "task" => norm_task}}
    end
  end

  defp do_validate_op("create_subplan", op, idx, default_profile) do
    subplan_id = op["subplan_id"]
    objective = op["objective"]
    criteria = Map.get(op, "acceptance_criteria", [])
    tasks = op["tasks"]

    cond do
      not is_binary(subplan_id) or not Regex.match?(@logical_key_regex, subplan_id) ->
        schema_error(:invalid_subplan_id, "Operation ##{idx} create_subplan requires valid subplan_id")

      not non_empty_string?(objective) ->
        schema_error(:missing_objective, "create_subplan #{subplan_id} requires non-empty objective")

      not is_list(criteria) ->
        schema_error(:invalid_acceptance_criteria, "create_subplan #{subplan_id} acceptance_criteria must be an array")

      not is_list(tasks) or tasks == [] ->
        schema_error(:empty_subplan_tasks, "create_subplan #{subplan_id} requires non-empty tasks[]")

      true ->
        with {:ok, deps} <- normalize_depends_on(Map.get(op, "depends_on", []), subplan_id),
             {:ok, perms} <- validate_permissions(Map.get(op, "permissions", %{}), subplan_id),
             :ok <- validate_optional_non_neg_int(op["budget_cap_micros"], :budget_cap_micros, subplan_id),
             :ok <- validate_optional_pos_int(op["deadline_sec"], :deadline_sec, subplan_id),
             {:ok, norm_tasks} <- normalize_task_list(tasks, default_profile) do
          {:ok,
           %{
             "op" => "create_subplan",
             "subplan_id" => subplan_id,
             "objective" => String.trim(objective),
             "acceptance_criteria" => criteria,
             "tasks" => norm_tasks,
             "parent_task_id" => op["parent_task_id"],
             "permissions" => perms,
             "budget_cap_micros" => op["budget_cap_micros"],
             "deadline_sec" => op["deadline_sec"],
             "depends_on" => deps
           }}
        end
    end
  end

  defp do_validate_op("request_workers", op, idx, _default_profile) do
    count = op["requested_workers"]

    with :ok <-
           if(is_integer(count) and count >= 1 and count <= 32,
             do: :ok,
             else: schema_error(:invalid_requested_workers, "Operation ##{idx} requested_workers must be 1..32")
           ),
         {:ok, profile} <- validate_optional_profile(op["worker_profile"]) do
      {:ok,
       %{
         "op" => "request_workers",
         "requested_workers" => count,
         "worker_profile" => profile,
         "reason" => op["reason"]
       }}
    end
  end

  defp do_validate_op("parallelize", op, idx, _default_profile) do
    task_ids = op["task_ids"]
    max_p = op["max_parallel"]

    cond do
      not is_list(task_ids) or length(task_ids) < 2 or not Enum.all?(task_ids, &non_empty_string?/1) ->
        schema_error(:invalid_parallelize, "Operation ##{idx} parallelize requires task_ids[] with >= 2 ids")

      not is_nil(max_p) and (not is_integer(max_p) or max_p < 1 or max_p > 32) ->
        schema_error(:invalid_parallelize, "Operation ##{idx} max_parallel must be 1..32")

      true ->
        {:ok, %{"op" => "parallelize", "task_ids" => task_ids, "max_parallel" => max_p}}
    end
  end

  defp do_validate_op("add_dependency", op, idx, _default_profile) do
    task_id = op["task_id"]
    dep_id = op["depends_on_task_id"]
    mode = Map.get(op, "satisfaction_mode", "completed_confirmed")

    cond do
      not non_empty_string?(task_id) or not non_empty_string?(dep_id) ->
        schema_error(:invalid_dependency, "Operation ##{idx} add_dependency requires task_id and depends_on_task_id")

      task_id == dep_id ->
        schema_error(:self_dependency, "Task #{task_id} cannot depend on itself")

      mode not in TaskDependency.satisfaction_modes() ->
        schema_error(:invalid_satisfaction_mode, "Unsupported satisfaction_mode #{inspect(mode)}")

      true ->
        {:ok,
         %{
           "op" => "add_dependency",
           "task_id" => task_id,
           "depends_on_task_id" => dep_id,
           "satisfaction_mode" => mode
         }}
    end
  end

  defp do_validate_op("revise_plan", op, idx, default_profile) do
    reason = op["reason"]
    supersede = op["supersede_task_ids"]
    replacements = Map.get(op, "replacement_tasks", [])
    preserve = Map.get(op, "preserve_evidence_ids", [])

    cond do
      not non_empty_string?(reason) ->
        schema_error(:missing_reason, "Operation ##{idx} revise_plan requires a non-empty reason")

      not is_list(supersede) or not Enum.all?(supersede, &non_empty_string?/1) ->
        schema_error(:invalid_supersede_task_ids, "Operation ##{idx} revise_plan requires supersede_task_ids[]")

      not is_list(replacements) ->
        schema_error(:invalid_replacement_tasks, "Operation ##{idx} replacement_tasks must be an array")

      not is_list(preserve) or not Enum.all?(preserve, &non_empty_string?/1) ->
        schema_error(:invalid_preserve_evidence_ids, "Operation ##{idx} preserve_evidence_ids must be string array")

      true ->
        with {:ok, norm_replacements} <- normalize_task_list(replacements, default_profile) do
          {:ok,
           %{
             "op" => "revise_plan",
             "reason" => String.trim(reason),
             "supersede_task_ids" => supersede,
             "replacement_tasks" => norm_replacements,
             "preserve_evidence_ids" => preserve
           }}
        end
    end
  end

  defp do_validate_op("require_evidence", op, idx, _default_profile) do
    task_id = op["task_id"]
    kind = op["evidence_kind"]
    source = op["required_source"]
    max_age = op["max_age_sec"]

    cond do
      not non_empty_string?(task_id) ->
        schema_error(:invalid_require_evidence, "Operation ##{idx} require_evidence requires task_id")

      kind not in EvidenceItem.evidence_kinds() ->
        schema_error(:invalid_evidence_kind, "Unsupported evidence_kind #{inspect(kind)}")

      not non_empty_string?(source) ->
        schema_error(:invalid_require_evidence, "Operation ##{idx} require_evidence requires required_source")

      not is_nil(max_age) and (not is_integer(max_age) or max_age <= 0) ->
        schema_error(:invalid_max_age, "Operation ##{idx} max_age_sec must be a positive integer")

      true ->
        {:ok,
         %{
           "op" => "require_evidence",
           "task_id" => task_id,
           "evidence_kind" => kind,
           "required_source" => String.trim(source),
           "max_age_sec" => max_age,
           "require_confirmation" => Map.get(op, "require_confirmation", true) == true,
           "independent_review" => Map.get(op, "independent_review", false) == true
         }}
    end
  end

  defp do_validate_op("request_verification", op, idx, _default_profile) do
    check_name = op["check_name"]

    cond do
      not non_empty_string?(check_name) ->
        schema_error(:invalid_request_verification, "Operation ##{idx} request_verification requires check_name")

      not is_list(Map.get(op, "input_refs", [])) ->
        schema_error(:invalid_input_refs, "Operation ##{idx} input_refs must be an array")

      true ->
        {:ok,
         %{
           "op" => "request_verification",
           "check_name" => String.trim(check_name),
           "task_id" => op["task_id"],
           "candidate_commit_sha" => op["candidate_commit_sha"],
           "baseline_commit_sha" => op["baseline_commit_sha"],
           "input_refs" => Map.get(op, "input_refs", []),
           "independent_reviewer" => Map.get(op, "independent_reviewer", false) == true
         }}
    end
  end

  defp do_validate_op("request_test_access", op, idx, _default_profile) do
    task_id = op["task_id"]
    check_name = op["check_name"]
    operation = op["operation"]
    resource = op["resource"]
    purpose = op["purpose"]
    ttl_sec = Map.get(op, "ttl_sec", 300)

    cond do
      not non_empty_string?(task_id) ->
        schema_error(:invalid_request_test_access, "Operation ##{idx} request_test_access requires task_id")

      not non_empty_string?(check_name) ->
        schema_error(:invalid_request_test_access, "Operation ##{idx} request_test_access requires check_name")

      not non_empty_string?(operation) ->
        schema_error(:invalid_request_test_access, "Operation ##{idx} request_test_access requires operation")

      not is_map(resource) ->
        schema_error(:invalid_request_test_access, "Operation ##{idx} request_test_access requires resource object")

      not non_empty_string?(purpose) ->
        schema_error(:invalid_request_test_access, "Operation ##{idx} request_test_access requires purpose")

      not is_integer(ttl_sec) or ttl_sec < 30 or ttl_sec > 900 ->
        schema_error(:invalid_ttl, "Operation ##{idx} ttl_sec must be integer 30..900")

      true ->
        {:ok,
         %{
           "op" => "request_test_access",
           "task_id" => task_id,
           "check_name" => String.trim(check_name),
           "operation" => String.trim(operation),
           "resource" => stringify_keys(resource),
           "purpose" => String.trim(purpose),
           "runner_profile" => op["runner_profile"],
           "ttl_sec" => ttl_sec,
           "pinned_inputs" => Map.get(op, "pinned_inputs", [])
         }}
    end
  end

  defp do_validate_op("escalate", op, idx, _default_profile) do
    decision_id = op["decision_id"]
    target = op["target"]
    reason = op["reason"]
    question = op["decision_question"]

    cond do
      not non_empty_string?(decision_id) ->
        schema_error(:invalid_escalate, "Operation ##{idx} escalate requires decision_id")

      not MapSet.member?(@escalation_targets, target) ->
        schema_error(:invalid_escalation_target, "Unsupported escalate target #{inspect(target)}")

      not non_empty_string?(reason) ->
        schema_error(:invalid_escalate, "Operation ##{idx} escalate requires reason")

      not non_empty_string?(question) ->
        schema_error(:invalid_escalate, "Operation ##{idx} escalate requires decision_question")

      true ->
        {:ok,
         %{
           "op" => "escalate",
           "decision_id" => String.trim(decision_id),
           "target" => target,
           "reason" => String.trim(reason),
           "decision_question" => String.trim(question),
           "alternatives" => Map.get(op, "alternatives", []),
           "evidence_item_ids" => Map.get(op, "evidence_item_ids", [])
         }}
    end
  end

  defp do_validate_op("complete_task", op, idx, _default_profile) do
    task_id = op["task_id"]
    attempt_id = op["attempt_id"]
    result_status = op["result_status"]
    summary = op["deliverable_summary"]

    cond do
      not non_empty_string?(task_id) or not non_empty_string?(attempt_id) ->
        schema_error(:invalid_complete_task, "Operation ##{idx} complete_task requires task_id and attempt_id")

      result_status not in ["confirmed", "unknown"] ->
        schema_error(:invalid_result_status, "complete_task result_status must be 'confirmed' or 'unknown'")

      not non_empty_string?(summary) ->
        schema_error(:invalid_complete_task, "Operation ##{idx} complete_task requires deliverable_summary")

      not is_list(Map.get(op, "citations", [])) ->
        schema_error(:invalid_citations, "Operation ##{idx} citations must be an array")

      true ->
        {:ok,
         %{
           "op" => "complete_task",
           "task_id" => task_id,
           "attempt_id" => attempt_id,
           "result_status" => result_status,
           "deliverable_summary" => String.trim(summary),
           "citations" => Map.get(op, "citations", []),
           "artifact_refs" => Map.get(op, "artifact_refs", []),
           "proposed_followups" => Map.get(op, "proposed_followups", [])
         }}
    end
  end

  # ---------------------------------------------------------------------------
  # Field Normalization Helpers
  # ---------------------------------------------------------------------------

  defp normalize_task_list(tasks, default_profile) do
    Enum.reduce_while(tasks, {:ok, []}, fn raw_task, {:ok, acc} ->
      case normalize_task_spec(raw_task, default_profile) do
        {:ok, norm} -> {:cont, {:ok, [norm | acc]}}
        {:error, err} -> {:halt, {:error, err}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, err} -> {:error, err}
    end
  end

  defp normalize_depends_on(deps, owner_id) when is_list(deps) do
    Enum.reduce_while(deps, {:ok, []}, fn item, {:ok, acc} ->
      case item do
        dep_id when is_binary(dep_id) and dep_id != "" ->
          if dep_id == owner_id do
            {:halt, schema_error(:self_dependency, "Task #{owner_id} cannot depend on itself")}
          else
            {:cont, {:ok, [%{"task_id" => dep_id, "satisfaction_mode" => "completed_confirmed"} | acc]}}
          end

        dep_map when is_map(dep_map) ->
          m = stringify_keys(dep_map)
          dep_id = m["task_id"] || m["depends_on_task_id"]
          mode = Map.get(m, "satisfaction_mode", "completed_confirmed")

          cond do
            not non_empty_string?(dep_id) ->
              {:halt, schema_error(:invalid_dependency, "Task #{owner_id} dependency requires task_id")}

            dep_id == owner_id ->
              {:halt, schema_error(:self_dependency, "Task #{owner_id} cannot depend on itself")}

            mode not in TaskDependency.satisfaction_modes() ->
              {:halt, schema_error(:invalid_satisfaction_mode, "Unsupported satisfaction_mode #{inspect(mode)}")}

            true ->
              {:cont, {:ok, [%{"task_id" => dep_id, "satisfaction_mode" => mode} | acc]}}
          end

        _ ->
          {:halt, schema_error(:invalid_dependency, "Task #{owner_id} depends_on entries must be strings or objects")}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, err} -> {:error, err}
    end
  end

  defp normalize_depends_on(_, owner_id) do
    schema_error(:invalid_dependency, "Task #{owner_id} depends_on must be an array")
  end

  defp normalize_write_paths("edit", paths, id) when is_list(paths) and paths != [] do
    Enum.reduce_while(paths, {:ok, []}, fn raw, {:ok, acc} ->
      case Validations.normalize_posix_path(raw) do
        {:ok, norm} -> {:cont, {:ok, [norm | acc]}}
        {:error, reason} -> {:halt, schema_error(:invalid_write_path, "Task #{id} invalid write_path #{inspect(raw)}: #{reason}")}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, list |> Enum.uniq() |> Enum.sort()}
      {:error, err} -> {:error, err}
    end
  end

  defp normalize_write_paths("edit", _, id) do
    schema_error(:missing_write_paths, "Edit task #{id} must specify non-empty write_paths")
  end

  defp normalize_write_paths(_non_edit, [], _id), do: {:ok, []}
  defp normalize_write_paths(_non_edit, nil, _id), do: {:ok, []}

  defp normalize_write_paths(kind, _paths, id) do
    schema_error(:disallowed_write_paths, "Non-edit task #{id} (kind=#{kind}) must have empty write_paths")
  end

  defp resolve_worker_profile(kind, nil, _id), do: {:ok, default_profile_for_kind(kind)}

  defp resolve_worker_profile(kind, profile, id) when is_binary(profile) do
    allowed = allowed_profiles_for_kind(kind)

    if profile in allowed do
      {:ok, profile}
    else
      schema_error(
        :invalid_worker_profile_for_kind,
        "Task #{id} (kind=#{kind}) cannot use worker_profile #{inspect(profile)} (allowed: #{Enum.join(allowed, ", ")})"
      )
    end
  end

  defp resolve_worker_profile(_kind, other, id) do
    schema_error(:invalid_worker_profile, "Task #{id} invalid worker_profile #{inspect(other)}")
  end

  defp default_profile_for_kind("investigate"), do: "haiku_read_only"
  defp default_profile_for_kind("edit"), do: "haiku_edit"
  defp default_profile_for_kind("reproduce"), do: "deterministic_sandbox"
  defp default_profile_for_kind("verify"), do: "deterministic_sandbox"
  defp default_profile_for_kind("publish"), do: "deterministic_git"

  defp allowed_profiles_for_kind("investigate"),
    do: ["haiku_read_only", "haiku_reviewer", "haiku_max_planner", "opus_planner", "opus_reviewer"]

  defp allowed_profiles_for_kind("edit"), do: ["haiku_edit"]
  defp allowed_profiles_for_kind("reproduce"), do: ["deterministic_sandbox"]
  defp allowed_profiles_for_kind("verify"), do: ["deterministic_sandbox"]
  defp allowed_profiles_for_kind("publish"), do: ["deterministic_git"]

  defp validate_list_field(spec, key, id) do
    case Map.get(spec, key, []) do
      list when is_list(list) -> {:ok, list}
      _ -> schema_error(:invalid_field, "Task #{id} field #{key} must be an array")
    end
  end

  defp validate_priority(p, _id) when is_integer(p) and p >= 0 and p <= 1000, do: {:ok, p}
  defp validate_priority(p, id), do: schema_error(:invalid_priority, "Task #{id} priority must be 0..1000, got #{inspect(p)}")

  defp validate_permissions(perms, _id) when is_map(perms), do: {:ok, stringify_keys(perms)}
  defp validate_permissions(_, id), do: schema_error(:invalid_permissions, "Task #{id} permissions must be a JSON object")

  defp validate_optional_non_neg_int(nil, _field, _id), do: :ok
  defp validate_optional_non_neg_int(v, _field, _id) when is_integer(v) and v >= 0, do: :ok
  defp validate_optional_non_neg_int(v, field, id), do: schema_error(:invalid_field, "Task #{id} #{field} must be >= 0, got #{inspect(v)}")

  defp validate_optional_pos_int(nil, _field, _id), do: :ok
  defp validate_optional_pos_int(v, _field, _id) when is_integer(v) and v > 0, do: :ok
  defp validate_optional_pos_int(v, field, id), do: schema_error(:invalid_field, "Task #{id} #{field} must be > 0, got #{inspect(v)}")

  defp validate_check_name_for_kind(kind, name, id) when kind in ["reproduce", "verify"] do
    if non_empty_string?(name) do
      :ok
    else
      schema_error(:missing_check_name, "Task #{id} (kind=#{kind}) requires a registered check_name")
    end
  end

  defp validate_check_name_for_kind(_kind, _name, _id), do: :ok

  defp extract_requested_workers(ops) do
    case Enum.find(ops, &(&1["op"] == "request_workers")) do
      %{"requested_workers" => n} -> n
      _ -> 1
    end
  end

  defp non_empty_string?(val), do: is_binary(val) and String.trim(val) != ""

  defp non_empty_or_default(val, default) do
    if non_empty_string?(val), do: String.trim(val), else: default
  end

  defp stringify_keys(map) when is_map(map) do
    Map.new(map, fn {k, v} -> {to_string(k), stringify_nested(v)} end)
  end

  defp stringify_nested(%_{} = struct), do: struct
  defp stringify_nested(map) when is_map(map), do: stringify_keys(map)
  defp stringify_nested(list) when is_list(list), do: Enum.map(list, &stringify_nested/1)
  defp stringify_nested(other), do: other

  defp fetch_val(map, key) do
    Map.get(map, key) || Map.get(map, String.to_atom(key))
  rescue
    ArgumentError -> Map.get(map, key)
  end

  defp fetch_str(map, key, default) do
    case fetch_val(map, key) do
      s when is_binary(s) -> s
      a when is_atom(a) and not is_nil(a) -> Atom.to_string(a)
      _ -> default
    end
  end

  defp fetch_list(map, key) do
    case fetch_val(map, key) do
      l when is_list(l) -> l
      _ -> []
    end
  end

  defp schema_error(code, reason) do
    {:error, %{code: code, reason: reason, details: %{}}}
  end
end
