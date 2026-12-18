defmodule Beam.Workflow.ProposalSchema.Operations do
  @moduledoc false
  alias Beam.Workflow.ProposalSchema.Fields
  alias Beam.Workflow.ProposalSchema.Proposal
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.TaskDependency
  @logical_key_regex ~r/\A[a-z0-9][a-z0-9_-]{0,63}\z/
  @escalation_targets MapSet.new(["opus_strategy", "opus_final_review", "human_blocker"])

  def do_validate_op("create_task", op, _idx, default_profile) do
    task_raw = op["task"] || Map.drop(op, ["op"])

    with {:ok, norm_task} <-
           Proposal.normalize_task_spec(task_raw, default_profile) do
      {:ok, %{"op" => "create_task", "task" => norm_task}}
    end
  end

  def do_validate_op("create_subplan", op, idx, default_profile) do
    subplan_id = op["subplan_id"]
    objective = op["objective"]
    criteria = Map.get(op, "acceptance_criteria", [])
    tasks = op["tasks"]

    cond do
      not is_binary(subplan_id) or not Regex.match?(@logical_key_regex, subplan_id) ->
        Fields.schema_error(
          :invalid_subplan_id,
          "Operation ##{idx} create_subplan requires valid subplan_id"
        )

      not Fields.non_empty_string?(objective) ->
        Fields.schema_error(
          :missing_objective,
          "create_subplan #{subplan_id} requires non-empty objective"
        )

      not is_list(criteria) ->
        Fields.schema_error(
          :invalid_acceptance_criteria,
          "create_subplan #{subplan_id} acceptance_criteria must be an array"
        )

      not is_list(tasks) or tasks == [] ->
        Fields.schema_error(
          :empty_subplan_tasks,
          "create_subplan #{subplan_id} requires non-empty tasks[]"
        )

      true ->
        with {:ok, deps} <-
               Fields.normalize_depends_on(
                 Map.get(op, "depends_on", []),
                 subplan_id
               ),
             {:ok, perms} <-
               Fields.validate_permissions(
                 Map.get(op, "permissions", %{}),
                 subplan_id
               ),
             :ok <-
               Fields.validate_optional_non_neg_int(
                 op["budget_cap_micros"],
                 :budget_cap_micros,
                 subplan_id
               ),
             :ok <-
               Fields.validate_optional_pos_int(
                 op["deadline_sec"],
                 :deadline_sec,
                 subplan_id
               ),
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

  def do_validate_op("request_workers", op, idx, _default_profile) do
    count = op["requested_workers"]

    with :ok <-
           if(is_integer(count) and count >= 1 and count <= 32,
             do: :ok,
             else:
               Fields.schema_error(
                 :invalid_requested_workers,
                 "Operation ##{idx} requested_workers must be 1..32"
               )
           ),
         {:ok, profile} <-
           Proposal.validate_optional_profile(op["worker_profile"]) do
      {:ok,
       %{
         "op" => "request_workers",
         "requested_workers" => count,
         "worker_profile" => profile,
         "reason" => op["reason"]
       }}
    end
  end

  def do_validate_op("parallelize", op, idx, _default_profile) do
    task_ids = op["task_ids"]
    max_p = op["max_parallel"]

    cond do
      not is_list(task_ids) or length(task_ids) < 2 or
          not Enum.all?(task_ids, &Fields.non_empty_string?/1) ->
        Fields.schema_error(
          :invalid_parallelize,
          "Operation ##{idx} parallelize requires task_ids[] with >= 2 ids"
        )

      not is_nil(max_p) and (not is_integer(max_p) or max_p < 1 or max_p > 32) ->
        Fields.schema_error(
          :invalid_parallelize,
          "Operation ##{idx} max_parallel must be 1..32"
        )

      true ->
        {:ok, %{"op" => "parallelize", "task_ids" => task_ids, "max_parallel" => max_p}}
    end
  end

  def do_validate_op("add_dependency", op, idx, _default_profile) do
    task_id = op["task_id"]
    dep_id = op["depends_on_task_id"]
    mode = Map.get(op, "satisfaction_mode", "completed_confirmed")

    cond do
      not Fields.non_empty_string?(task_id) or
          not Fields.non_empty_string?(dep_id) ->
        Fields.schema_error(
          :invalid_dependency,
          "Operation ##{idx} add_dependency requires task_id and depends_on_task_id"
        )

      task_id == dep_id ->
        Fields.schema_error(
          :self_dependency,
          "Task #{task_id} cannot depend on itself"
        )

      mode not in TaskDependency.satisfaction_modes() ->
        Fields.schema_error(
          :invalid_satisfaction_mode,
          "Unsupported satisfaction_mode #{inspect(mode)}"
        )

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

  def do_validate_op("revise_plan", op, idx, default_profile) do
    reason = op["reason"]
    supersede = op["supersede_task_ids"]
    replacements = Map.get(op, "replacement_tasks", [])
    preserve = Map.get(op, "preserve_evidence_ids", [])

    cond do
      not Fields.non_empty_string?(reason) ->
        Fields.schema_error(
          :missing_reason,
          "Operation ##{idx} revise_plan requires a non-empty reason"
        )

      not is_list(supersede) or
          not Enum.all?(supersede, &Fields.non_empty_string?/1) ->
        Fields.schema_error(
          :invalid_supersede_task_ids,
          "Operation ##{idx} revise_plan requires supersede_task_ids[]"
        )

      not is_list(replacements) ->
        Fields.schema_error(
          :invalid_replacement_tasks,
          "Operation ##{idx} replacement_tasks must be an array"
        )

      not is_list(preserve) or
          not Enum.all?(preserve, &Fields.non_empty_string?/1) ->
        Fields.schema_error(
          :invalid_preserve_evidence_ids,
          "Operation ##{idx} preserve_evidence_ids must be string array"
        )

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

  def do_validate_op("require_evidence", op, idx, _default_profile) do
    task_id = op["task_id"]
    kind = op["evidence_kind"]
    source = op["required_source"]
    max_age = op["max_age_sec"]

    cond do
      not Fields.non_empty_string?(task_id) ->
        Fields.schema_error(
          :invalid_require_evidence,
          "Operation ##{idx} require_evidence requires task_id"
        )

      kind not in EvidenceItem.evidence_kinds() ->
        Fields.schema_error(
          :invalid_evidence_kind,
          "Unsupported evidence_kind #{inspect(kind)}"
        )

      not Fields.non_empty_string?(source) ->
        Fields.schema_error(
          :invalid_require_evidence,
          "Operation ##{idx} require_evidence requires required_source"
        )

      not is_nil(max_age) and (not is_integer(max_age) or max_age <= 0) ->
        Fields.schema_error(
          :invalid_max_age,
          "Operation ##{idx} max_age_sec must be a positive integer"
        )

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

  def do_validate_op("request_verification", op, idx, _default_profile) do
    check_name = op["check_name"]

    cond do
      not Fields.non_empty_string?(check_name) ->
        Fields.schema_error(
          :invalid_request_verification,
          "Operation ##{idx} request_verification requires check_name"
        )

      not is_list(Map.get(op, "input_refs", [])) ->
        Fields.schema_error(
          :invalid_input_refs,
          "Operation ##{idx} input_refs must be an array"
        )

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

  def do_validate_op("request_test_access", op, idx, _default_profile) do
    task_id = op["task_id"]
    check_name = op["check_name"]
    operation = op["operation"]
    resource = op["resource"]
    purpose = op["purpose"]
    ttl_sec = Map.get(op, "ttl_sec", 300)

    cond do
      not Fields.non_empty_string?(task_id) ->
        Fields.schema_error(
          :invalid_request_test_access,
          "Operation ##{idx} request_test_access requires task_id"
        )

      not Fields.non_empty_string?(check_name) ->
        Fields.schema_error(
          :invalid_request_test_access,
          "Operation ##{idx} request_test_access requires check_name"
        )

      not Fields.non_empty_string?(operation) ->
        Fields.schema_error(
          :invalid_request_test_access,
          "Operation ##{idx} request_test_access requires operation"
        )

      not is_map(resource) ->
        Fields.schema_error(
          :invalid_request_test_access,
          "Operation ##{idx} request_test_access requires resource object"
        )

      not Fields.non_empty_string?(purpose) ->
        Fields.schema_error(
          :invalid_request_test_access,
          "Operation ##{idx} request_test_access requires purpose"
        )

      not is_integer(ttl_sec) or ttl_sec < 30 or ttl_sec > 900 ->
        Fields.schema_error(
          :invalid_ttl,
          "Operation ##{idx} ttl_sec must be integer 30..900"
        )

      true ->
        {:ok,
         %{
           "op" => "request_test_access",
           "task_id" => task_id,
           "check_name" => String.trim(check_name),
           "operation" => String.trim(operation),
           "resource" => Fields.stringify_keys(resource),
           "purpose" => String.trim(purpose),
           "runner_profile" => op["runner_profile"],
           "ttl_sec" => ttl_sec,
           "pinned_inputs" => Map.get(op, "pinned_inputs", [])
         }}
    end
  end

  def do_validate_op("escalate", op, idx, _default_profile) do
    decision_id = op["decision_id"]
    target = op["target"]
    reason = op["reason"]
    question = op["decision_question"]

    cond do
      not Fields.non_empty_string?(decision_id) ->
        Fields.schema_error(
          :invalid_escalate,
          "Operation ##{idx} escalate requires decision_id"
        )

      not MapSet.member?(@escalation_targets, target) ->
        Fields.schema_error(
          :invalid_escalation_target,
          "Unsupported escalate target #{inspect(target)}"
        )

      not Fields.non_empty_string?(reason) ->
        Fields.schema_error(
          :invalid_escalate,
          "Operation ##{idx} escalate requires reason"
        )

      not Fields.non_empty_string?(question) ->
        Fields.schema_error(
          :invalid_escalate,
          "Operation ##{idx} escalate requires decision_question"
        )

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

  def do_validate_op("complete_task", op, idx, _default_profile) do
    task_id = op["task_id"]
    attempt_id = op["attempt_id"]
    result_status = op["result_status"]
    summary = op["deliverable_summary"]

    cond do
      not Fields.non_empty_string?(task_id) or
          not Fields.non_empty_string?(attempt_id) ->
        Fields.schema_error(
          :invalid_complete_task,
          "Operation ##{idx} complete_task requires task_id and attempt_id"
        )

      result_status not in ["confirmed", "unknown"] ->
        Fields.schema_error(
          :invalid_result_status,
          "complete_task result_status must be 'confirmed' or 'unknown'"
        )

      not Fields.non_empty_string?(summary) ->
        Fields.schema_error(
          :invalid_complete_task,
          "Operation ##{idx} complete_task requires deliverable_summary"
        )

      not is_list(Map.get(op, "citations", [])) ->
        Fields.schema_error(
          :invalid_citations,
          "Operation ##{idx} citations must be an array"
        )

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
      case Proposal.normalize_task_spec(raw_task, default_profile) do
        {:ok, norm} -> {:cont, {:ok, [norm | acc]}}
        {:error, err} -> {:halt, {:error, err}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, err} -> {:error, err}
    end
  end
end
