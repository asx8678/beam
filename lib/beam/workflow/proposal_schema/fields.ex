defmodule Beam.Workflow.ProposalSchema.Fields do
  @moduledoc false

  alias Beam.Schemas.TaskDependency
  alias Beam.Schemas.Validations

  def normalize_depends_on(deps, owner_id) when is_list(deps) do
    Enum.reduce_while(deps, {:ok, []}, fn item, {:ok, acc} ->
      case item do
        dep_id when is_binary(dep_id) and dep_id != "" ->
          if dep_id == owner_id do
            {:halt, schema_error(:self_dependency, "Task #{owner_id} cannot depend on itself")}
          else
            {:cont,
             {:ok, [%{"task_id" => dep_id, "satisfaction_mode" => "completed_confirmed"} | acc]}}
          end

        dep_map when is_map(dep_map) ->
          m = stringify_keys(dep_map)
          dep_id = m["task_id"] || m["depends_on_task_id"]
          mode = Map.get(m, "satisfaction_mode", "completed_confirmed")

          cond do
            not non_empty_string?(dep_id) ->
              {:halt,
               schema_error(:invalid_dependency, "Task #{owner_id} dependency requires task_id")}

            dep_id == owner_id ->
              {:halt, schema_error(:self_dependency, "Task #{owner_id} cannot depend on itself")}

            mode not in TaskDependency.satisfaction_modes() ->
              {:halt,
               schema_error(
                 :invalid_satisfaction_mode,
                 "Unsupported satisfaction_mode #{inspect(mode)}"
               )}

            true ->
              {:cont, {:ok, [%{"task_id" => dep_id, "satisfaction_mode" => mode} | acc]}}
          end

        _ ->
          {:halt,
           schema_error(
             :invalid_dependency,
             "Task #{owner_id} depends_on entries must be strings or objects"
           )}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, err} -> {:error, err}
    end
  end

  def normalize_depends_on(_, owner_id) do
    schema_error(:invalid_dependency, "Task #{owner_id} depends_on must be an array")
  end

  def normalize_write_paths("edit", paths, id) when is_list(paths) and paths != [] do
    Enum.reduce_while(paths, {:ok, []}, fn raw, {:ok, acc} ->
      case Validations.normalize_posix_path(raw) do
        {:ok, norm} ->
          {:cont, {:ok, [norm | acc]}}

        {:error, reason} ->
          {:halt,
           schema_error(
             :invalid_write_path,
             "Task #{id} invalid write_path #{inspect(raw)}: #{reason}"
           )}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, list |> Enum.uniq() |> Enum.sort()}
      {:error, err} -> {:error, err}
    end
  end

  def normalize_write_paths("edit", _, id) do
    schema_error(:missing_write_paths, "Edit task #{id} must specify non-empty write_paths")
  end

  def normalize_write_paths(_non_edit, [], _id), do: {:ok, []}

  def normalize_write_paths(_non_edit, nil, _id), do: {:ok, []}

  def normalize_write_paths(kind, _paths, id) do
    schema_error(
      :disallowed_write_paths,
      "Non-edit task #{id} (kind=#{kind}) must have empty write_paths"
    )
  end

  def resolve_worker_profile(kind, nil, _id), do: {:ok, default_profile_for_kind(kind)}

  def resolve_worker_profile(kind, profile, id) when is_binary(profile) do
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

  def resolve_worker_profile(_kind, other, id) do
    schema_error(:invalid_worker_profile, "Task #{id} invalid worker_profile #{inspect(other)}")
  end

  defp default_profile_for_kind("investigate"), do: "haiku_read_only"

  defp default_profile_for_kind("edit"), do: "haiku_edit"

  defp default_profile_for_kind("reproduce"), do: "deterministic_sandbox"

  defp default_profile_for_kind("verify"), do: "deterministic_sandbox"

  defp default_profile_for_kind("publish"), do: "deterministic_git"

  defp allowed_profiles_for_kind("investigate"),
    do: ["haiku_read_only", "haiku_reviewer", "haiku_max_planner"]

  defp allowed_profiles_for_kind("edit"), do: ["haiku_edit"]

  defp allowed_profiles_for_kind("reproduce"), do: ["deterministic_sandbox"]

  defp allowed_profiles_for_kind("verify"), do: ["deterministic_sandbox"]

  defp allowed_profiles_for_kind("publish"), do: ["deterministic_git"]

  def validate_list_field(spec, key, id) do
    case Map.get(spec, key, []) do
      list when is_list(list) -> {:ok, list}
      _ -> schema_error(:invalid_field, "Task #{id} field #{key} must be an array")
    end
  end

  def validate_priority(p, _id) when is_integer(p) and p >= 0 and p <= 1000, do: {:ok, p}

  def validate_priority(p, id),
    do: schema_error(:invalid_priority, "Task #{id} priority must be 0..1000, got #{inspect(p)}")

  def validate_permissions(perms, _id) when is_map(perms), do: {:ok, stringify_keys(perms)}

  def validate_permissions(_, id),
    do: schema_error(:invalid_permissions, "Task #{id} permissions must be a JSON object")

  def validate_optional_non_neg_int(nil, _field, _id), do: :ok

  def validate_optional_non_neg_int(v, _field, _id) when is_integer(v) and v >= 0, do: :ok

  def validate_optional_non_neg_int(v, field, id),
    do: schema_error(:invalid_field, "Task #{id} #{field} must be >= 0, got #{inspect(v)}")

  def validate_optional_pos_int(nil, _field, _id), do: :ok

  def validate_optional_pos_int(v, _field, _id) when is_integer(v) and v > 0, do: :ok

  def validate_optional_pos_int(v, field, id),
    do: schema_error(:invalid_field, "Task #{id} #{field} must be > 0, got #{inspect(v)}")

  def validate_check_name_for_kind(kind, name, id) when kind in ["reproduce", "verify"] do
    if non_empty_string?(name) do
      :ok
    else
      schema_error(
        :missing_check_name,
        "Task #{id} (kind=#{kind}) requires a registered check_name"
      )
    end
  end

  def validate_check_name_for_kind(_kind, _name, _id), do: :ok

  def extract_requested_workers(ops) do
    case Enum.find(ops, &(&1["op"] == "request_workers")) do
      %{"requested_workers" => n} -> n
      _ -> 1
    end
  end

  def non_empty_string?(val), do: is_binary(val) and String.trim(val) != ""

  def non_empty_or_default(val, default) do
    if non_empty_string?(val), do: String.trim(val), else: default
  end

  def stringify_keys(map) when is_map(map) do
    Map.new(map, fn {k, v} -> {to_string(k), stringify_nested(v)} end)
  end

  defp stringify_nested(%_{} = struct), do: struct

  defp stringify_nested(map) when is_map(map), do: stringify_keys(map)

  defp stringify_nested(list) when is_list(list), do: Enum.map(list, &stringify_nested/1)

  defp stringify_nested(other), do: other

  def fetch_val(map, key) do
    Map.get(map, key) || Map.get(map, String.to_atom(key))
  rescue
    ArgumentError -> Map.get(map, key)
  end

  def fetch_str(map, key, default) do
    case fetch_val(map, key) do
      s when is_binary(s) -> s
      a when is_atom(a) and not is_nil(a) -> Atom.to_string(a)
      _ -> default
    end
  end

  def fetch_list(map, key) do
    case fetch_val(map, key) do
      l when is_list(l) -> l
      _ -> []
    end
  end

  def schema_error(code, reason) do
    {:error, %{code: code, reason: reason, details: %{}}}
  end
end
