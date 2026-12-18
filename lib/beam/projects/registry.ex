defmodule Beam.Projects.Registry do
  @moduledoc false
  alias Beam.Projects.Matching
  alias Beam.Projects.PolicyChanges
  import Ecto.Changeset
  import Ecto.Query
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run

  @forbidden_connector_secret_keys MapSet.new([
                                     "token",
                                     "pat",
                                     "ado_pat",
                                     "azure_devops_pat",
                                     "password",
                                     "passwd",
                                     "secret",
                                     "client_secret",
                                     "api_key",
                                     "private_key",
                                     "authorization",
                                     "access_token",
                                     "refresh_token"
                                   ])
  @forbidden_sandbox_profiles MapSet.new([
                                "host",
                                "local_host",
                                "unsafe_host",
                                "none",
                                "docker"
                              ])

  # ---------------------------------------------------------------------------
  # Queries
  # ---------------------------------------------------------------------------

  def list_projects(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    Project
    |> order_by([p], asc: p.name)
    |> repo.all()
  end

  def get_project(id, opts \\ []) when is_binary(id) do
    repo = Keyword.get(opts, :repo, Repo)
    repo.get(Project, id)
  end

  def get_project!(id, opts \\ []) when is_binary(id) do
    repo = Keyword.get(opts, :repo, Repo)
    repo.get!(Project, id)
  end

  def get_project_by_name(name, opts \\ []) when is_binary(name) do
    repo = Keyword.get(opts, :repo, Repo)
    repo.get_by(Project, name: name)
  end

  def change_project(%Project{} = project, attrs \\ %{}) do
    project
    |> Project.changeset(attrs)
    |> validate_policy_configs()
  end

  # ---------------------------------------------------------------------------
  # Server-Authorized CRUD
  # ---------------------------------------------------------------------------

  def create_project(attrs, operator, opts \\ []) when is_map(attrs) do
    Auth.authorize!(operator, :create_project, :projects)
    repo = Keyword.get(opts, :repo, Repo)

    changeset = change_project(%Project{}, attrs)

    if changeset.valid? do
      PolicyChanges.run_in_tx(repo, fn -> repo.insert(changeset) end)
    else
      {:error, %{changeset | action: :insert}}
    end
  end

  def update_project(%Project{} = project, attrs, operator, opts \\ []) when is_map(attrs) do
    Auth.authorize!(operator, :update_project, {:project, project.id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    actor = PolicyChanges.actor_id(operator)

    # Ignore caller-supplied policy_version overrides so monotonic increments stay server-owned.
    sanitized_attrs =
      attrs
      |> Map.delete(:policy_version)
      |> Map.delete("policy_version")

    tx_result =
      PolicyChanges.run_in_tx(repo, fn ->
        case repo.get(Project, project.id) do
          nil ->
            {:error, :project_not_found}

          %Project{} = current_project ->
            changeset = change_project(current_project, sanitized_attrs)
            policy_changed? = policy_changed?(changeset)

            changeset =
              if policy_changed? do
                put_change(changeset, :policy_version, current_project.policy_version + 1)
              else
                changeset
              end

            if changeset.valid? do
              case repo.update(changeset) do
                {:ok, %Project{} = updated} ->
                  events =
                    if policy_changed? do
                      PolicyChanges.invalidate_stale_pending_decisions!(
                        repo,
                        updated.id,
                        updated.policy_version,
                        actor
                      )
                    else
                      []
                    end

                  {:ok, {updated, events}}

                {:error, cs} ->
                  {:error, cs}
              end
            else
              {:error, %{changeset | action: :update}}
            end
        end
      end)

    case tx_result do
      {:ok, {%Project{} = updated, events}} ->
        if broadcast? and events != [] and not repo.in_transaction?() do
          Events.broadcast_after_commit(events)
        end

        {:ok, updated}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def delete_project(%Project{} = project, operator, opts \\ []) do
    Auth.authorize!(operator, :delete_project, {:project, project.id})
    repo = Keyword.get(opts, :repo, Repo)

    PolicyChanges.run_in_tx(repo, fn ->
      has_runs? =
        Run
        |> where([r], r.project_id == ^project.id)
        |> repo.exists?()

      if has_runs? do
        {:error, :project_has_runs}
      else
        repo.delete(project)
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Deterministic Project Suggestion
  # ---------------------------------------------------------------------------

  def suggest_for_input(input, opts \\ [])

  def suggest_for_input(input, opts) when is_binary(input) do
    case suggest_matches_for_input(input, opts) do
      [top | _] -> {:ok, top}
      [] -> :none
    end
  end

  def suggest_for_input(_, _opts), do: :none

  def suggest_matches_for_input(input, opts \\ [])

  def suggest_matches_for_input(input, opts) when is_binary(input) do
    trimmed = String.trim(input)

    if trimmed == "" do
      []
    else
      projects = Keyword.get_lazy(opts, :projects, fn -> list_projects(opts) end)
      down_input = String.downcase(trimmed)
      input_urls = Matching.extract_normalized_repo_paths(trimmed)

      projects
      |> Enum.map(fn project ->
        Matching.score_project(project, down_input, input_urls)
      end)
      |> Enum.reject(&is_nil/1)
      |> Enum.sort_by(fn %{score: score, project: p} -> {-score, p.name} end)
    end
  end

  def suggest_matches_for_input(_, _opts), do: []

  # ---------------------------------------------------------------------------
  # Deep Policy JSON Validations
  # ---------------------------------------------------------------------------

  defp validate_policy_configs(changeset) do
    changeset
    |> validate_named_checks_json()
    |> validate_sandbox_profile_json()
    |> validate_risk_rules_json()
    |> validate_allowed_companion_repos_json()
    |> validate_permitted_connectors_json()
    |> validate_production_branch_patterns_json()
  end

  defp validate_named_checks_json(changeset) do
    validate_decoded_json(changeset, :named_checks_json, fn checks ->
      cond do
        not is_list(checks) ->
          ["must be a JSON array"]

        true ->
          {errors, _seen} =
            Enum.reduce(Enum.with_index(checks), {[], MapSet.new()}, fn {entry, idx},
                                                                        {errs, seen} ->
              case validate_named_check_entry(entry, idx, seen) do
                {:ok, name} -> {errs, MapSet.put(seen, name)}
                {:error, msg} -> {[msg | errs], seen}
              end
            end)

          Enum.reverse(errors)
      end
    end)
  end

  defp validate_named_check_entry(entry, idx, seen) when is_map(entry) do
    name = entry["name"]
    command = entry["command"]
    profile = Map.get(entry, "runner_profile", "ex_sandbox_bwrap_offline")
    preapproved = Map.get(entry, "preapproved_offline", false)

    cond do
      not non_empty_string?(name) ->
        {:error, "entry #{idx} must include a non-empty string 'name'"}

      MapSet.member?(seen, name) ->
        {:error, "duplicate check name #{inspect(name)}"}

      not valid_check_command?(command) ->
        {:error, "check #{inspect(name)} must include a non-empty string or argv list 'command'"}

      not non_empty_string?(profile) or
          MapSet.member?(@forbidden_sandbox_profiles, String.downcase(profile)) ->
        {:error, "check #{inspect(name)} has disallowed runner_profile #{inspect(profile)}"}

      not is_boolean(preapproved) ->
        {:error, "check #{inspect(name)} field 'preapproved_offline' must be a boolean"}

      not valid_optional_pos_ints?(entry, [
        "timeout_sec",
        "max_memory_mb",
        "max_pids",
        "cpu_percent"
      ]) ->
        {:error, "check #{inspect(name)} resource bounds must be positive integers"}

      true ->
        {:ok, name}
    end
  end

  defp validate_named_check_entry(_entry, idx, _seen) do
    {:error, "entry #{idx} must be a JSON object"}
  end

  defp valid_check_command?(cmd) when is_binary(cmd), do: String.trim(cmd) != ""

  defp valid_check_command?([_ | _] = argv), do: Enum.all?(argv, &non_empty_string?/1)

  defp valid_check_command?(_), do: false

  defp validate_sandbox_profile_json(changeset) do
    validate_decoded_json(changeset, :sandbox_profile_json, fn profile_map ->
      cond do
        not is_map(profile_map) ->
          ["must be a JSON object"]

        true ->
          profile_name = profile_map["profile"] || profile_map["default_profile"]

          cond do
            not is_nil(profile_name) and
                (not non_empty_string?(profile_name) or
                   MapSet.member?(@forbidden_sandbox_profiles, String.downcase(profile_name))) ->
              [
                "disallowed sandbox profile #{inspect(profile_name)}; host/docker execution is prohibited"
              ]

            not valid_optional_pos_ints?(profile_map, [
              "timeout_sec",
              "max_memory_mb",
              "max_pids",
              "cpu_percent",
              "max_output_bytes"
            ]) ->
              ["sandbox resource limits must be positive integers"]

            true ->
              []
          end
      end
    end)
  end

  defp validate_risk_rules_json(changeset) do
    validate_decoded_json(changeset, :risk_rules_json, fn rules ->
      if not is_map(rules) do
        ["must be a JSON object"]
      else
        list_keys = [
          "critical_paths",
          "complex_paths",
          "critical_keywords",
          "complex_keywords",
          "shared_resources",
          "production_routing",
          "permissions_paths",
          "data_integrity_paths"
        ]

        invalid_key =
          Enum.find(list_keys, fn k ->
            case Map.fetch(rules, k) do
              :error -> false
              {:ok, v} when is_list(v) -> not Enum.all?(v, &non_empty_string?/1)
              {:ok, _} -> true
            end
          end)

        if invalid_key do
          ["risk rule #{inspect(invalid_key)} must be an array of non-empty strings"]
        else
          []
        end
      end
    end)
  end

  defp validate_allowed_companion_repos_json(changeset) do
    validate_decoded_json(changeset, :allowed_companion_repos_json, fn repos ->
      if not is_list(repos) do
        ["must be a JSON array"]
      else
        invalid =
          Enum.with_index(repos)
          |> Enum.find(fn {entry, _idx} -> not valid_companion_repo?(entry) end)

        case invalid do
          nil ->
            []

          {_entry, idx} ->
            [
              "entry #{idx} must be a non-empty repo URL/path string or object with 'repo_url'/'url'"
            ]
        end
      end
    end)
  end

  defp valid_companion_repo?(entry) when is_binary(entry), do: String.trim(entry) != ""

  defp valid_companion_repo?(entry) when is_map(entry) do
    non_empty_string?(entry["repo_url"] || entry["url"])
  end

  defp valid_companion_repo?(_), do: false

  defp validate_permitted_connectors_json(changeset) do
    validate_decoded_json(changeset, :permitted_connectors_json, fn connectors ->
      if not is_list(connectors) do
        ["must be a JSON array"]
      else
        connectors
        |> Enum.with_index()
        |> Enum.flat_map(fn {entry, idx} -> validate_connector_entry(entry, idx) end)
      end
    end)
  end

  defp validate_connector_entry(entry, idx) when is_map(entry) do
    cond do
      not non_empty_string?(entry["connector"]) ->
        ["entry #{idx} must include a non-empty string 'connector'"]

      contains_forbidden_secret_key?(entry) ->
        ["entry #{idx} must not store credentials or secrets in project policy JSON"]

      true ->
        []
    end
  end

  defp validate_connector_entry(_entry, idx) do
    ["entry #{idx} must be a JSON object"]
  end

  defp contains_forbidden_secret_key?(map) when is_map(map) do
    Enum.any?(map, fn {k, v} ->
      MapSet.member?(@forbidden_connector_secret_keys, String.downcase(to_string(k))) or
        contains_forbidden_secret_key?(v)
    end)
  end

  defp contains_forbidden_secret_key?(list) when is_list(list) do
    Enum.any?(list, &contains_forbidden_secret_key?/1)
  end

  defp contains_forbidden_secret_key?(_), do: false

  defp validate_production_branch_patterns_json(changeset) do
    validate_decoded_json(changeset, :production_branch_patterns_json, fn patterns ->
      cond do
        not is_list(patterns) ->
          ["must be a JSON array"]

        not Enum.all?(patterns, &non_empty_string?/1) ->
          ["must contain only non-empty branch pattern strings"]

        true ->
          []
      end
    end)
  end

  defp validate_decoded_json(changeset, field, validator_fun) do
    if Keyword.has_key?(changeset.errors, field) do
      changeset
    else
      case get_field(changeset, field) do
        json when is_binary(json) ->
          case Jason.decode(json) do
            {:ok, decoded} ->
              Enum.reduce(validator_fun.(decoded), changeset, fn msg, cs ->
                add_error(cs, field, msg)
              end)

            {:error, _} ->
              changeset
          end

        _ ->
          changeset
      end
    end
  end

  defp valid_optional_pos_ints?(map, keys) do
    Enum.all?(keys, fn key ->
      case Map.fetch(map, key) do
        :error -> true
        {:ok, nil} -> true
        {:ok, val} when is_integer(val) and val > 0 -> true
        {:ok, _} -> false
      end
    end)
  end

  defp non_empty_string?(val), do: is_binary(val) and String.trim(val) != ""

  # ---------------------------------------------------------------------------
  # Policy Version & Stale Pending Decision Invalidation
  # ---------------------------------------------------------------------------

  defp policy_changed?(changeset) do
    Enum.any?(Project.policy_fields(), &Map.has_key?(changeset.changes, &1))
  end
end
