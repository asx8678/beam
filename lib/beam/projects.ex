defmodule Beam.Projects do
  @moduledoc """
  Server-authorized Project Registry context (`projects` table).

  Enforces `Beam.Auth.authorize!/3` on all mutations, deeply validates
  registered JSON policies (`named_checks_json`, `sandbox_profile_json`,
  `risk_rules_json`, `allowed_companion_repos_json`, `permitted_connectors_json`,
  `production_branch_patterns_json`), increments `policy_version` and
  proactively invalidates stale pending approvals on policy edits, and provides
  deterministic project matching for goal/PR inputs (`suggest_for_input/1`).
  """

  import Ecto.Changeset
  import Ecto.Query

  alias Beam.{Auth, Repo}
  alias Beam.Schemas.{Project, Run, Validations}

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

  @doc "Lists all registered projects ordered by name."
  @spec list_projects(keyword()) :: [Project.t()]
  def list_projects(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    Project
    |> order_by([p], asc: p.name)
    |> repo.all()
  end

  @doc "Fetches a project by ID, returning `nil` if not found."
  @spec get_project(String.t(), keyword()) :: Project.t() | nil
  def get_project(id, opts \\ []) when is_binary(id) do
    repo = Keyword.get(opts, :repo, Repo)
    repo.get(Project, id)
  end

  @doc "Fetches a project by ID, raising `Ecto.NoResultsError` if not found."
  @spec get_project!(String.t(), keyword()) :: Project.t()
  def get_project!(id, opts \\ []) when is_binary(id) do
    repo = Keyword.get(opts, :repo, Repo)
    repo.get!(Project, id)
  end

  @doc "Fetches a project by unique name, returning `nil` if not found."
  @spec get_project_by_name(String.t(), keyword()) :: Project.t() | nil
  def get_project_by_name(name, opts \\ []) when is_binary(name) do
    repo = Keyword.get(opts, :repo, Repo)
    repo.get_by(Project, name: name)
  end

  @doc "Returns an `%Ecto.Changeset{}` for tracking project form changes."
  @spec change_project(Project.t(), map()) :: Ecto.Changeset.t()
  def change_project(%Project{} = project, attrs \\ %{}) do
    project
    |> Project.changeset(attrs)
    |> validate_policy_configs()
  end

  # ---------------------------------------------------------------------------
  # Server-Authorized CRUD
  # ---------------------------------------------------------------------------

  @doc """
  Creates a new registered project after verifying `operator` authorization and
  validating all structured JSON policies.
  """
  @spec create_project(map(), Auth.Operator.t(), keyword()) ::
          {:ok, Project.t()} | {:error, Ecto.Changeset.t()}
  def create_project(attrs, operator, opts \\ []) when is_map(attrs) do
    Auth.authorize!(operator, :create_project, :projects)
    repo = Keyword.get(opts, :repo, Repo)

    changeset = change_project(%Project{}, attrs)

    if changeset.valid? do
      run_in_tx(repo, fn -> repo.insert(changeset) end)
    else
      {:error, %{changeset | action: :insert}}
    end
  end

  @doc """
  Updates an existing project after verifying `operator` authorization and
  validating all structured JSON policies.

  When any policy-relevant field (`Project.policy_fields/0`) changes, atomically
  increments `policy_version` and invalidates any `'pending'` rows in
  `pending_decisions` for this project's runs bound to an older `policy_version`.
  """
  @spec update_project(Project.t(), map(), Auth.Operator.t(), keyword()) ::
          {:ok, Project.t()} | {:error, Ecto.Changeset.t()}
  def update_project(%Project{} = project, attrs, operator, opts \\ []) when is_map(attrs) do
    Auth.authorize!(operator, :update_project, {:project, project.id})
    repo = Keyword.get(opts, :repo, Repo)

    # Ignore caller-supplied policy_version overrides so monotonic increments stay server-owned.
    sanitized_attrs =
      attrs
      |> Map.delete(:policy_version)
      |> Map.delete("policy_version")

    changeset = change_project(project, sanitized_attrs)
    policy_changed? = policy_changed?(changeset)

    changeset =
      if policy_changed? do
        put_change(changeset, :policy_version, project.policy_version + 1)
      else
        changeset
      end

    if changeset.valid? do
      run_in_tx(repo, fn ->
        case repo.update(changeset) do
          {:ok, %Project{} = updated} ->
            if policy_changed? do
              invalidate_stale_pending_decisions!(repo, updated.id, updated.policy_version)
            end

            {:ok, updated}

          {:error, cs} ->
            {:error, cs}
        end
      end)
    else
      {:error, %{changeset | action: :update}}
    end
  end

  @doc """
  Deletes a registered project after verifying `operator` authorization.
  Returns `{:error, :project_has_runs}` when historical or active runs still
  reference the project (`ON DELETE RESTRICT`).
  """
  @spec delete_project(Project.t(), Auth.Operator.t(), keyword()) ::
          {:ok, Project.t()} | {:error, :project_has_runs | Ecto.Changeset.t()}
  def delete_project(%Project{} = project, operator, opts \\ []) do
    Auth.authorize!(operator, :delete_project, {:project, project.id})
    repo = Keyword.get(opts, :repo, Repo)

    run_in_tx(repo, fn ->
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

  @doc """
  Deterministically matches a PR URL or goal string against registered projects'
  `repo_url`, `name`, and `allowed_companion_repos_json`.

  Returns `{:ok, %{project: %Project{}, reason: atom(), score: pos_integer()}}`
  for the top match, or `:none` when no registered project matches.
  """
  @spec suggest_for_input(String.t() | nil, keyword()) ::
          {:ok, %{project: Project.t(), reason: atom(), score: pos_integer()}} | :none
  def suggest_for_input(input, opts \\ [])

  def suggest_for_input(input, opts) when is_binary(input) do
    case suggest_matches_for_input(input, opts) do
      [top | _] -> {:ok, top}
      [] -> :none
    end
  end

  def suggest_for_input(_, _opts), do: :none

  @doc """
  Returns all matching registered projects ranked by descending deterministic
  match score (tie-broken by `project.name` ascending).
  """
  @spec suggest_matches_for_input(String.t() | nil, keyword()) :: [
          %{project: Project.t(), reason: atom(), score: pos_integer()}
        ]
  def suggest_matches_for_input(input, opts \\ [])

  def suggest_matches_for_input(input, opts) when is_binary(input) do
    trimmed = String.trim(input)

    if trimmed == "" do
      []
    else
      projects = Keyword.get_lazy(opts, :projects, fn -> list_projects(opts) end)
      down_input = String.downcase(trimmed)
      input_urls = extract_normalized_repo_paths(trimmed)

      projects
      |> Enum.map(fn project -> score_project(project, down_input, input_urls) end)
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
            Enum.reduce(Enum.with_index(checks), {[], MapSet.new()}, fn {entry, idx}, {errs, seen} ->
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

      not non_empty_string?(profile) or MapSet.member?(@forbidden_sandbox_profiles, String.downcase(profile)) ->
        {:error, "check #{inspect(name)} has disallowed runner_profile #{inspect(profile)}"}

      not is_boolean(preapproved) ->
        {:error, "check #{inspect(name)} field 'preapproved_offline' must be a boolean"}

      not valid_optional_pos_ints?(entry, ["timeout_sec", "max_memory_mb", "max_pids", "cpu_percent"]) ->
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
              ["disallowed sandbox profile #{inspect(profile_name)}; host/docker execution is prohibited"]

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
            ["entry #{idx} must be a non-empty repo URL/path string or object with 'repo_url'/'url'"]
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

  defp invalidate_stale_pending_decisions!(repo, project_id, new_policy_version) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.query!(
      """
      UPDATE pending_decisions
      SET status = 'invalidated',
          updated_at = ?1
      WHERE status = 'pending'
        AND policy_version < ?2
        AND run_id IN (SELECT id FROM runs WHERE project_id = ?3)
      """,
      [now_iso, new_policy_version, project_id]
    )

    :ok
  end

  defp run_in_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Suggestion Matching Helpers
  # ---------------------------------------------------------------------------

  defp score_project(%Project{} = project, down_input, input_urls) do
    primary_canonical = canonical_repo_path(project.repo_url)
    primary_slug = repo_slug(project.repo_url)
    companion_entries = decode_companion_repos(project.allowed_companion_repos_json)

    candidates =
      [
        if(primary_canonical != "" and repo_path_matches?(primary_canonical, down_input, input_urls),
          do: {100, :repo_url_match}
        ),
        if(
          Enum.any?(companion_entries, fn c ->
            c.canonical != "" and repo_path_matches?(c.canonical, down_input, input_urls)
          end),
          do: {80, :companion_repo_match}
        ),
        if(word_boundary_match?(down_input, String.downcase(project.name)),
          do: {60, :name_match}
        ),
        if(byte_size(primary_slug) >= 3 and word_boundary_match?(down_input, primary_slug),
          do: {40, :repo_slug_match}
        ),
        if(
          Enum.any?(companion_entries, fn c ->
            (byte_size(c.slug) >= 3 and word_boundary_match?(down_input, c.slug)) or
              (byte_size(c.name) >= 3 and word_boundary_match?(down_input, c.name))
          end),
          do: {30, :companion_slug_match}
        )
      ]
      |> Enum.reject(&is_nil/1)

    case candidates do
      [] ->
        nil

      list ->
        {score, reason} = Enum.max_by(list, &elem(&1, 0))
        %{project: project, reason: reason, score: score}
    end
  end

  defp extract_normalized_repo_paths(input) do
    ~r{(?:https?://|ssh://|git@)[^\s"'<>]+}i
    |> Regex.scan(input)
    |> List.flatten()
    |> Enum.map(&canonical_repo_path/1)
    |> Enum.reject(&(&1 == ""))
  end

  defp repo_path_matches?(repo_canonical, down_input, input_urls) do
    Enum.any?(input_urls, fn url_path ->
      url_path == repo_canonical or
        String.starts_with?(url_path, repo_canonical <> "/")
    end) or
      String.contains?(down_input, repo_canonical)
  end

  defp canonical_repo_path(nil), do: ""

  defp canonical_repo_path(url) when is_binary(url) do
    url
    |> String.trim()
    |> String.downcase()
    |> String.replace(~r{\A(?:https?://|ssh://|file://)}, "")
    |> String.replace(~r{\Agit@([^:]+):}, "\\1/")
    |> String.replace(~r{[?#].*\z}, "")
    |> String.replace(~r{\.git\z}, "")
    |> String.trim_trailing("/")
  end

  defp repo_slug(nil), do: ""

  defp repo_slug(url) when is_binary(url) do
    url
    |> canonical_repo_path()
    |> String.split("/", trim: true)
    |> List.last("")
  end

  defp decode_companion_repos(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) ->
        Enum.flat_map(list, fn
          url when is_binary(url) ->
            [%{canonical: canonical_repo_path(url), slug: repo_slug(url), name: ""}]

          %{} = map ->
            url = map["repo_url"] || map["url"] || ""
            name = map["name"] |> to_string() |> String.trim() |> String.downcase()
            [%{canonical: canonical_repo_path(url), slug: repo_slug(url), name: name}]

          _ ->
            []
        end)

      _ ->
        []
    end
  end

  defp decode_companion_repos(_), do: []

  defp word_boundary_match?(_haystack, ""), do: false

  defp word_boundary_match?(haystack, needle) do
    escaped = Regex.escape(needle)
    Regex.match?(~r/(?:^|[^a-z0-9_])#{escaped}(?:$|[^a-z0-9_])/, haystack)
  end
end
