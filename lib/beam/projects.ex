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

  alias Beam.Auth
  alias Beam.Schemas.Project

  @doc "Lists all registered projects ordered by name."
  @spec list_projects(keyword()) :: [Project.t()]
  defdelegate list_projects(opts \\ []), to: Beam.Projects.Registry

  @doc "Fetches a project by ID, returning `nil` if not found."
  @spec get_project(String.t(), keyword()) :: Project.t() | nil
  defdelegate get_project(id, opts \\ []), to: Beam.Projects.Registry

  @doc "Fetches a project by ID, raising `Ecto.NoResultsError` if not found."
  @spec get_project!(String.t(), keyword()) :: Project.t()
  defdelegate get_project!(id, opts \\ []), to: Beam.Projects.Registry

  @doc "Fetches a project by unique name, returning `nil` if not found."
  @spec get_project_by_name(String.t(), keyword()) :: Project.t() | nil
  defdelegate get_project_by_name(name, opts \\ []), to: Beam.Projects.Registry

  @doc "Returns an `%Ecto.Changeset{}` for tracking project form changes."
  @spec change_project(Project.t(), map()) :: Ecto.Changeset.t()
  defdelegate change_project(project, attrs \\ %{}), to: Beam.Projects.Registry

  @doc """
  Creates a new registered project after verifying `operator` authorization and
  validating all structured JSON policies.
  """
  @spec create_project(map(), Auth.Operator.t(), keyword()) ::
          {:ok, Project.t()} | {:error, Ecto.Changeset.t()}
  defdelegate create_project(attrs, operator, opts \\ []), to: Beam.Projects.Registry

  @doc """
  Updates an existing project after verifying `operator` authorization and
  validating all structured JSON policies.

  When any policy-relevant field (`Project.policy_fields/0`) changes, atomically
  increments `policy_version` and invalidates any `'pending'` rows in
  `pending_decisions` for this project's runs bound to an older `policy_version`.
  """
  @spec update_project(Project.t(), map(), Auth.Operator.t(), keyword()) ::
          {:ok, Project.t()} | {:error, Ecto.Changeset.t() | :project_not_found}
  defdelegate update_project(project, attrs, operator, opts \\ []), to: Beam.Projects.Registry

  @doc """
  Deletes a registered project after verifying `operator` authorization.
  Returns `{:error, :project_has_runs}` when historical or active runs still
  reference the project (`ON DELETE RESTRICT`).
  """
  @spec delete_project(Project.t(), Auth.Operator.t(), keyword()) ::
          {:ok, Project.t()} | {:error, :project_has_runs | Ecto.Changeset.t()}
  defdelegate delete_project(project, operator, opts \\ []), to: Beam.Projects.Registry

  @doc """
  Deterministically matches a PR URL or goal string against registered projects'
  `repo_url`, `name`, and `allowed_companion_repos_json`.

  Returns `{:ok, %{project: %Project{}, reason: atom(), score: pos_integer()}}`
  for the top match, or `:none` when no registered project matches.
  """
  @spec suggest_for_input(String.t() | nil, keyword()) ::
          {:ok, %{project: Project.t(), reason: atom(), score: pos_integer()}} | :none
  defdelegate suggest_for_input(input, opts \\ []), to: Beam.Projects.Registry

  @doc """
  Returns all matching registered projects ranked by descending deterministic
  match score (tie-broken by `project.name` ascending).
  """
  @spec suggest_matches_for_input(String.t() | nil, keyword()) :: [
          %{project: Project.t(), reason: atom(), score: pos_integer()}
        ]
  defdelegate suggest_matches_for_input(input, opts \\ []), to: Beam.Projects.Registry
end
