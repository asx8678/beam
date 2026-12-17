defmodule Beam.Schemas.Project do
  @moduledoc """
  Registered Git repository project with sandbox, check, connector, risk, and
  publishing policies (`projects` table).
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @effort_fallback_policies ~w(block_and_ask downgrade_to_haiku_standard)
  @pr_automation_values ~w(no yes unknown)

  @json_array_fields [
    :allowed_companion_repos_json,
    :named_checks_json,
    :permitted_connectors_json,
    :production_branch_patterns_json
  ]

  @json_object_fields [
    :sandbox_profile_json,
    :risk_rules_json
  ]

  @policy_fields [
    :repo_url,
    :default_branch,
    :allowed_companion_repos_json,
    :named_checks_json,
    :sandbox_profile_json,
    :permitted_connectors_json,
    :risk_rules_json,
    :effort_fallback_policy,
    :pr_automation_reaches_prod,
    :safe_publish_branch_prefix,
    :production_branch_patterns_json
  ]

  @cast_fields [
    :id,
    :name,
    :repo_url,
    :local_mirror_path,
    :default_branch,
    :allowed_companion_repos_json,
    :named_checks_json,
    :sandbox_profile_json,
    :permitted_connectors_json,
    :risk_rules_json,
    :effort_fallback_policy,
    :pr_automation_reaches_prod,
    :safe_publish_branch_prefix,
    :production_branch_patterns_json,
    :policy_version
  ]

  schema "projects" do
    field :name, :string
    field :repo_url, :string
    field :local_mirror_path, :string
    field :default_branch, :string, default: "main"
    field :allowed_companion_repos_json, :string, default: "[]"
    field :named_checks_json, :string, default: "[]"
    field :sandbox_profile_json, :string, default: "{}"
    field :permitted_connectors_json, :string, default: "[]"
    field :risk_rules_json, :string, default: "{}"
    field :effort_fallback_policy, :string, default: "block_and_ask"
    field :pr_automation_reaches_prod, :string, default: "unknown"
    field :safe_publish_branch_prefix, :string, default: "beam/"

    field :production_branch_patterns_json, :string,
      default: ~s(["main","master","prod/*","release/*"])

    field :policy_version, :integer, default: 1

    has_many :runs, Beam.Schemas.Run

    timestamps(type: :utc_datetime_usec)
  end

  def effort_fallback_policies, do: @effort_fallback_policies
  def pr_automation_reaches_prod_values, do: @pr_automation_values
  def policy_fields, do: @policy_fields

  def changeset(project, attrs) do
    normalized = normalize_attrs(attrs, [], @json_array_fields ++ @json_object_fields)

    project
    |> cast(normalized, @cast_fields)
    |> validate_required([
      :name,
      :repo_url,
      :default_branch,
      :allowed_companion_repos_json,
      :named_checks_json,
      :sandbox_profile_json,
      :permitted_connectors_json,
      :risk_rules_json,
      :effort_fallback_policy,
      :pr_automation_reaches_prod,
      :safe_publish_branch_prefix,
      :production_branch_patterns_json,
      :policy_version
    ])
    |> validate_inclusion(:effort_fallback_policy, @effort_fallback_policies)
    |> validate_inclusion(:pr_automation_reaches_prod, @pr_automation_values)
    |> validate_number(:policy_version, greater_than_or_equal_to: 1)
    |> validate_json_string(:allowed_companion_repos_json, :array)
    |> validate_json_string(:named_checks_json, :array)
    |> validate_json_string(:permitted_connectors_json, :array)
    |> validate_json_string(:production_branch_patterns_json, :array)
    |> validate_json_string(:sandbox_profile_json, :object)
    |> validate_json_string(:risk_rules_json, :object)
    |> unique_constraint(:name)
  end
end
