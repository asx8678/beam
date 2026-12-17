defmodule Beam.Schemas.PendingDecision do
  @moduledoc """
  Approval request or non-overridable policy block (`pending_decisions` table),
  cryptographically bound via `request_binding_digest` and full commit SHAs.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @decision_kinds ~w(
    test_access_fetch
    scope_expansion
    effort_mismatch_fallback
    budget_increase
    human_critical_review
    git_publish_pr
  )

  @policy_outcomes ~w(approval_needed blocked)

  @statuses ~w(
    pending
    approved_consumed
    denied
    expired
    invalidated
    blocked_no_override
  )

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :attempt_id,
    :decision_kind,
    :policy_outcome,
    :check_name,
    :runner_profile,
    :policy_version,
    :base_commit_sha,
    :candidate_commit_sha,
    :target_revision_sha,
    :inputs_digest,
    :request_binding_digest,
    :action_type,
    :resource_canonical,
    :exact_operation,
    :what_leaves_machine,
    :what_test_receives,
    :agent_rationale,
    :blocker_remediation,
    :status,
    :expires_at,
    :decided_by,
    :decided_at,
    :decision_request_id,
    :decision_note,
    :consumed_external_action_id
  ]

  schema "pending_decisions" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt

    field :decision_kind, :string
    field :policy_outcome, :string
    field :check_name, :string
    field :runner_profile, :string
    field :policy_version, :integer
    field :base_commit_sha, :string
    field :candidate_commit_sha, :string
    field :target_revision_sha, :string
    field :inputs_digest, :string
    field :request_binding_digest, :string
    field :action_type, :string
    field :resource_canonical, :string
    field :exact_operation, :string
    field :what_leaves_machine, :string
    field :what_test_receives, :string
    field :agent_rationale, :string
    field :blocker_remediation, :string
    field :status, :string, default: "pending"
    field :expires_at, :utc_datetime_usec
    field :decided_by, :string
    field :decided_at, :utc_datetime_usec
    field :decision_request_id, :string
    field :decision_note, :string
    field :consumed_external_action_id, :binary_id

    has_many :external_actions, Beam.Schemas.ExternalAction

    timestamps(type: :utc_datetime_usec)
  end

  def decision_kinds, do: @decision_kinds
  def policy_outcomes, do: @policy_outcomes
  def statuses, do: @statuses

  def changeset(decision, attrs) do
    normalized = normalize_attrs(attrs, [], [:resource_canonical])

    decision
    |> cast(normalized, @cast_fields)
    |> validate_required([
      :run_id,
      :decision_kind,
      :policy_outcome,
      :policy_version,
      :base_commit_sha,
      :candidate_commit_sha,
      :inputs_digest,
      :request_binding_digest,
      :action_type,
      :resource_canonical,
      :exact_operation,
      :what_leaves_machine,
      :what_test_receives,
      :agent_rationale,
      :status,
      :expires_at
    ])
    |> validate_inclusion(:decision_kind, @decision_kinds)
    |> validate_inclusion(:policy_outcome, @policy_outcomes)
    |> validate_inclusion(:status, @statuses)
    |> validate_number(:policy_version, greater_than_or_equal_to: 1)
    |> validate_commit_sha(:base_commit_sha)
    |> validate_commit_sha(:candidate_commit_sha)
    |> validate_commit_sha(:target_revision_sha)
    |> validate_sha256(:inputs_digest)
    |> validate_sha256(:request_binding_digest)
    |> validate_json_string(:resource_canonical, :any)
    |> validate_blocked_no_override()
  end

  defp validate_blocked_no_override(changeset) do
    outcome = get_field(changeset, :policy_outcome)
    status = get_field(changeset, :status)

    if outcome == "blocked" and status != "blocked_no_override" do
      add_error(changeset, :status, "must be blocked_no_override when policy_outcome is blocked")
    else
      changeset
    end
  end
end
