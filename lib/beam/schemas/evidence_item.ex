defmodule Beam.Schemas.EvidenceItem do
  @moduledoc """
  Compact redacted finding, verification check, or reviewer verdict
  (`evidence_items` table) cryptographically bound to exact commit, inputs,
  check, frozen reproducer, environment, and policy version.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @evidence_kinds ~w(
    investigation_finding
    reproduction_failure
    verification_check
    reviewer_verdict
    diff_measurement
    external_fixture
  )

  @certainties ~w(confirmed unknown disputed)

  @applicability_statuses ~w(
    valid
    stale_age
    invalidated_commit_changed
    invalidated_inputs_changed
    invalidated_check_changed
    invalidated_env_changed
    invalidated_superseded
  )

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :attempt_id,
    :evidence_kind,
    :certainty,
    :summary_redacted,
    :structured_payload_json,
    :source_ref,
    :observed_at,
    :freshness_ttl_sec,
    :scope_description,
    :uncertainty_notes,
    :commit_sha,
    :inputs_digest,
    :check_digest,
    :frozen_reproducer_digest,
    :environment_digest,
    :policy_version,
    :composite_binding_digest,
    :assertions_passed,
    :applicability_status,
    :invalidated_at,
    :invalidation_reason,
    :reviewed_by_attempt_id,
    :created_at
  ]

  schema "evidence_items" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt
    belongs_to :reviewed_by_attempt, Beam.Schemas.TaskAttempt

    field :evidence_kind, :string
    field :certainty, :string
    field :summary_redacted, :string
    field :structured_payload_json, :string, default: "{}"
    field :source_ref, :string
    field :observed_at, :utc_datetime_usec
    field :freshness_ttl_sec, :integer
    field :scope_description, :string
    field :uncertainty_notes, :string
    field :commit_sha, :string
    field :inputs_digest, :string
    field :check_digest, :string
    field :frozen_reproducer_digest, :string
    field :environment_digest, :string
    field :policy_version, :integer, default: 1
    field :composite_binding_digest, :string
    field :assertions_passed, :boolean
    field :applicability_status, :string, default: "valid"
    field :invalidated_at, :utc_datetime_usec
    field :invalidation_reason, :string
    field :created_at, :utc_datetime_usec
  end

  def evidence_kinds, do: @evidence_kinds
  def certainties, do: @certainties
  def applicability_statuses, do: @applicability_statuses

  def changeset(evidence, attrs) do
    normalized = normalize_attrs(attrs, [:assertions_passed], [:structured_payload_json])

    evidence
    |> cast(normalized, @cast_fields)
    |> put_default_timestamp(:observed_at)
    |> put_default_timestamp(:created_at)
    |> validate_required([
      :run_id,
      :task_id,
      :attempt_id,
      :evidence_kind,
      :certainty,
      :summary_redacted,
      :structured_payload_json,
      :source_ref,
      :observed_at,
      :scope_description,
      :commit_sha,
      :inputs_digest,
      :environment_digest,
      :policy_version,
      :composite_binding_digest,
      :applicability_status,
      :created_at
    ])
    |> validate_inclusion(:evidence_kind, @evidence_kinds)
    |> validate_inclusion(:certainty, @certainties)
    |> validate_inclusion(:applicability_status, @applicability_statuses)
    |> validate_json_string(:structured_payload_json, :any)
    |> validate_commit_sha(:commit_sha)
    |> validate_sha256(:inputs_digest)
    |> validate_sha256(:check_digest)
    |> validate_sha256(:frozen_reproducer_digest)
    |> validate_sha256(:environment_digest)
    |> validate_sha256(:composite_binding_digest)
    |> validate_number(:freshness_ttl_sec, greater_than: 0)
    |> validate_number(:policy_version, greater_than_or_equal_to: 1)
  end
end
