defmodule Beam.Schemas.ExternalAction do
  @moduledoc """
  Idempotent, crash-reconcilable external connector fetch or Git publish action
  (`external_actions` table) linked strictly to an approved `pending_decisions` row.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @action_kinds ~w(connector_fetch git_push_branch git_create_pr)
  @statuses ~w(planned in_flight uncertain_needs_reconcile succeeded failed aborted)

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :attempt_id,
    :pending_decision_id,
    :action_kind,
    :idempotency_key,
    :candidate_commit_sha,
    :target_params_json,
    :status,
    :external_ref,
    :payload_digest,
    :payload_bytes,
    :stored_artifact_id,
    :error_summary,
    :dispatched_at,
    :completed_at,
    :reconciled_at
  ]

  schema "external_actions" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt
    belongs_to :pending_decision, Beam.Schemas.PendingDecision
    belongs_to :stored_artifact, Beam.Schemas.ArtifactRecord

    field :action_kind, :string
    field :idempotency_key, :string
    field :candidate_commit_sha, :string
    field :target_params_json, :string
    field :status, :string, default: "planned"
    field :external_ref, :string
    field :payload_digest, :string
    field :payload_bytes, :integer
    field :error_summary, :string
    field :dispatched_at, :utc_datetime_usec
    field :completed_at, :utc_datetime_usec
    field :reconciled_at, :utc_datetime_usec

    timestamps(type: :utc_datetime_usec)
  end

  def action_kinds, do: @action_kinds
  def statuses, do: @statuses

  def changeset(action, attrs) do
    normalized = normalize_attrs(attrs, [], [:target_params_json])

    action
    |> cast(normalized, @cast_fields)
    |> validate_required([
      :run_id,
      :pending_decision_id,
      :action_kind,
      :idempotency_key,
      :target_params_json,
      :status
    ])
    |> validate_inclusion(:action_kind, @action_kinds)
    |> validate_inclusion(:status, @statuses)
    |> validate_commit_sha(:candidate_commit_sha)
    |> validate_sha256(:payload_digest)
    |> validate_json_string(:target_params_json, :any)
    |> validate_number(:payload_bytes, greater_than_or_equal_to: 0)
    |> unique_constraint(:idempotency_key)
  end
end
