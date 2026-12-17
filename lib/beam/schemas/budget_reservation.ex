defmodule Beam.Schemas.BudgetReservation do
  @moduledoc """
  Root-run Opus turn ledger entry (`budget_reservations` table) enforcing
  zero silent Opus spend, Critical final-review preservation, and uncertain
  delivery reconciliation.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @purposes ~w(strategy escalation final_review)
  @statuses ~w(
    reserved
    dispatched
    uncertain_reconciling
    spent
    released_before_dispatch
    expired_candidate_changed
  )

  @cast_fields [
    :id,
    :run_id,
    :decision_id,
    :task_id,
    :attempt_id,
    :plan_revision,
    :purpose,
    :status,
    :model_id,
    :requested_effort,
    :verified_effort,
    :candidate_commit_sha,
    :review_binding_digest,
    :brief_sha256,
    :estimated_credits_micros,
    :reported_credits_micros,
    :is_retry_of_id,
    :dispatched_at,
    :completed_at,
    :reconciled_at,
    :expired_at
  ]

  schema "budget_reservations" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt
    belongs_to :is_retry_of, Beam.Schemas.BudgetReservation

    field :decision_id, :string
    field :plan_revision, :integer
    field :purpose, :string
    field :status, :string, default: "reserved"
    field :model_id, :string, default: "opus_5_5"
    field :requested_effort, :string, default: "low"
    field :verified_effort, :string
    field :candidate_commit_sha, :string
    field :review_binding_digest, :string
    field :brief_sha256, :string
    field :estimated_credits_micros, :integer, default: 0
    field :reported_credits_micros, :integer
    field :dispatched_at, :utc_datetime_usec
    field :completed_at, :utc_datetime_usec
    field :reconciled_at, :utc_datetime_usec
    field :expired_at, :utc_datetime_usec

    timestamps(type: :utc_datetime_usec)
  end

  def purposes, do: @purposes
  def statuses, do: @statuses

  def changeset(reservation, attrs) do
    reservation
    |> cast(attrs, @cast_fields)
    |> validate_required([
      :run_id,
      :decision_id,
      :plan_revision,
      :purpose,
      :status,
      :model_id,
      :requested_effort,
      :estimated_credits_micros
    ])
    |> validate_inclusion(:purpose, @purposes)
    |> validate_inclusion(:status, @statuses)
    |> validate_number(:plan_revision, greater_than_or_equal_to: 0)
    |> validate_number(:estimated_credits_micros, greater_than_or_equal_to: 0)
    |> validate_number(:reported_credits_micros, greater_than_or_equal_to: 0)
    |> validate_commit_sha(:candidate_commit_sha)
    |> validate_sha256(:review_binding_digest)
    |> validate_sha256(:brief_sha256)
    |> unique_constraint([:run_id, :decision_id])
  end
end
