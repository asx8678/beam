defmodule Beam.Schemas.PlanRevision do
  @moduledoc """
  Versioned planner proposal / amendment audit record (`plan_revisions` table).
  Rejected proposals store `revision_number: nil` so accepted revisions remain
  strictly gap-free per run.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @kinds ~w(initial amendment user_correction system_replan)
  @planner_models ~w(haiku_5_5 haiku_max opus_5_5 operator system)
  @statuses ~w(accepted rejected pending_approval)

  @cast_fields [
    :id,
    :run_id,
    :revision_number,
    :based_on_revision,
    :kind,
    :planner_model,
    :planner_effort,
    :reason,
    :requested_workers,
    :worker_profile,
    :proposal_json,
    :operations_summary_json,
    :budget_reservation_id,
    :status,
    :rejection_reason,
    :created_at
  ]

  schema "plan_revisions" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :budget_reservation, Beam.Schemas.BudgetReservation

    field :revision_number, :integer
    field :based_on_revision, :integer
    field :kind, :string
    field :planner_model, :string
    field :planner_effort, :string
    field :reason, :string
    field :requested_workers, :integer, default: 1
    field :worker_profile, :string
    field :proposal_json, :string
    field :operations_summary_json, :string, default: "[]"
    field :status, :string
    field :rejection_reason, :string
    field :created_at, :utc_datetime_usec

    has_many :tasks, Beam.Schemas.Task
  end

  def kinds, do: @kinds
  def planner_models, do: @planner_models
  def statuses, do: @statuses

  def changeset(plan_revision, attrs) do
    normalized = normalize_attrs(attrs, [], [:proposal_json, :operations_summary_json])

    plan_revision
    |> cast(normalized, @cast_fields)
    |> put_default_timestamp(:created_at)
    |> validate_required([
      :run_id,
      :based_on_revision,
      :kind,
      :planner_model,
      :planner_effort,
      :reason,
      :requested_workers,
      :proposal_json,
      :operations_summary_json,
      :status,
      :created_at
    ])
    |> validate_inclusion(:kind, @kinds)
    |> validate_inclusion(:planner_model, @planner_models)
    |> validate_inclusion(:status, @statuses)
    |> validate_number(:revision_number, greater_than_or_equal_to: 1)
    |> validate_number(:based_on_revision, greater_than_or_equal_to: 0)
    |> validate_number(:requested_workers, greater_than_or_equal_to: 0)
    |> validate_json_string(:proposal_json, :any)
    |> validate_json_string(:operations_summary_json, :array)
  end
end
