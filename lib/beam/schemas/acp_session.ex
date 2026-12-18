defmodule Beam.Schemas.ACPSession do
  @moduledoc "One actual ACP launch, independent of task attempts and provider session IDs."
  use Ecto.Schema
  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id
  schema "acp_sessions" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt
    belongs_to :budget_reservation, Beam.Schemas.BudgetReservation
    field :plan_revision, :integer
    field :launch_id, :string
    field :provider_id, :string
    field :adapter, :string
    field :role, :string
    field :model_id, :string
    field :requested_effort, :string
    field :verified_effort, :string
    field :status, :string
    field :activity, :string
    field :timeline, {:array, :map}, default: []
    field :started_at, :utc_datetime_usec
    field :updated_at, :utc_datetime_usec
    field :finished_at, :utc_datetime_usec
    field :reported, :integer, virtual: true
    field :outstanding, :integer, virtual: true
    field :delayed, :boolean, virtual: true, default: false
  end
end
