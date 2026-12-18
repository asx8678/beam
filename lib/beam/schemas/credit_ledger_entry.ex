defmodule Beam.Schemas.CreditLedgerEntry do
  @moduledoc """
  All-model micro-credit accounting entry (`credit_ledger_entries` table)
  supporting estimate holds, releases, delayed metering, and provider usage
  deduplication.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @model_ids ~w(haiku_5_5 haiku_max opus_5_5)
  @entry_kinds ~w(estimate_hold estimate_release reported_usage)
  @metering_states ~w(estimated delayed_pending reported_final)

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :attempt_id,
    :acp_session_id,
    :budget_reservation_id,
    :model_id,
    :effort_level,
    :entry_kind,
    :credits_micros,
    :metering_state,
    :provider_usage_id,
    :recorded_at
  ]

  schema "credit_ledger_entries" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :attempt, Beam.Schemas.TaskAttempt
    belongs_to :acp_session, Beam.Schemas.ACPSession
    belongs_to :budget_reservation, Beam.Schemas.BudgetReservation

    field :model_id, :string
    field :effort_level, :string
    field :entry_kind, :string
    field :credits_micros, :integer
    field :metering_state, :string
    field :provider_usage_id, :string
    field :recorded_at, :utc_datetime_usec
  end

  def model_ids, do: @model_ids
  def entry_kinds, do: @entry_kinds
  def metering_states, do: @metering_states

  def changeset(entry, attrs) do
    entry
    |> cast(attrs, @cast_fields)
    |> put_default_timestamp(:recorded_at)
    |> validate_required([
      :run_id,
      :model_id,
      :effort_level,
      :entry_kind,
      :credits_micros,
      :metering_state,
      :recorded_at
    ])
    |> validate_inclusion(:model_id, @model_ids)
    |> validate_inclusion(:entry_kind, @entry_kinds)
    |> validate_inclusion(:metering_state, @metering_states)
  end
end
