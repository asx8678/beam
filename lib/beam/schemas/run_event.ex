defmodule Beam.Schemas.RunEvent do
  @moduledoc """
  Append-only per-run event log entry (`run_events` table) with gap-free
  monotonic `seq` per `run_id`, protected by a SQLite `BEFORE UPDATE` trigger.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @cast_fields [
    :run_id,
    :seq,
    :event_type,
    :entity_type,
    :entity_id,
    :actor,
    :payload_json,
    :occurred_at
  ]

  schema "run_events" do
    belongs_to :run, Beam.Schemas.Run

    field :seq, :integer
    field :event_type, :string
    field :entity_type, :string
    field :entity_id, :string
    field :actor, :string
    field :payload_json, :string, default: "{}"
    field :occurred_at, :utc_datetime_usec
  end

  def changeset(event, attrs) do
    normalized = normalize_attrs(attrs, [], [:payload_json])

    event
    |> cast(normalized, @cast_fields)
    |> put_default_timestamp(:occurred_at)
    |> validate_required([
      :run_id,
      :seq,
      :event_type,
      :actor,
      :payload_json,
      :occurred_at
    ])
    |> validate_number(:seq, greater_than_or_equal_to: 1)
    |> validate_json_string(:payload_json, :any)
    |> unique_constraint([:run_id, :seq])
  end
end
