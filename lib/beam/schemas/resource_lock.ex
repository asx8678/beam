defmodule Beam.Schemas.ResourceLock do
  @moduledoc """
  Global single-machine serialization locks (`resource_locks` table).
  Pre-seeded rows: `"active_run_slot"`, `"sandbox_slot"`, `"git_integration_slot"`.
  """

  use Ecto.Schema
  import Ecto.Changeset

  @primary_key {:lock_name, :string, autogenerate: false}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @known_locks ~w(active_run_slot sandbox_slot git_integration_slot)

  @cast_fields [
    :lock_name,
    :owner_run_id,
    :owner_task_id,
    :owner_attempt_id,
    :owner_token,
    :acquired_at,
    :lease_expires_at
  ]

  schema "resource_locks" do
    belongs_to :owner_run, Beam.Schemas.Run
    belongs_to :owner_task, Beam.Schemas.Task
    belongs_to :owner_attempt, Beam.Schemas.TaskAttempt

    field :owner_token, :string
    field :acquired_at, :utc_datetime_usec
    field :lease_expires_at, :utc_datetime_usec
  end

  def known_locks, do: @known_locks

  def changeset(lock, attrs) do
    lock
    |> cast(attrs, @cast_fields)
    |> validate_required([:lock_name])
  end
end
