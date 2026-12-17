defmodule Beam.Schemas.TaskWriteReservation do
  @moduledoc """
  Normalized relative POSIX write-path reservation for `edit` tasks
  (`task_write_reservations` table). Zero rows exist for non-`edit` tasks.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @cast_fields [:id, :run_id, :task_id, :path_norm, :is_active]

  schema "task_write_reservations" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task

    field :path_norm, :string
    field :is_active, :boolean, default: false

    timestamps(type: :utc_datetime_usec)
  end

  def changeset(reservation, attrs) do
    normalized = normalize_attrs(attrs, [:is_active], [])

    reservation
    |> cast(normalized, @cast_fields)
    |> validate_required([:run_id, :task_id, :path_norm, :is_active])
    |> validate_posix_rel_path(:path_norm)
    |> unique_constraint([:task_id, :path_norm])
  end
end
