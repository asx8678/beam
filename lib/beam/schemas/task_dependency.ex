defmodule Beam.Schemas.TaskDependency do
  @moduledoc """
  Directed DAG edge between tasks (`task_dependencies` table) qualified by
  `satisfaction_mode`.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @satisfaction_modes ~w(
    completed_confirmed
    completed_any_finding
    integrated_edit
    reproduced_failure
    verified_candidate
    published
  )

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :depends_on_task_id,
    :satisfaction_mode,
    :added_in_revision,
    :created_at
  ]

  schema "task_dependencies" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task
    belongs_to :depends_on_task, Beam.Schemas.Task

    field :satisfaction_mode, :string, default: "completed_confirmed"
    field :added_in_revision, :integer
    field :created_at, :utc_datetime_usec
  end

  def satisfaction_modes, do: @satisfaction_modes

  def changeset(dependency, attrs) do
    dependency
    |> cast(attrs, @cast_fields)
    |> put_default_timestamp(:created_at)
    |> validate_required([
      :run_id,
      :task_id,
      :depends_on_task_id,
      :satisfaction_mode,
      :added_in_revision,
      :created_at
    ])
    |> validate_inclusion(:satisfaction_mode, @satisfaction_modes)
    |> validate_not_self_dependency()
    |> unique_constraint([:task_id, :depends_on_task_id])
  end

  defp validate_not_self_dependency(changeset) do
    task_id = get_field(changeset, :task_id)
    depends_on_task_id = get_field(changeset, :depends_on_task_id)

    if is_binary(task_id) and task_id == depends_on_task_id do
      add_error(changeset, :depends_on_task_id, "cannot depend on itself")
    else
      changeset
    end
  end
end
