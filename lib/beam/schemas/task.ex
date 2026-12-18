defmodule Beam.Schemas.Task do
  @moduledoc """
  Unit of orchestrator work (`tasks` table) with decoupled lifecycle `status`
  and `finding_status`, conditional worktree invariant, and write-path bounds.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @kinds ~w(investigate reproduce edit verify publish)
  @worker_profiles ~w(
    haiku_read_only
    haiku_edit
    haiku_reviewer
    haiku_max_planner
    opus_planner
    opus_reviewer
    deterministic_sandbox
    deterministic_git
  )
  @statuses ~w(
    pending
    ready
    claimed
    running
    awaiting_approval
    awaiting_integration
    blocked
    completed
    failed
    superseded
    cancelled
  )
  @finding_statuses ~w(none unverified accepted_confirmed accepted_unknown disputed invalidated)

  @json_fields [
    :acceptance_criteria_json,
    :write_paths_json,
    :input_refs_json,
    :permissions_json
  ]

  @cast_fields [
    :id,
    :run_id,
    :plan_revision_id,
    :logical_key,
    :parent_task_id,
    :subplan_depth,
    :kind,
    :objective,
    :expected_deliverable,
    :acceptance_criteria_json,
    :worker_profile,
    :requires_worktree,
    :write_paths_json,
    :input_refs_json,
    :query_fingerprint,
    :check_name,
    :frozen_reproducer_digest,
    :permissions_json,
    :priority,
    :status,
    :finding_status,
    :no_new_evidence_streak,
    :max_attempts,
    :attempt_count,
    :active_attempt_id,
    :budget_cap_micros,
    :deadline_at,
    :superseded_by_revision
  ]

  schema "tasks" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :plan_revision, Beam.Schemas.PlanRevision
    belongs_to :parent_task, Beam.Schemas.Task

    field :logical_key, :string
    field :subplan_depth, :integer, default: 0
    field :kind, :string
    field :objective, :string
    field :expected_deliverable, :string
    field :acceptance_criteria_json, :string, default: "[]"
    field :worker_profile, :string
    field :requires_worktree, :boolean, default: false
    field :write_paths_json, :string, default: "[]"
    field :input_refs_json, :string, default: "[]"
    field :query_fingerprint, :string
    field :check_name, :string
    field :frozen_reproducer_digest, :string
    field :permissions_json, :string, default: "{}"
    field :priority, :integer, default: 100
    field :status, :string, default: "pending"
    field :finding_status, :string, default: "none"
    field :no_new_evidence_streak, :integer, default: 0
    field :max_attempts, :integer, default: 3
    field :attempt_count, :integer, default: 0
    field :active_attempt_id, :binary_id
    field :budget_cap_micros, :integer
    field :deadline_at, :utc_datetime_usec
    field :superseded_by_revision, :integer

    has_many :child_tasks, Beam.Schemas.Task, foreign_key: :parent_task_id
    has_many :dependencies, Beam.Schemas.TaskDependency, foreign_key: :task_id
    has_many :dependents, Beam.Schemas.TaskDependency, foreign_key: :depends_on_task_id
    has_many :write_reservations, Beam.Schemas.TaskWriteReservation
    has_many :attempts, Beam.Schemas.TaskAttempt
    has_many :evidence_items, Beam.Schemas.EvidenceItem

    timestamps(type: :utc_datetime_usec)
  end

  def kinds, do: @kinds
  def worker_profiles, do: @worker_profiles
  def statuses, do: @statuses
  def finding_statuses, do: @finding_statuses

  def changeset(task, attrs) do
    normalized = normalize_attrs(attrs, [:requires_worktree], @json_fields)

    task
    |> cast(normalized, @cast_fields)
    |> validate_required([
      :run_id,
      :plan_revision_id,
      :logical_key,
      :subplan_depth,
      :kind,
      :objective,
      :expected_deliverable,
      :acceptance_criteria_json,
      :worker_profile,
      :requires_worktree,
      :write_paths_json,
      :input_refs_json,
      :query_fingerprint,
      :permissions_json,
      :priority,
      :status,
      :finding_status,
      :no_new_evidence_streak,
      :max_attempts,
      :attempt_count
    ])
    |> validate_inclusion(:kind, @kinds)
    |> validate_inclusion(:worker_profile, @worker_profiles)
    |> validate_inclusion(:status, @statuses)
    |> validate_inclusion(:finding_status, @finding_statuses)
    |> validate_sha256(:query_fingerprint)
    |> validate_sha256(:frozen_reproducer_digest)
    |> validate_json_string(:acceptance_criteria_json, :array)
    |> validate_json_string(:write_paths_json, :array)
    |> validate_json_string(:input_refs_json, :array)
    |> validate_json_string(:permissions_json, :object)
    |> validate_number(:subplan_depth, greater_than_or_equal_to: 0)
    |> validate_number(:no_new_evidence_streak, greater_than_or_equal_to: 0)
    |> validate_number(:max_attempts, greater_than_or_equal_to: 1)
    |> validate_number(:attempt_count, greater_than_or_equal_to: 0)
    |> validate_number(:budget_cap_micros, greater_than_or_equal_to: 0)
    |> validate_worktree_and_write_paths()
    |> unique_constraint([:run_id, :logical_key])
  end

  defp validate_worktree_and_write_paths(changeset) do
    kind = get_field(changeset, :kind)
    requires_worktree = get_field(changeset, :requires_worktree)
    write_paths_json = get_field(changeset, :write_paths_json)

    changeset =
      cond do
        kind == "edit" and requires_worktree != true ->
          add_error(changeset, :requires_worktree, "must be true for edit tasks")

        is_binary(kind) and kind != "edit" and requires_worktree != false ->
          add_error(changeset, :requires_worktree, "must be false for non-edit tasks")

        true ->
          changeset
      end

    case {kind, write_paths_json} do
      {"edit", json} when is_binary(json) ->
        case Jason.decode(json) do
          {:ok, [_ | _]} ->
            changeset

          {:ok, []} ->
            add_error(changeset, :write_paths_json, "edit tasks must reserve at least one path")

          _ ->
            changeset
        end

      {other, json} when is_binary(other) and other != "edit" and is_binary(json) ->
        if json == "[]" do
          changeset
        else
          add_error(
            changeset,
            :write_paths_json,
            "non-edit tasks must have empty write_paths_json ('[]')"
          )
        end

      _ ->
        changeset
    end
  end
end
