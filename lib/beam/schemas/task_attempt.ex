defmodule Beam.Schemas.TaskAttempt do
  @moduledoc """
  Single execution attempt of a task (`task_attempts` table), cleanly decoupling
  OS/worker `process_status` from verified domain `outcome_status` and crash
  `reconciliation_status`.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @process_statuses ~w(starting running exited_ok exited_error timed_out cancelled crashed reconciled_orphan)
  @outcome_statuses ~w(in_progress completed_valid completed_unknown awaiting_approval needs_reconciliation failed superseded late_ignored)
  @reconciliation_statuses ~w(none pending reconciled_clean reconciled_discarded)

  @cast_fields [
    :id,
    :run_id,
    :task_id,
    :attempt_number,
    :plan_revision,
    :worker_node,
    :worker_pid,
    :model_id,
    :requested_effort,
    :verified_effort,
    :worktree_path,
    :worktree_branch,
    :isolated_workdir,
    :base_commit_sha,
    :result_commit_sha,
    :process_status,
    :outcome_status,
    :reconciliation_status,
    :error_code,
    :error_summary,
    :new_evidence_count,
    :estimated_credits_micros,
    :reported_credits_micros,
    :started_at,
    :heartbeat_at,
    :finished_at,
    :superseded_at
  ]

  schema "task_attempts" do
    belongs_to :run, Beam.Schemas.Run
    belongs_to :task, Beam.Schemas.Task

    field :attempt_number, :integer
    field :plan_revision, :integer
    field :worker_node, :string
    field :worker_pid, :string
    field :model_id, :string
    field :requested_effort, :string
    field :verified_effort, :string
    field :worktree_path, :string
    field :worktree_branch, :string
    field :isolated_workdir, :string
    field :base_commit_sha, :string
    field :result_commit_sha, :string
    field :process_status, :string, default: "starting"
    field :outcome_status, :string, default: "in_progress"
    field :reconciliation_status, :string, default: "none"
    field :error_code, :string
    field :error_summary, :string
    field :new_evidence_count, :integer, default: 0
    field :estimated_credits_micros, :integer, default: 0
    field :reported_credits_micros, :integer
    field :started_at, :utc_datetime_usec
    field :heartbeat_at, :utc_datetime_usec
    field :finished_at, :utc_datetime_usec
    field :superseded_at, :utc_datetime_usec
  end

  def process_statuses, do: @process_statuses
  def outcome_statuses, do: @outcome_statuses
  def reconciliation_statuses, do: @reconciliation_statuses

  def changeset(attempt, attrs) do
    attempt
    |> cast(attrs, @cast_fields)
    |> put_default_timestamp(:started_at)
    |> put_default_timestamp(:heartbeat_at)
    |> validate_required([
      :run_id,
      :task_id,
      :attempt_number,
      :plan_revision,
      :worker_node,
      :base_commit_sha,
      :process_status,
      :outcome_status,
      :reconciliation_status,
      :new_evidence_count,
      :estimated_credits_micros,
      :started_at,
      :heartbeat_at
    ])
    |> validate_inclusion(:process_status, @process_statuses)
    |> validate_inclusion(:outcome_status, @outcome_statuses)
    |> validate_inclusion(:reconciliation_status, @reconciliation_statuses)
    |> validate_commit_sha(:base_commit_sha)
    |> validate_commit_sha(:result_commit_sha)
    |> validate_number(:attempt_number, greater_than_or_equal_to: 1)
    |> validate_number(:plan_revision, greater_than_or_equal_to: 0)
    |> validate_number(:new_evidence_count, greater_than_or_equal_to: 0)
    |> validate_number(:estimated_credits_micros, greater_than_or_equal_to: 0)
    |> validate_number(:reported_credits_micros, greater_than_or_equal_to: 0)
    |> unique_constraint([:task_id, :attempt_number])
  end
end
