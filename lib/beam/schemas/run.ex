defmodule Beam.Schemas.Run do
  @moduledoc """
  Root orchestrator run record (`runs` table) owning pinned commits, risk tier,
  Opus turn ledger counters, credit spend bounds, and monotonic event sequence.
  """

  use Ecto.Schema
  import Ecto.Changeset
  import Beam.Schemas.Validations

  @primary_key {:id, :binary_id, autogenerate: true}
  @foreign_key_type :binary_id

  @type t :: %__MODULE__{}

  @modes ~w(goal pr_review bug_fix)
  @statuses ~w(initializing planning running paused blocked awaiting_review completed failed cancelled)
  @active_statuses ~w(initializing planning running paused blocked awaiting_review)
  @terminal_statuses ~w(completed failed cancelled)
  @risk_categories ~w(routine complex critical)
  @planners ~w(haiku_5_5 haiku_max opus_5_5)
  @effort_fallback_policies ~w(block_and_ask downgrade_to_haiku_standard)

  @boolean_fields [
    :read_only_mode,
    :opus_final_review_required,
    :metering_delayed,
    :pause_new_work
  ]

  @json_fields [:data_sources_json, :effort_mismatch_json]

  @cast_fields [
    :id,
    :project_id,
    :mode,
    :goal,
    :pr_url,
    :pr_ref,
    :read_only_mode,
    :base_commit_sha,
    :head_commit_sha,
    :candidate_commit_sha,
    :run_branch,
    :frozen_reproducer_digest,
    :environment_digest,
    :data_sources_json,
    :status,
    :risk_category,
    :risk_reason,
    :active_planner,
    :requested_effort,
    :active_effort,
    :effort_fallback_policy,
    :effort_mismatch_json,
    :current_plan_revision,
    :opus_turn_allowance,
    :opus_turns_reserved,
    :opus_turns_spent,
    :opus_final_review_required,
    :opus_final_review_candidate_sha,
    :human_critical_review_candidate_sha,
    :credit_limit_micros,
    :credit_stop_threshold_bps,
    :credits_estimated_outstanding_micros,
    :credits_reported_total_micros,
    :metering_delayed,
    :time_limit_sec,
    :deadline_at,
    :policy_version_snapshot,
    :pause_new_work,
    :blocker_summary,
    :last_event_seq,
    :started_at,
    :completed_at
  ]

  schema "runs" do
    belongs_to :project, Beam.Schemas.Project

    field :mode, :string
    field :goal, :string
    field :pr_url, :string
    field :pr_ref, :string
    field :read_only_mode, :boolean, default: false
    field :base_commit_sha, :string
    field :head_commit_sha, :string
    field :candidate_commit_sha, :string
    field :run_branch, :string
    field :frozen_reproducer_digest, :string
    field :environment_digest, :string
    field :data_sources_json, :string, default: "[]"
    field :status, :string, default: "initializing"
    field :risk_category, :string, default: "routine"
    field :risk_reason, :string
    field :active_planner, :string, default: "haiku_5_5"
    field :requested_effort, :string, default: "default"
    field :active_effort, :string, default: "default"
    field :effort_fallback_policy, :string, default: "block_and_ask"
    field :effort_mismatch_json, :string
    field :current_plan_revision, :integer, default: 0
    field :opus_turn_allowance, :integer, default: 0
    field :opus_turns_reserved, :integer, default: 0
    field :opus_turns_spent, :integer, default: 0
    field :opus_final_review_required, :boolean, default: false
    field :opus_final_review_candidate_sha, :string
    field :human_critical_review_candidate_sha, :string
    field :credit_limit_micros, :integer
    field :credit_stop_threshold_bps, :integer, default: 9000
    field :credits_estimated_outstanding_micros, :integer, default: 0
    field :credits_reported_total_micros, :integer, default: 0
    field :metering_delayed, :boolean, default: false
    field :time_limit_sec, :integer, default: 3600
    field :deadline_at, :utc_datetime_usec
    field :policy_version_snapshot, :integer
    field :pause_new_work, :boolean, default: false
    field :blocker_summary, :string
    field :last_event_seq, :integer, default: 0
    field :started_at, :utc_datetime_usec
    field :completed_at, :utc_datetime_usec

    has_many :plan_revisions, Beam.Schemas.PlanRevision
    has_many :tasks, Beam.Schemas.Task
    has_many :task_attempts, Beam.Schemas.TaskAttempt
    has_many :evidence_items, Beam.Schemas.EvidenceItem
    has_many :artifact_records, Beam.Schemas.ArtifactRecord
    has_many :pending_decisions, Beam.Schemas.PendingDecision
    has_many :external_actions, Beam.Schemas.ExternalAction
    has_many :budget_reservations, Beam.Schemas.BudgetReservation
    has_many :credit_ledger_entries, Beam.Schemas.CreditLedgerEntry
    has_many :run_events, Beam.Schemas.RunEvent

    timestamps(type: :utc_datetime_usec)
  end

  def modes, do: @modes
  def statuses, do: @statuses
  def active_statuses, do: @active_statuses
  def terminal_statuses, do: @terminal_statuses
  def risk_categories, do: @risk_categories
  def planners, do: @planners
  def effort_fallback_policies, do: @effort_fallback_policies

  def changeset(run, attrs) do
    normalized = normalize_attrs(attrs, @boolean_fields, @json_fields)

    run
    |> cast(normalized, @cast_fields)
    |> validate_required([
      :project_id,
      :mode,
      :goal,
      :read_only_mode,
      :base_commit_sha,
      :head_commit_sha,
      :environment_digest,
      :data_sources_json,
      :status,
      :risk_category,
      :active_planner,
      :requested_effort,
      :active_effort,
      :effort_fallback_policy,
      :current_plan_revision,
      :opus_turn_allowance,
      :opus_turns_reserved,
      :opus_turns_spent,
      :opus_final_review_required,
      :credit_limit_micros,
      :credit_stop_threshold_bps,
      :credits_estimated_outstanding_micros,
      :credits_reported_total_micros,
      :metering_delayed,
      :time_limit_sec,
      :deadline_at,
      :policy_version_snapshot,
      :pause_new_work,
      :last_event_seq
    ])
    |> validate_inclusion(:mode, @modes)
    |> validate_inclusion(:status, @statuses)
    |> validate_inclusion(:risk_category, @risk_categories)
    |> validate_inclusion(:active_planner, @planners)
    |> validate_inclusion(:effort_fallback_policy, @effort_fallback_policies)
    |> validate_commit_sha(:base_commit_sha)
    |> validate_commit_sha(:head_commit_sha)
    |> validate_commit_sha(:candidate_commit_sha)
    |> validate_commit_sha(:opus_final_review_candidate_sha)
    |> validate_commit_sha(:human_critical_review_candidate_sha)
    |> validate_sha256(:frozen_reproducer_digest)
    |> validate_sha256(:environment_digest)
    |> validate_json_string(:data_sources_json, :array)
    |> validate_json_string(:effort_mismatch_json, :any)
    |> validate_number(:current_plan_revision, greater_than_or_equal_to: 0)
    |> validate_number(:opus_turn_allowance, greater_than_or_equal_to: 0)
    |> validate_number(:opus_turns_reserved, greater_than_or_equal_to: 0)
    |> validate_number(:opus_turns_spent, greater_than_or_equal_to: 0)
    |> validate_number(:credit_limit_micros, greater_than_or_equal_to: 0)
    |> validate_number(:credit_stop_threshold_bps,
      greater_than_or_equal_to: 1000,
      less_than_or_equal_to: 10_000
    )
    |> validate_number(:credits_estimated_outstanding_micros, greater_than_or_equal_to: 0)
    |> validate_number(:credits_reported_total_micros, greater_than_or_equal_to: 0)
    |> validate_number(:time_limit_sec, greater_than: 0)
    |> validate_number(:policy_version_snapshot, greater_than_or_equal_to: 1)
    |> validate_number(:last_event_seq, greater_than_or_equal_to: 0)
    |> validate_pr_review_read_only()
    |> validate_opus_turn_bounds()
  end

  defp validate_pr_review_read_only(changeset) do
    mode = get_field(changeset, :mode)
    read_only = get_field(changeset, :read_only_mode)

    if mode == "pr_review" and read_only != true do
      add_error(changeset, :read_only_mode, "must be true when mode is pr_review")
    else
      changeset
    end
  end

  defp validate_opus_turn_bounds(changeset) do
    allowance = get_field(changeset, :opus_turn_allowance) || 0
    reserved = get_field(changeset, :opus_turns_reserved) || 0
    spent = get_field(changeset, :opus_turns_spent) || 0

    if reserved + spent > allowance do
      add_error(
        changeset,
        :opus_turns_reserved,
        "reserved + spent Opus turns cannot exceed opus_turn_allowance"
      )
    else
      changeset
    end
  end
end
