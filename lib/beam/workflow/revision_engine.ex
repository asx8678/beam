defmodule Beam.Workflow.RevisionEngine do
  @moduledoc """
  Atomic SQLite `BEGIN IMMEDIATE` workflow revision and task-completion engine
  (`IMPLEMENTATION_PLAN.md` §4.4, M3/M5).

  Guarantees:
  - Accepted proposals/amendments commit `plan_revisions`, `tasks`,
    `task_dependencies`, `task_write_reservations`, `pending_decisions`,
    superseded attempt markings, and `run_events` in ONE atomic transaction.
  - Rejected proposals persist an audit `plan_revisions` row with
    `revision_number: nil`, `status: "rejected"`, and `plan_revision_rejected`
    (plus `duplicate_task_rejected` when applicable) without mutating the DAG.
  - Superseding tasks marks their live attempts with `superseded_at`, keeping
    unrelated running tasks undisturbed, preserving original
    `opus_turn_allowance` and unaffected `evidence_items`, and causing any late
    results from superseded attempts to record `outcome_status = 'late_ignored'`
    with zero state or evidence mutation.
  """

  alias Beam.Schemas.TaskAttempt

  @doc """
  Validates and atomically applies an initial proposal or runtime amendment to
  `run_id` inside ONE SQLite `BEGIN IMMEDIATE` transaction.

  Options:
  - `:planner_model` — `"haiku_5_5" | "haiku_max" | "opus_5_5" | "operator" | "system"` (default `"haiku_max"`)
  - `:planner_effort` — effort string (default `"default"` or `"max"` for `haiku_max`)
  - `:kind` — `"initial" | "amendment" | "user_correction" | "system_replan"`
  - `:budget_reservation_id` — optional linked Opus reservation UUID
  - `:actor` — audit actor string (default `planner_model`)
  - `:now_utc` — `%DateTime{}` override for deterministic tests
  - `:repo`, `:dynamic_repo`, `:broadcast` (default `true`)
  - `:runner_capabilities` — forwarded to `Sandbox.Policy` during validation
  - `:validator_opts` — keyword options forwarded to `Validator.validate/3`
  """
  @spec apply_proposal(String.t(), String.t() | map(), keyword()) ::
          {:ok, map()} | {:error, map() | term()}
  defdelegate apply_proposal(run_id, raw_proposal, opts \\ []),
    to: Beam.Workflow.RevisionEngine.Proposals

  @doc """
  Records a worker task completion (or late result from a superseded attempt)
  atomically inside `BEGIN IMMEDIATE`.

  If `attempt_id != task.active_attempt_id` OR `attempt.outcome_status != "in_progress"`
  OR `attempt.superseded_at != nil`:
  - Marks the attempt `outcome_status = 'late_ignored'`
  - Emits `late_result_ignored`
  - Performs **zero** task or evidence mutations and returns `{:ok, :late_ignored, attempt}`.

  Otherwise:
  - Redacts and persists cited `evidence_items` (enforcing the 16 KiB summary cap)
  - Updates `tasks.status`, `tasks.finding_status` (`accepted_confirmed` or
    `accepted_unknown`), `tasks.no_new_evidence_streak` (blocking via
    `LoopGuard.evaluate_stall/3` if stalled), and clears `tasks.active_attempt_id`
  - Emits `task_completed` (or `task_stalled`) and broadcasts post-commit.
  """
  @spec record_task_completion(String.t(), String.t(), map(), keyword()) ::
          {:ok, map()} | {:ok, :late_ignored, TaskAttempt.t()} | {:error, term()}
  defdelegate record_task_completion(task_id, attempt_id, completion, opts \\ []),
    to: Beam.Workflow.RevisionEngine.Proposals
end
