defmodule Beam.Runs do
  @moduledoc """
  Server-authorized Runs domain context (`IMPLEMENTATION_PLAN.md` §2.2, §2.3, M2).

  Responsibilities:
  - Re-verifies operator authorization (`Beam.Auth.authorize!/3`) on every
    mutating command.
  - Enforces the single-machine one-active-run baseline by atomically acquiring
    `resource_locks` row `'active_run_slot'` inside `create_and_start_run/3`
    (rejecting concurrent active runs with `{:error, :active_run_already_in_progress}`
    while replaying matching `creation_request_id` idempotently; releasing
    `'active_run_slot'` atomically upon terminal transitions
    `'completed' | 'failed' | 'cancelled'`).
  - Pins immutable Git base/head commit SHAs via `Beam.Git.Mirror` strictly
    outside SQLite transactions.
  - Provides authoritative snapshot + reconnect catch-up queries for LiveView.
  """

  alias Beam.Auth
  alias Beam.Schemas.Run
  alias Beam.Schemas.RunEvent

  @doc """
  Creates and starts a new orchestrator run after verifying `operator`
  authorization, pinning immutable Git base/head commit SHAs outside SQLite,
  deduplicating by `creation_request_id`, and atomically acquiring
  `resource_locks` row `'active_run_slot'`.

  Accepts either `(params, operator, opts)` or `(operator, params, opts)`.

  Returns:
  - `{:ok, %Run{}}` (newly created OR idempotently replayed for identical `creation_request_id`)
  - `{:error, :active_run_already_in_progress}`
  - `{:error, :request_id_conflict}`
  - `{:error, term()}`
  """
  @spec create_and_start_run(map() | Auth.Operator.t(), Auth.Operator.t() | map(), keyword()) ::
          {:ok, Run.t()} | {:error, term()}
  defdelegate create_and_start_run(arg1, arg2, opts \\ []), to: Beam.Runs.Creation

  @doc "Fetches a run by ID, returning `nil` if not found."
  @spec get_run(String.t(), keyword()) :: Run.t() | nil
  defdelegate get_run(run_id, opts \\ []), to: Beam.Runs.Queries

  @doc "Fetches a run by ID, raising `Ecto.NoResultsError` if absent."
  @spec get_run!(String.t(), keyword()) :: Run.t()
  defdelegate get_run!(run_id, opts \\ []), to: Beam.Runs.Queries

  @doc """
  Loads the complete authoritative persisted state for `run_id` directly from
  SQLite (`run`, `project`, `tasks`, `dependencies`, `attempts`, `evidence_items`,
  `pending_decisions`, `plan_revisions`, `external_actions`, `budget_summary`,
  recent `events`, and `last_event_seq`).
  """
  @spec get_run_state(String.t(), keyword()) :: {:ok, map()} | {:error, :run_not_found}
  defdelegate get_run_state(run_id, opts \\ []), to: Beam.Runs.Queries

  @doc """
  Returns `{:ok, {snapshot, snapshot_seq}}` for LiveView initial mount and
  reconnect catch-up (`IMPLEMENTATION_PLAN.md` §2.3).
  """
  @spec get_run_snapshot(String.t(), keyword()) ::
          {:ok, {map(), non_neg_integer()}} | {:error, :run_not_found}
  defdelegate get_run_snapshot(run_id, opts \\ []), to: Beam.Runs.Queries

  @doc "Delegates to `Beam.Events.list_events_since/4` for missed-event catch-up."
  @spec list_events_since(String.t(), non_neg_integer(), pos_integer(), keyword()) :: [
          RunEvent.t()
        ]
  defdelegate list_events_since(run_id, after_seq \\ 0, limit \\ 200, opts \\ []),
    to: Beam.Runs.Queries

  @doc """
  Lists runs ordered newest-first with optional filters (`:project_id`, `:status`,
  `:risk_category`, `:mode`, `:limit`).
  """
  @spec list_runs(keyword()) :: [Run.t()]
  defdelegate list_runs(opts \\ []), to: Beam.Runs.Queries

  @doc """
  Returns the currently active (non-terminal) run holding `'active_run_slot'`
  or having an active status, or `nil` when idle.
  """
  @spec get_active_run(keyword()) :: Run.t() | nil
  defdelegate get_active_run(opts \\ []), to: Beam.Runs.Queries

  @doc """
  Pauses new task claims on `run_id` while letting in-flight workers finish.
  Accepts `(run_id, actor, opts)` or `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
  defdelegate pause_run(run_id, arg2, arg3 \\ []), to: Beam.Runs.Controls
  defdelegate pause_run(actor, run_id, params, opts), to: Beam.Runs.Controls

  @doc """
  Resumes new task claims on a paused run and kicks `RunServer`.
  """
  defdelegate resume_run(run_id, arg2, arg3 \\ []), to: Beam.Runs.Controls
  defdelegate resume_run(actor, run_id, params, opts), to: Beam.Runs.Controls

  @doc """
  Cancels a run, releases `'active_run_slot'` atomically, cancels pending
  tasks, and stops active workers.
  """
  defdelegate cancel_run(run_id, arg2, arg3 \\ []), to: Beam.Runs.Controls
  defdelegate cancel_run(actor, run_id, params, opts), to: Beam.Runs.Controls

  @doc """
  Transitions `run_id` to terminal status (`"completed"` by default, or
  `"failed"` via `params[:status]`), stamps `completed_at`, and atomically
  releases `'active_run_slot'` so a subsequent run can be created.
  """
  defdelegate complete_run(run_id, arg2, arg3 \\ []), to: Beam.Runs.Controls
  defdelegate complete_run(actor, run_id, params, opts), to: Beam.Runs.Controls

  @doc """
  Internal orchestrator status transition called by `Beam.Runs.RunServer` when a
  run settles into `"awaiting_review"`, `"blocked"`, `"completed"`, or `"failed"`.

  Releases `'active_run_slot'` atomically on terminal statuses (`"completed" | "failed" | "cancelled"`).
  """
  @spec transition_orchestrator_status(String.t(), String.t(), keyword()) ::
          {:ok, Run.t()} | {:error, term()}
  defdelegate transition_orchestrator_status(run_id, target_status, opts \\ []),
    to: Beam.Runs.Controls

  @doc """
  Queues or applies an operator correction bound to `run.current_plan_revision`.
  Supports `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
  defdelegate queue_correction(arg1, arg2, arg3, opts \\ []), to: Beam.Runs.Corrections

  @doc """
  Attaches a sanitized local snapshot/data source reference to `run.data_sources_json`,
  proactively invalidating stale `'pending'` run-scoped decisions bound to old inputs.
  """
  defdelegate attach_snapshot(arg1, arg2, arg3, opts \\ []), to: Beam.Runs.Snapshots

  @doc """
  Launches a fresh tracked verification run for selected registered checks
  against original pinned inputs or newer named snapshots from a historical run
  WITHOUT mutating the historical run record (`IMPLEMENTATION_PLAN.md` §6, M7).
  """
  defdelegate rerun_checks(arg1, arg2, arg3, opts \\ []), to: Beam.Runs.Reruns
end
