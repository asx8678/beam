defmodule Beam.Recovery.Reconciler do
  @moduledoc """
  Crash recovery and restart reconciliation engine
  (`IMPLEMENTATION_PLAN.md` §2.2, §5.2, §5.3, M4/M6/M8).

  Reconciles all in-flight and uncertain state cleanly before new conflicting
  work is admitted, keeping ALL Git, connector, and provider I/O strictly
  OUTSIDE SQLite transactions:

  - Refreshes `'active_run_slot'` `owner_token` when an active non-terminal run
    exists (clearing it ONLY when no active non-terminal run exists) and
    releases stale `'sandbox_slot'` / `'git_integration_slot'` leases from dead
    workers.
  - Finds orphaned `'in_progress'` `task_attempts` whose worker PID is dead or
    absent in `Beam.RunRegistry` and reconciles them via
    `reconcile_crashed_attempt/2` (capturing redacted dirty diffs into
    `artifact_records`, removing stale `.git/index.lock` & dirty worktrees,
    releasing `task_write_reservations`, and resetting retryable tasks cleanly).
  - Reconciles `'uncertain_reconciling'` `budget_reservations` via
    `Beam.Budget.reconcile_uncertain_turn/2` (never refunding dispatched
    Opus turns).
  - Reconciles `'in_flight'` / `'uncertain_needs_reconcile'` `'connector_fetch'`
    `external_actions` via durable receipts (`Beam.Connectors.Source.reconcile_receipt/2`)
    with ZERO duplicate fetches.
  - Reconciles `'in_flight'` / `'uncertain_needs_reconcile'` `'git_create_pr'` /
    `'git_push_branch'` `external_actions` via
    `Beam.Git.Publisher.find_existing_pr/3` restoring the exact accepted PR
    with ZERO duplicate PRs.
  """

  @doc """
  Reconciles global locks, orphaned attempts, uncertain Opus turns, uncertain
  connector fetches, and uncertain Git PR publishes across all runs.
  """
  @spec reconcile_all(keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate reconcile_all(opts \\ []), to: Beam.Recovery.Reconciler.Boot

  @doc """
  Reconciles orphaned attempts, uncertain Opus turns, uncertain connector
  fetches, and uncertain publish actions scoped to a single `run_id`.
  """
  @spec reconcile_run(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate reconcile_run(run_id, opts \\ []), to: Beam.Recovery.Reconciler.Boot

  @doc """
  Reconciles a single crashed or orphaned `task_attempt`.

  - For `edit` attempts with a worktree:
    1. Marks `reconciliation_status = 'pending'` (blocking concurrent retry claims).
    2. Calls `Beam.Git.Worktree.reconcile_crashed_worktree/3` OUTSIDE SQLite
       (checking interrupted-promotion CAS first; otherwise capturing a bounded
       redacted dirty diff, clearing stale `.git/index.lock`, removing & pruning
       the dirty worktree).
    3. Stores the redacted dirty diff in `artifact_records`, marks the attempt
       `outcome_status = 'failed'`, `reconciliation_status = 'reconciled_discarded'`,
       clears `task_write_reservations.is_active = 0`, releases any held locks,
       and resets retryable tasks (`active_attempt_id = NULL`, `status = 'ready'`)
       so the scheduler can retry cleanly in a fresh worktree.
  - For non-edit crashed attempts (or edit attempts without a worktree):
    marks `reconciliation_status = 'reconciled_clean'`, releases locks, and
    unblocks clean retry.
  """
  @spec reconcile_crashed_attempt(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate reconcile_crashed_attempt(attempt_id, opts \\ []), to: Beam.Recovery.Reconciler.Boot
end
