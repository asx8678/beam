defmodule Beam.Git.Integrator do
  @moduledoc """
  Single global Git integration serializer (`GenServer`) implementing the
  7-step check-before-CAS-promotion pipeline (`IMPLEMENTATION_PLAN.md` §5.3, M7):

  1. Acquire `'git_integration_slot'` in `resource_locks` (strict lock ordering:
     ALWAYS `'git_integration_slot'` BEFORE `'sandbox_slot'`).
  2. Validate worktree changes via `Beam.Git.Worktree.validate_changes/4`
     (reserved paths, symlink escapes, `.git` tampering) plus verbatim frozen
     reproducer tamper check. Out-of-bounds or tampered edits abort cleanly
     without touching `refs/beam/runs/<run_id>`.
  3. Commit verified changes and, if `refs/beam/runs/<run_id>` advanced
     concurrently, cherry-pick cleanly onto the current run head (on conflict:
     abort cleanly with `error_code = 'needs_rebase'`).
  4. Pin candidate ref `refs/beam/candidates/<run_id>/...` -> `candidate_commit_sha`.
  5. Invoke `Beam.Verification.Runner.verify_candidate_commit/3` BEFORE
     promotion; if required checks or frozen reproducer fail, abort cleanly
     without advancing `refs/beam/runs/<run_id>`.
  6. Promote `refs/beam/runs/<run_id>` via guarded CAS
     `Beam.Git.Worktree.update_ref_cas/5`.
  7. Atomically in ONE `BEGIN IMMEDIATE` transaction: complete task & attempt,
     clear `task_write_reservations.is_active = 0`, release
     `'git_integration_slot'`, invoke
     `Beam.Budget.on_candidate_commit_changed/3` (preserving the just-verified
     candidate evidence IDs), emit `attempt_integrated`, and remove worktree
     cleanly post-commit.
  """
  use GenServer

  defstruct total_integrations: 0,
            last_attempt_id: nil

  # ---------------------------------------------------------------------------
  # Client API
  # ---------------------------------------------------------------------------

  @doc """
  Starts the singleton `Beam.Git.Integrator` GenServer.
  Pass `name: nil` for isolated test instances.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  defdelegate start_link(opts \\ []), to: Beam.Git.Integrator.Pipeline

  @doc """
  Serializes and executes the full 7-step check-before-CAS-promotion Git
  integration pipeline for an `edit` `attempt_id`.
  """
  @spec integrate_attempt(String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  defdelegate integrate_attempt(attempt_id, opts \\ []), to: Beam.Git.Integrator.Pipeline

  @doc """
  Returns live serializer telemetry.
  """
  @spec status(GenServer.server()) :: map()
  defdelegate status(server \\ __MODULE__), to: Beam.Git.Integrator.Pipeline

  @impl GenServer
  defdelegate init(opts), to: Beam.Git.Integrator.Pipeline

  @impl GenServer
  defdelegate handle_call(request, from, state), to: Beam.Git.Integrator.Pipeline
end
