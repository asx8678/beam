defmodule Beam.Workers.WorkerServer do
  @moduledoc """
  Ephemeral per-attempt worker (`GenServer`, mandatory `restart: :temporary`,
  registered in `Beam.RunRegistry` under `{:worker, attempt_id}`).

  Executes the blocking ACP/sandbox/Git/publish attempt inside a linked child
  process owned by `WorkerServer`, updating `acp_pid`, `current_turn_id`,
  `isolated_workdir`, and `worktree_path` via messages so `cancel/1` immediately
  interrupts in-flight turns, cleans up workdirs, and releases credit holds.

  Executes a single claimed `task_attempt` by `task.kind`:
  - `investigate`: isolated read-only directory (zero Git worktree!), Kiro ACP
    session with pre-dispatch capability/effort verification (refusing any
    unbudgeted `opus_5_5` dispatch and persisting an `effort_mismatch_fallback`
    `PendingDecision` on `:block_and_ask`), records redacted cited findings,
    honors `late_ignored` for superseded attempts, and reports 429 throttle
    backpressure to `Beam.Scheduler`.
  - `reproduce`: delegates to `Beam.Verification.Runner.run_reproducer/3`.
  - `edit`: creates a dedicated detached `Beam.Git.Worktree`, executes Kiro
    ACP edit prompt scoped to reserved paths (with zero production host-write
    hook on model JSON!), moves task to `awaiting_integration`, delegates to
    `Beam.Git.Integrator.integrate_attempt/2` (handling `{:approval_needed, _}`
    cleanly), and auto-reconciles failed edits via `Reconciler`.
  - `verify`: delegates to `Beam.Verification.Runner.run_verification/3`.
  - `publish`: delegates to `Beam.Publishing.publish_task_attempt/2`.
  """
  use GenServer, restart: :temporary

  defstruct [
    :attempt_id,
    :run_id,
    :task_id,
    :repo,
    :dynamic_repo,
    :scheduler_server,
    :notify_pid,
    :acp_opts,
    :integrator_opts,
    :runner_opts,
    :publish_opts,
    :state_dir,
    :acp_pid,
    :current_turn_id,
    :isolated_workdir,
    :worktree_path,
    :edit_hook,
    :budget_reservation_id,
    :exec_pid,
    :force_kill_timer,
    cancelled?: false,
    notified?: false
  ]

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  @spec start_link(String.t(), keyword()) :: GenServer.on_start()
  defdelegate start_link(attempt_id, opts \\ []), to: Beam.Workers.WorkerServer.Lifecycle

  @doc """
  Registry `via` tuple for `{:worker, attempt_id}`.
  """
  @spec via_tuple(String.t()) :: {:via, Registry, {module(), {:worker, String.t()}}}
  defdelegate via_tuple(attempt_id), to: Beam.Workers.WorkerServer.Lifecycle

  @doc """
  Looks up the live `WorkerServer` PID for `attempt_id` in `Beam.RunRegistry`.
  """
  @spec whereis(String.t()) :: pid() | nil
  defdelegate whereis(attempt_id), to: Beam.Workers.WorkerServer.Lifecycle

  @doc """
  Requests immediate cancellation of an active worker attempt (by `attempt_id` or `pid`).
  """
  @spec cancel(String.t() | pid()) :: :ok
  defdelegate cancel(pid), to: Beam.Workers.WorkerServer.Lifecycle

  @impl true
  defdelegate init(init_arg), to: Beam.Workers.WorkerServer.Lifecycle

  @impl true
  defdelegate handle_cast(message, state), to: Beam.Workers.WorkerServer.Lifecycle

  @impl true
  defdelegate handle_info(message, state), to: Beam.Workers.WorkerServer.Lifecycle

  @impl true
  defdelegate terminate(reason, state), to: Beam.Workers.WorkerServer.Lifecycle
end
