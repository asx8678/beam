defmodule Beam.Runs.RunServer do
  @moduledoc """
  Per-run OTP coordinator (`GenServer`, `restart: :transient`, registered in
  `Beam.RunRegistry` under `{:run, run_id}`).

  Architecture guarantees (`IMPLEMENTATION_PLAN.md` §2.2):
  - SQLite — never GenServer memory — is the sole source of truth. On start or
    restart, `RunServer` reloads the run from SQLite, re-monitors any live
    `{:worker, attempt_id}` processes, and triggers crash reconciliation for
    any orphaned or `needs_reconciliation` / `pending` attempts.
  - Runs planner and independent fresh-reviewer turns asynchronously under
    `Beam.AsyncTasks` so `RunServer` remains 100% responsive to `:DOWN`,
    `:pause`, `:resume`, `:cancel`, `:queue_correction`, and `:worker_finished`.
  - Automatically drives the live run lifecycle (`auto_plan: true` by default):
    initial rev-0 planning -> atomic task claiming -> worker execution ->
    fresh review / amendments / Critical final review -> settled transition
    (`awaiting_review` / `blocked` / `completed` / `failed`) with atomic
    `'active_run_slot'` release on terminal states.
  """
  use GenServer, restart: :transient

  defstruct [
    :run_id,
    :repo,
    :dynamic_repo,
    :scheduler_server,
    :workers_supervisor,
    :admission_limit,
    :acp_opts,
    :planner_acp_opts,
    :worker_opts,
    :boot_id,
    auto_plan: true,
    monitors: %{},
    attempt_monitors: %{},
    pending_corrections: [],
    pending_followups: [],
    pending_escalations: [],
    haiku_max_failures: 0,
    planner_task_ref: nil,
    planner_task_pid: nil,
    planner_waiters: [],
    queued_planner_calls: [],
    planner_snapshot: nil,
    reviewer_task_ref: nil,
    reviewer_task_pid: nil,
    reviewed_dispute_task_ids: MapSet.new(),
    initial_plan_failed?: false,
    final_review_attempted?: false
  ]

  # ---------------------------------------------------------------------------
  # Public Client API
  # ---------------------------------------------------------------------------

  @spec start_link(String.t(), keyword()) :: GenServer.on_start()
  defdelegate start_link(run_id, opts \\ []), to: Beam.Runs.RunServer.Lifecycle

  @doc "Registry `via` tuple for `{:run, run_id}`."
  @spec via_tuple(String.t()) :: {:via, Registry, {module(), {:run, String.t()}}}
  defdelegate via_tuple(run_id), to: Beam.Runs.RunServer.Lifecycle

  @doc "Returns the PID of the running `RunServer` for `run_id`, or `nil`."
  @spec whereis(String.t()) :: pid() | nil
  defdelegate whereis(run_id), to: Beam.Runs.RunServer.Lifecycle

  @doc """
  Safe cross-worker notification called by `Beam.RecoveryBoot` or
  `Beam.Recovery.Reconciler` after reconciling orphaned attempts/actions.
  Reloads authoritative SQLite state, re-monitors live workers, and kicks orchestration.
  """
  @spec notify_recovery(String.t(), keyword()) :: :ok
  defdelegate notify_recovery(run_id, opts \\ []), to: Beam.Runs.RunServer.Lifecycle

  @doc """
  Requests an immediate atomic claim & orchestration pass for `run_id`.
  """
  @spec kick(String.t() | pid(), keyword()) :: :ok
  defdelegate kick(pid_or_run_id, opts \\ []), to: Beam.Runs.RunServer.Lifecycle

  @doc """
  Hook invoked by `Beam.Scheduler` when a background claim succeeds, ensuring
  `RunServer` is running via `Beam.RunSupervisor.ensure_started/1` so every
  worker is strictly monitored by its `RunServer`.
  """
  @spec dispatch_claimed_attempt(map()) :: {:ok, pid()} | {:error, term()} | :ok
  defdelegate dispatch_claimed_attempt(claimed), to: Beam.Runs.RunServer.Lifecycle

  @doc """
  Executes one planner boundary turn for `run_id` asynchronously under
  `Beam.AsyncTasks` (keeping `RunServer` responsive while waiting) and returns
  its result to the caller.
  """
  @spec run_planner_turn(String.t() | pid(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate run_planner_turn(pid_or_run_id, opts \\ []), to: Beam.Runs.RunServer.Lifecycle

  @doc """
  Queues an operator correction bound to the run's `current_plan_revision`
  for application at the next planner turn boundary (or immediately when
  `apply_immediately: true`).
  """
  @spec queue_correction(String.t() | pid(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate queue_correction(pid_or_run_id, correction, opts \\ []),
    to: Beam.Runs.RunServer.Lifecycle

  @doc "Pauses new work on the run server (in-flight workers finish cleanly)."
  @spec pause(String.t() | pid()) :: :ok
  defdelegate pause(pid_or_run_id), to: Beam.Runs.RunServer.Lifecycle

  @doc "Resumes new claims and orchestration progression on the run server."
  @spec resume(String.t() | pid()) :: :ok
  defdelegate resume(pid_or_run_id), to: Beam.Runs.RunServer.Lifecycle

  @doc "Cancels active workers on the run server and stops it cleanly."
  @spec cancel(String.t() | pid()) :: :ok
  defdelegate cancel(pid_or_run_id), to: Beam.Runs.RunServer.Lifecycle

  @doc """
  Synchronously cancels in-flight planner/reviewer tasks and all monitored
  `WorkerServer`s, waiting briefly for them to terminate cleanly before stopping.
  """
  @spec cancel_and_wait(String.t() | pid(), timeout()) :: :ok
  defdelegate cancel_and_wait(pid_or_run_id, timeout_ms \\ 5000),
    to: Beam.Runs.RunServer.Lifecycle

  @doc "Returns live `RunServer` status and monitored worker telemetry."
  @spec status(String.t() | pid()) :: {:ok, map()} | {:error, :run_server_not_running}
  defdelegate status(pid), to: Beam.Runs.RunServer.Lifecycle

  @impl true
  defdelegate init(init_arg), to: Beam.Runs.RunServer.Lifecycle

  @impl true
  defdelegate handle_call(request, from, state), to: Beam.Runs.RunServer.Lifecycle

  @impl true
  defdelegate handle_cast(message, state), to: Beam.Runs.RunServer.Lifecycle

  @impl true
  defdelegate handle_info(message, state), to: Beam.Runs.RunServer.Lifecycle

  @impl true
  defdelegate terminate(reason, state), to: Beam.Runs.RunServer.Lifecycle
end
