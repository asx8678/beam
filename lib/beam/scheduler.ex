defmodule Beam.Scheduler do
  @moduledoc """
  Adaptive concurrency controller (`GenServer`) and transactional SQLite
  `BEGIN IMMEDIATE` task claim driver implementing `IMPLEMENTATION_PLAN.md`
  §3.4(a) and §4.3.

  Both `Beam.Scheduler` (as a supervised permanent GenServer) and callers /
  tests can invoke `claim_next_task/2` and `release_expired_locks/1` directly
  against `Beam.Repo` or a temp-file WAL dynamic repository.
  """
  use GenServer

  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt

  @doc """
  Starts the permanent `Beam.Scheduler` GenServer holding non-durable
  adaptive scaling state (`AdmissionController`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  defdelegate start_link(opts \\ []), to: Beam.Scheduler.Dispatch

  @doc """
  Enables periodic reconciliation & claim ticks (called by `Beam.RecoveryBoot`
  once synchronous boot recovery finishes). Idempotent if ticks are already enabled.
  """
  @spec enable_ticks(GenServer.server()) :: :ok
  defdelegate enable_ticks(server \\ __MODULE__), to: Beam.Scheduler.Dispatch

  @doc """
  Requests an immediate claim pass for `run_id`.
  """
  @spec kick(String.t(), GenServer.server()) :: :ok
  defdelegate kick(run_id, server \\ __MODULE__), to: Beam.Scheduler.Dispatch

  @doc """
  Returns the current adaptive admission policy snapshot and controller state.
  """
  @spec status(GenServer.server()) :: map()
  defdelegate status(server \\ __MODULE__), to: Beam.Scheduler.Dispatch

  @doc """
  Notifies the scheduler of a clean worker completion to advance AIMD ramp-up.
  """
  @spec report_completion(GenServer.server(), keyword()) :: :ok
  defdelegate report_completion(server \\ __MODULE__, opts \\ []), to: Beam.Scheduler.Dispatch

  @doc """
  Notifies the scheduler of an ACP 429 / provider throttle signal, halving
  `provider_rate_limit_cap`, starting exponential cooldown, and optionally
  recording a `scheduler_throttled` event when `:run_id` is passed.
  """
  @spec report_throttle(GenServer.server(), keyword()) :: map()
  defdelegate report_throttle(server \\ __MODULE__, opts \\ []), to: Beam.Scheduler.Dispatch

  @doc """
  Samples host pressure immediately and updates the controller's capacity limit.
  """
  @spec sample_host_pressure(GenServer.server(), keyword()) :: map()
  defdelegate sample_host_pressure(server \\ __MODULE__, opts \\ []), to: Beam.Scheduler.Dispatch

  @doc """
  Atomically claims the highest-priority eligible task for `run_id` inside ONE
  SQLite `BEGIN IMMEDIATE` transaction per `IMPLEMENTATION_PLAN.md` §3.4(a).

  Zero ACP, Git, sandbox, or HTTP I/O occurs inside the transaction; `run_events`
  broadcasts happen strictly after commit (unless `broadcast: false`).

  Returns:
  - `{:ok, %{task: %Task{}, attempt: %TaskAttempt{}, event: %RunEvent{}}}`
  - `{:noop, reason}` (`:run_not_found`, `:not_runnable`, `:another_run_active`,
    `:at_admission_limit`, `:no_eligible_task`)
  - `{:error, reason}`

  Options:
  - `:admission_limit` - dynamic concurrent worker cap (default `2`)
  - `:reserved_verify_slots` - verification slot reservation override (`0` or `1`, default `1`)
  - `:worker_node` - worker node/boot identifier (default `"\#{node()}:local"`)
  - `:now_utc` - `%DateTime{}` override for deterministic tests (default `Validations.utc_now_usec/0`)
  - `:est_credits_fn` - `(%Task{} -> non_neg_integer())` micro-credit estimator
  - `:min_haiku_est` - minimum Haiku micro-credit hold threshold (default `10_000`)
  - `:lease_ttl_sec` - lock lease duration in seconds for sandbox/git slots (default `300`)
  - `:broadcast` - whether to broadcast `task_claimed` post-commit (default `true`)
  - `:repo` - Ecto Repo module (default `Beam.Repo`)
  - `:dynamic_repo` - optional dynamic repo PID (temporarily installed for this call)
  """
  @spec claim_next_task(String.t(), keyword()) ::
          {:ok, %{task: Task.t(), attempt: TaskAttempt.t(), event: Beam.Schemas.RunEvent.t()}}
          | {:noop, atom()}
          | {:error, term()}
  defdelegate claim_next_task(run_id, opts \\ []), to: Beam.Scheduler.Dispatch

  @doc """
  Atomically clears expired `'sandbox_slot'` and `'git_integration_slot'` leases
  in `resource_locks` whose `lease_expires_at <= now_utc`.

  Never touches `'active_run_slot'` (owned by `Beam.Runs` & `RecoveryBoot`).
  Returns `{:ok, released_lock_names}`.
  """
  @spec release_expired_locks(keyword()) :: {:ok, [String.t()]} | {:error, term()}
  defdelegate release_expired_locks(opts \\ []), to: Beam.Scheduler.Dispatch

  @doc """
  Extends `resource_locks.lease_expires_at` for `lock_name` currently owned by
  `owner_attempt_id` and refreshes `task_attempts.heartbeat_at`.

  Safe to call inside or outside an active `BEGIN IMMEDIATE` transaction.
  Returns `:ok` if renewed or `{:error, :lock_not_owned}` if the lock is no
  longer held by `owner_attempt_id`.
  """
  @spec renew_lock_lease(String.t(), String.t(), keyword()) ::
          :ok | {:error, :lock_not_owned | term()}
  defdelegate renew_lock_lease(lock_name, owner_attempt_id, opts \\ []),
    to: Beam.Scheduler.Dispatch

  @impl true
  defdelegate init(opts), to: Beam.Scheduler.Lifecycle

  @impl true
  defdelegate handle_call(request, from, state), to: Beam.Scheduler.Lifecycle

  @impl true
  defdelegate handle_cast(message, state), to: Beam.Scheduler.Lifecycle

  @impl true
  defdelegate handle_info(message, state), to: Beam.Scheduler.Lifecycle
end
