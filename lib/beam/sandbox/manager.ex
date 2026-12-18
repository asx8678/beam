defmodule Beam.Sandbox.Manager do
  @moduledoc """
  Single-sandbox execution serializer (`GenServer`) enforcing at most ONE active
  sandbox execution at a time.

  Responsibilities:
  - Enforces the single-sandbox concurrency invariant (FIFO wait queue or
    immediate `{:error, :sandbox_slot_busy}` when `wait: false`).
  - Evaluates `Beam.Sandbox.Policy` and verifies runner isolation
    capabilities before acquiring the slot or launching a check.
  - Enforces wall-clock execution timeouts and explicit cancellation without
    blocking the GenServer control loop.
  - Guarantees bounded, secret-redacted stdout/stderr via `Beam.Redactor`.
  - Unconditionally runs `verify_cleanup/2` on completion, cancellation,
    timeout, or runner crash; marks the manager `:degraded` (blocking all
    subsequent runs fail-closed) if cleanup verification fails.
  """
  use GenServer

  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Sandbox.Runner.RunSpec

  defstruct active: nil,
            queue: :queue.new(),
            preflights: %{},
            degraded?: false,
            degraded_reason: nil,
            peak_concurrent: 0,
            total_executions: 0,
            default_runner: nil,
            lock_hooks: nil

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  @doc """
  Starts the `Beam.Sandbox.Manager` GenServer.

  Options:
  - `:name` — registered process name (defaults to `__MODULE__`; pass `nil` for unnamed)
  - `:runner` — optional default `Beam.Sandbox.Runner` module override
  - `:lock_hooks` — optional `%{acquire: (String.t() -> :ok | {:error, term()}), release: (String.t() -> :ok)}`
    for integrating persistent DB slot locks
  """
  defdelegate start_link(opts \\ []), to: Beam.Sandbox.Manager.Queue

  @doc """
  Evaluates policy/capabilities and executes a sandboxed check serially through
  the single global sandbox slot.

  Accepts either:
  - A `%RunSpec{}` (directly verified for offline profile, limits, and runner
    isolation capabilities, or also evaluated against `opts[:policy_context]`
    when provided).
  - A policy request `map()` (evaluated via `Beam.Sandbox.Policy.evaluate/2`
    using `opts[:policy_context]`; only `{:automatic, decision}` proceeds to
    execution, while `{:blocked, decision}` and `{:approval_needed, decision}`
    are returned immediately without acquiring the slot).

  Options:
  - `:server` — Manager server PID or name (default `__MODULE__`)
  - `:runner` — Runner adapter override
  - `:policy_context` — Project/run context map/keyword passed to `Policy.evaluate/2`
  - `:wait` — whether to queue if busy (default `true`; `false` returns
    `{:error, :sandbox_slot_busy}`)
  - `:timeout_ms` — execution wall-clock timeout override in ms
  - `:cancel_grace_ms` — grace period in ms after cancel before forceful kill
  - `:call_timeout_ms` — `GenServer.call/3` timeout (default `150_000`)
  """
  @spec execute(RunSpec.t() | map(), keyword()) ::
          {:ok, RunResult.t()}
          | {:blocked, PolicyDecision.t()}
          | {:approval_needed, PolicyDecision.t()}
          | {:error, term()}
  defdelegate execute(spec_or_request, opts \\ []), to: Beam.Sandbox.Manager.Queue

  @doc """
  Alias for `execute/2`.
  """
  @spec run_check(RunSpec.t() | map(), keyword()) ::
          {:ok, RunResult.t()}
          | {:blocked, PolicyDecision.t()}
          | {:approval_needed, PolicyDecision.t()}
          | {:error, term()}
  defdelegate run_check(spec_or_request, opts \\ []), to: Beam.Sandbox.Manager.Queue

  @doc """
  Cancels an active or queued sandbox execution by `execution_id`.
  """
  @spec cancel(String.t(), keyword()) :: :ok | {:error, term()}
  defdelegate cancel(execution_id, opts \\ []), to: Beam.Sandbox.Manager.Queue

  @doc """
  Returns live serializer telemetry (`busy?`, `active_execution_id`,
  `queue_length`, `degraded?`, `degraded_reason`, `peak_concurrent`,
  `total_executions`).
  """
  @spec status(GenServer.server()) :: map()
  defdelegate status(server \\ __MODULE__), to: Beam.Sandbox.Manager.Queue

  @doc """
  Clears degraded state after an operator or recovery step confirms residual
  sandbox artifacts/processes have been cleaned up.
  """
  @spec clear_degraded(GenServer.server()) :: :ok
  defdelegate clear_degraded(server \\ __MODULE__), to: Beam.Sandbox.Manager.Queue

  @impl GenServer
  defdelegate init(opts), to: Beam.Sandbox.Manager.Queue

  @impl GenServer
  defdelegate handle_call(request, from, state), to: Beam.Sandbox.Manager.Queue

  @impl GenServer
  defdelegate handle_info(message, state), to: Beam.Sandbox.Manager.Queue

  @impl GenServer
  defdelegate terminate(reason, state), to: Beam.Sandbox.Manager.Queue
end
