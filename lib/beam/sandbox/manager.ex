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

  alias Beam.Redactor
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunResult, RunSpec}

  @default_call_timeout_ms 150_000
  @default_cancel_grace_ms 1_000
  @default_max_output_bytes 262_144

  defstruct active: nil,
            queue: :queue.new(),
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
  def start_link(opts \\ []) do
    {gen_opts, init_opts} =
      case Keyword.fetch(opts, :name) do
        {:ok, nil} -> {[], Keyword.delete(opts, :name)}
        {:ok, name} -> {[name: name], Keyword.delete(opts, :name)}
        :error -> {[name: __MODULE__], opts}
      end

    GenServer.start_link(__MODULE__, init_opts, gen_opts)
  end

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
  def execute(spec_or_request, opts \\ []) do
    server = Keyword.get(opts, :server, __MODULE__)
    call_timeout = Keyword.get(opts, :call_timeout_ms, @default_call_timeout_ms)
    GenServer.call(server, {:execute, spec_or_request, opts}, call_timeout)
  end

  @doc """
  Alias for `execute/2`.
  """
  @spec run_check(RunSpec.t() | map(), keyword()) ::
          {:ok, RunResult.t()}
          | {:blocked, PolicyDecision.t()}
          | {:approval_needed, PolicyDecision.t()}
          | {:error, term()}
  def run_check(spec_or_request, opts \\ []), do: execute(spec_or_request, opts)

  @doc """
  Cancels an active or queued sandbox execution by `execution_id`.
  """
  @spec cancel(String.t(), keyword()) :: :ok | {:error, term()}
  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    server = Keyword.get(opts, :server, __MODULE__)
    GenServer.call(server, {:cancel, execution_id, opts}, 15_000)
  end

  @doc """
  Returns live serializer telemetry (`busy?`, `active_execution_id`,
  `queue_length`, `degraded?`, `degraded_reason`, `peak_concurrent`,
  `total_executions`).
  """
  @spec status(GenServer.server()) :: map()
  def status(server \\ __MODULE__) do
    GenServer.call(server, :status)
  end

  @doc """
  Clears degraded state after an operator or recovery step confirms residual
  sandbox artifacts/processes have been cleaned up.
  """
  @spec clear_degraded(GenServer.server()) :: :ok
  def clear_degraded(server \\ __MODULE__) do
    GenServer.call(server, :clear_degraded)
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  @impl GenServer
  def init(opts) do
    state = %__MODULE__{
      default_runner: Keyword.get(opts, :runner),
      lock_hooks: Keyword.get(opts, :lock_hooks)
    }

    {:ok, state}
  end

  @impl GenServer
  def handle_call(:status, _from, state) do
    reply = %{
      busy?: not is_nil(state.active),
      active_execution_id: state.active && state.active.execution_id,
      queue_length: :queue.len(state.queue),
      degraded?: state.degraded?,
      degraded_reason: state.degraded_reason,
      peak_concurrent: state.peak_concurrent,
      total_executions: state.total_executions
    }

    {:reply, reply, state}
  end

  def handle_call(:clear_degraded, _from, state) do
    {:reply, :ok, %{state | degraded?: false, degraded_reason: nil}}
  end

  def handle_call({:execute, _spec_or_req, _opts}, _from, %{degraded?: true} = state) do
    {:reply, {:error, {:sandbox_degraded_cleanup_failed, state.degraded_reason}}, state}
  end

  def handle_call({:execute, spec_or_req, opts}, from, state) do
    runner = resolve_runner(opts, state)
    run_opts = Keyword.put(opts, :runner, runner)

    case preflight_and_build_spec(spec_or_req, runner, run_opts) do
      {:blocked, %PolicyDecision{} = decision} ->
        {:reply, {:blocked, decision}, state}

      {:approval_needed, %PolicyDecision{} = decision} ->
        {:reply, {:approval_needed, decision}, state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}

      {:ok, %RunSpec{} = spec} ->
        enqueue_or_launch(spec, runner, run_opts, from, state)
    end
  end

  def handle_call({:cancel, execution_id, opts}, from, state) do
    case state.active do
      %{execution_id: ^execution_id} = active ->
        updated = initiate_cancellation(active, :cancelling, opts)

        if Keyword.get(opts, :await_cleanup, false) do
          waiting = %{updated | cancel_waiters: [from | updated.cancel_waiters]}
          {:noreply, %{state | active: waiting}}
        else
          {:reply, :ok, %{state | active: updated}}
        end

      _ ->
        case remove_from_queue(state.queue, execution_id) do
          {:found, removed_entry, new_queue} ->
            GenServer.reply(removed_entry.from, {:error, :cancelled})
            {:reply, :ok, %{state | queue: new_queue}}

          :not_found ->
            {:reply, {:error, :execution_not_found}, state}
        end
    end
  end

  @impl GenServer
  def handle_info({:sandbox_runner_done, execution_id, raw_result}, state) do
    case state.active do
      %{execution_id: ^execution_id} = active ->
        {:noreply, finish_active(active, {:done, raw_result}, state)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:sandbox_timeout, execution_id}, state) do
    case state.active do
      %{execution_id: ^execution_id, status: :running} = active ->
        updated = initiate_cancellation(active, :timed_out, active.opts)
        {:noreply, %{state | active: updated}}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:sandbox_force_kill, execution_id}, state) do
    case state.active do
      %{execution_id: ^execution_id, worker_pid: pid} when is_pid(pid) ->
        if Process.alive?(pid) do
          Process.exit(pid, :kill)
        end

        {:noreply, state}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case state.active do
      %{monitor_ref: ^ref} = active ->
        {:noreply, finish_active(active, {:down, reason}, state)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info(_other, state), do: {:noreply, state}

  # ---------------------------------------------------------------------------
  # Pre-Launch Policy & Capability Verification
  # ---------------------------------------------------------------------------

  defp preflight_and_build_spec(%RunSpec{} = spec, runner, opts) do
    cond do
      Keyword.has_key?(opts, :policy_context) ->
        req =
          spec
          |> Map.from_struct()
          |> Map.put_new(:runner_profile, spec.profile)

        evaluate_policy_for_launch(req, runner, opts, spec)

      String.contains?(String.downcase(to_string(spec.profile || "")), "docker") ->
        {:error, :docker_explicitly_excluded}

      spec.profile not in [nil, "ex_sandbox_bwrap_offline"] ->
        {:error, {:unapproved_runner_profile, spec.profile}}

      spec.network not in [nil, :none] ->
        {:error, :non_offline_network_prohibited}

      true ->
        case safe_capabilities(runner, opts) do
          {:ok, %CapabilityReport{available?: true, status: status} = rep}
          when status in [:ok, :fake_runner] ->
            execution_id = spec.execution_id || generate_execution_id()
            {:ok, %{spec | execution_id: execution_id, environment_digest: spec.environment_digest || rep.environment_digest}}

          {:ok, %CapabilityReport{reason: reason}} ->
            {:error, {:isolation_unavailable, reason || :linux_isolation_unavailable}}

          {:error, reason} ->
            {:error, {:isolation_unavailable, reason}}
        end
    end
  end

  defp preflight_and_build_spec(request, runner, opts) when is_map(request) do
    evaluate_policy_for_launch(request, runner, opts, nil)
  end

  defp preflight_and_build_spec(_, _runner, _opts), do: {:error, :invalid_sandbox_request}

  defp evaluate_policy_for_launch(request, runner, opts, base_spec) do
    cap_report =
      case safe_capabilities(runner, opts) do
        {:ok, %CapabilityReport{} = rep} -> rep
        {:error, reason} -> %CapabilityReport{runner: runner, available?: false, status: :blocked, reason: reason}
      end

    policy_ctx =
      opts
      |> Keyword.get(:policy_context, %{})
      |> normalize_map()
      |> Map.put_new(:runner_capabilities, cap_report)
      |> Map.put_new(:runner_opts, opts)

    case Policy.evaluate(request, policy_ctx) do
      {:blocked, %PolicyDecision{} = decision} ->
        {:blocked, decision}

      {:approval_needed, %PolicyDecision{} = decision} ->
        {:approval_needed, decision}

      {:automatic, %PolicyDecision{} = decision} ->
        {:ok, build_run_spec_from_decision(decision, request, base_spec)}
    end
  end

  defp build_run_spec_from_decision(%PolicyDecision{} = decision, request, base_spec) do
    spec_map = decision.sandbox_spec || %{}
    mounts = Map.get(spec_map, :read_only_mounts, %{})
    base = base_spec || %RunSpec{}

    execution_id =
      base.execution_id ||
        Map.get(request, :execution_id) ||
        Map.get(request, "execution_id") ||
        generate_execution_id()

    %RunSpec{
      execution_id: execution_id,
      run_id: base.run_id || Map.get(request, :run_id) || Map.get(request, "run_id"),
      task_id: base.task_id || Map.get(request, :task_id) || Map.get(request, "task_id"),
      attempt_id: base.attempt_id || Map.get(request, :attempt_id) || Map.get(request, "attempt_id"),
      check_name: decision.check_name,
      command: Map.get(spec_map, :command) || base.command,
      profile: decision.profile,
      commit_sha: decision.candidate_commit_sha,
      source_path: Map.get(mounts, :source_path) || base.source_path,
      deps_path: Map.get(mounts, :deps_path) || base.deps_path,
      fixtures: Map.get(mounts, :fixtures) || base.fixtures || [],
      working_dir: base.working_dir || "/work/source",
      env: Map.get(spec_map, :env, base.env),
      limits: Map.get(spec_map, :limits, base.limits),
      network: :none,
      inputs_digest: decision.inputs_digest,
      check_digest: decision.check_digest,
      environment_digest: decision.environment_digest,
      policy_version: decision.policy_version,
      metadata: Map.merge(base.metadata || %{}, %{binding_digest: decision.binding_digest})
    }
  end

  # ---------------------------------------------------------------------------
  # Slot Serialization, Launch, Cancel & Cleanup Verification
  # ---------------------------------------------------------------------------

  defp enqueue_or_launch(spec, runner, opts, from, %{active: nil} = state) do
    case launch_active(spec, runner, opts, from, state) do
      {:ok, new_state} -> {:noreply, new_state}
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  defp enqueue_or_launch(spec, runner, opts, from, state) do
    if Keyword.get(opts, :wait, true) do
      entry = %{
        execution_id: spec.execution_id,
        spec: spec,
        runner: runner,
        opts: opts,
        from: from
      }

      {:noreply, %{state | queue: :queue.in(entry, state.queue)}}
    else
      {:reply, {:error, :sandbox_slot_busy}, state}
    end
  end

  defp launch_active(spec, runner, opts, from, state) do
    case acquire_lock_hook(state.lock_hooks, spec.execution_id) do
      :ok ->
        manager_pid = self()
        timeout_ms = resolve_timeout_ms(spec, opts)
        exec_opts = Keyword.put(opts, :timeout_ms, timeout_ms)

        {worker_pid, monitor_ref} =
          spawn_monitor(fn ->
            result = runner.run_check(spec, exec_opts)
            send(manager_pid, {:sandbox_runner_done, spec.execution_id, result})
          end)

        timeout_ref = Process.send_after(self(), {:sandbox_timeout, spec.execution_id}, timeout_ms)

        active = %{
          execution_id: spec.execution_id,
          from: from,
          runner: runner,
          spec: spec,
          opts: exec_opts,
          worker_pid: worker_pid,
          monitor_ref: monitor_ref,
          timeout_ref: timeout_ref,
          cancel_ref: nil,
          status: :running,
          started_at_mono: System.monotonic_time(:millisecond),
          started_at: DateTime.utc_now(),
          cancel_waiters: []
        }

        new_state = %{
          state
          | active: active,
            peak_concurrent: max(state.peak_concurrent, 1),
            total_executions: state.total_executions + 1
        }

        {:ok, new_state}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp initiate_cancellation(active, new_status, opts) do
    if active.timeout_ref, do: Process.cancel_timer(active.timeout_ref)

    try do
      _ = active.runner.cancel(active.execution_id, opts)
    rescue
      _ -> :ok
    end

    cancel_ref =
      if active.cancel_ref do
        active.cancel_ref
      else
        grace_ms = Keyword.get(opts, :cancel_grace_ms, @default_cancel_grace_ms)
        Process.send_after(self(), {:sandbox_force_kill, active.execution_id}, grace_ms)
      end

    effective_status =
      if active.status == :timed_out, do: :timed_out, else: new_status

    %{active | status: effective_status, timeout_ref: nil, cancel_ref: cancel_ref}
  end

  defp finish_active(active, completion_event, state) do
    if active.timeout_ref, do: Process.cancel_timer(active.timeout_ref)
    if active.cancel_ref, do: Process.cancel_timer(active.cancel_ref)
    Process.demonitor(active.monitor_ref, [:flush])

    cleanup_result = safe_verify_cleanup(active.runner, active.execution_id, active.opts)
    {cleanup_receipt, degraded_reason} = interpret_cleanup(active.execution_id, cleanup_result)

    reply = build_final_reply(active, completion_event, cleanup_receipt)
    release_lock_hook(state.lock_hooks, active.execution_id)

    GenServer.reply(active.from, reply)
    Enum.each(active.cancel_waiters, &GenServer.reply(&1, :ok))

    state = %{state | active: nil}

    if not is_nil(degraded_reason) do
      fail_queued(state.queue, {:error, {:sandbox_degraded_cleanup_failed, degraded_reason}})
      %{state | queue: :queue.new(), degraded?: true, degraded_reason: degraded_reason}
    else
      dispatch_next_queued(state)
    end
  end

  defp build_final_reply(active, {:done, {:ok, %RunResult{} = res}}, cleanup_receipt) do
    max_bytes = get_in(active.spec.limits || %{}, [:max_output_bytes]) || @default_max_output_bytes
    stdout_r = Redactor.redact_and_truncate(res.stdout || "", max_bytes)
    stderr_r = Redactor.redact_and_truncate(res.stderr || "", max_bytes)

    final_status =
      case active.status do
        :timed_out -> :timed_out
        :cancelling -> :cancelled
        _ -> res.status
      end

    final_reason =
      case final_status do
        :timed_out -> :timed_out
        :cancelled -> :cancelled
        _ -> res.reason
      end

    {:ok,
     %{
       res
       | status: final_status,
         reason: final_reason,
         stdout: stdout_r.content,
         stderr: stderr_r.content,
         stdout_truncated: res.stdout_truncated or stdout_r.was_truncated,
         stderr_truncated: res.stderr_truncated or stderr_r.was_truncated,
         cleanup_receipt: cleanup_receipt
     }}
  end

  defp build_final_reply(active, {:done, {:error, reason}}, cleanup_receipt) do
    case active.status do
      status when status in [:timed_out, :cancelling] ->
        final_status = if status == :timed_out, do: :timed_out, else: :cancelled

        {:ok,
         %RunResult{
           execution_id: active.execution_id,
           status: final_status,
           exit_code: nil,
           stdout: "",
           stderr: "",
           duration_ms: max(System.monotonic_time(:millisecond) - active.started_at_mono, 0),
           cleanup_receipt: cleanup_receipt,
           reason: final_status,
           runner: active.runner,
           profile: active.spec.profile,
           environment_digest: active.spec.environment_digest,
           started_at: active.started_at,
           finished_at: DateTime.utc_now()
         }}

      _ ->
        {:error, Redactor.redact(reason)}
    end
  end

  defp build_final_reply(active, {:down, reason}, cleanup_receipt) do
    {status, normalized_reason} =
      case active.status do
        :timed_out -> {:timed_out, :timed_out}
        :cancelling -> {:cancelled, :cancelled}
        _ -> {:error, {:runner_crashed, Redactor.redact(reason)}}
      end

    {:ok,
     %RunResult{
       execution_id: active.execution_id,
       status: status,
       exit_code: nil,
       stdout: "",
       stderr: "",
       duration_ms: max(System.monotonic_time(:millisecond) - active.started_at_mono, 0),
       cleanup_receipt: cleanup_receipt,
       reason: normalized_reason,
       runner: active.runner,
       profile: active.spec.profile,
       environment_digest: active.spec.environment_digest,
       started_at: active.started_at,
       finished_at: DateTime.utc_now()
     }}
  end

  defp dispatch_next_queued(state) do
    case :queue.out(state.queue) do
      {:empty, _} ->
        state

      {{:value, next}, rest} ->
        case launch_active(next.spec, next.runner, next.opts, next.from, %{state | queue: rest}) do
          {:ok, new_state} ->
            new_state

          {:error, reason} ->
            GenServer.reply(next.from, {:error, reason})
            dispatch_next_queued(%{state | queue: rest})
        end
    end
  end

  defp remove_from_queue(queue, execution_id) do
    list = :queue.to_list(queue)

    case Enum.split_with(list, &(&1.execution_id == execution_id)) do
      {[found | extra], remaining} ->
        {:found, found, :queue.from_list(extra ++ remaining)}

      {[], _} ->
        :not_found
    end
  end

  defp fail_queued(queue, reply) do
    queue
    |> :queue.to_list()
    |> Enum.each(fn entry -> GenServer.reply(entry.from, reply) end)
  end

  defp safe_capabilities(runner, opts) do
    runner.capabilities(opts)
  rescue
    error -> {:error, Exception.message(error)}
  end

  defp safe_verify_cleanup(runner, execution_id, opts) do
    runner.verify_cleanup(execution_id, opts)
  rescue
    error -> {:error, {:cleanup_exception, Exception.message(error)}}
  end

  defp interpret_cleanup(_execution_id, {:ok, %CleanupReceipt{cleaned?: true} = receipt}) do
    {receipt, nil}
  end

  defp interpret_cleanup(_execution_id, {:ok, %CleanupReceipt{cleaned?: false} = receipt}) do
    {receipt, receipt.reason || :cleanup_incomplete}
  end

  defp interpret_cleanup(execution_id, {:error, reason}) do
    receipt = %CleanupReceipt{
      execution_id: execution_id,
      cleaned?: false,
      reason: reason,
      verified_at: DateTime.utc_now()
    }

    {receipt, reason}
  end

  defp acquire_lock_hook(%{acquire: fun}, execution_id) when is_function(fun, 1),
    do: fun.(execution_id)

  defp acquire_lock_hook(_, _execution_id), do: :ok

  defp release_lock_hook(%{release: fun}, execution_id) when is_function(fun, 1) do
    _ = fun.(execution_id)
    :ok
  rescue
    _ -> :ok
  end

  defp release_lock_hook(_, _execution_id), do: :ok

  defp resolve_runner(opts, state) do
    Keyword.get(opts, :runner) ||
      state.default_runner ||
      Runner.adapter(opts)
  end

  defp resolve_timeout_ms(spec, opts) do
    case Keyword.get(opts, :timeout_ms) do
      ms when is_integer(ms) and ms > 0 ->
        ms

      _ ->
        sec = get_in(spec.limits || %{}, [:wall_timeout_sec]) || 120
        sec * 1_000
    end
  end

  defp normalize_map(list) when is_list(list), do: Map.new(list)
  defp normalize_map(map) when is_map(map), do: map
  defp normalize_map(_), do: %{}

  defp generate_execution_id do
    "mgr_sbx_#{System.unique_integer([:positive, :monotonic])}"
  end
end
