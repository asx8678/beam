defmodule Beam.Sandbox.Manager.Execution do
  @moduledoc false

  alias Beam.Redactor
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.CleanupReceipt
  alias Beam.Sandbox.Runner.RunResult
  @default_cancel_grace_ms 1_000
  @default_max_output_bytes 262_144

  def launch_active(spec, runner, opts, from, state) do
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

        timeout_ref =
          Process.send_after(self(), {:sandbox_timeout, spec.execution_id}, timeout_ms)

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

  def initiate_cancellation(active, new_status, opts) do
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

  def finish_active(active, completion_event, state) do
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
    max_bytes =
      get_in(active.spec.limits || %{}, [:max_output_bytes]) || @default_max_output_bytes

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

  def remove_from_queue(queue, execution_id) do
    list = :queue.to_list(queue)

    case Enum.split_with(list, &(&1.execution_id == execution_id)) do
      {[found | extra], remaining} ->
        {:found, found, :queue.from_list(extra ++ remaining)}

      {[], _} ->
        :not_found
    end
  end

  def fail_queued(queue, reply) do
    queue
    |> :queue.to_list()
    |> Enum.each(fn entry -> safe_reply(entry.from, reply) end)
  end

  def safe_reply(from, reply) do
    GenServer.reply(from, reply)
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  def safe_capabilities(runner, opts) do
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

  def release_lock_hook(%{release: fun}, execution_id) when is_function(fun, 1) do
    _ = fun.(execution_id)
    :ok
  rescue
    _ -> :ok
  end

  def release_lock_hook(_, _execution_id), do: :ok

  def resolve_runner(opts, state) do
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

  def normalize_map(list) when is_list(list), do: Map.new(list)

  def normalize_map(map) when is_map(map), do: map

  def normalize_map(_), do: %{}

  def generate_execution_id do
    "mgr_sbx_#{System.unique_integer([:positive, :monotonic])}"
  end
end
