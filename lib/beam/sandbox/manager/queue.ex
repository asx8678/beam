defmodule Beam.Sandbox.Manager.Queue do
  @moduledoc false
  alias Beam.Sandbox.Manager.Execution
  alias Beam.Redactor
  alias Beam.Sandbox.LinuxBackend
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.RunSpec
  @default_call_timeout_ms 150_000

  def start_link(opts \\ []) do
    {gen_opts, init_opts} =
      case Keyword.fetch(opts, :name) do
        {:ok, nil} -> {[], Keyword.delete(opts, :name)}
        {:ok, name} -> {[name: name], Keyword.delete(opts, :name)}
        :error -> {[name: Beam.Sandbox.Manager], opts}
      end

    GenServer.start_link(Beam.Sandbox.Manager, init_opts, gen_opts)
  end

  def execute(spec_or_request, opts \\ []) do
    server = Keyword.get(opts, :server, Beam.Sandbox.Manager)
    call_timeout = Keyword.get(opts, :call_timeout_ms, @default_call_timeout_ms)
    GenServer.call(server, {:execute, spec_or_request, opts}, call_timeout)
  end

  def run_check(spec_or_request, opts \\ []), do: execute(spec_or_request, opts)

  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    server = Keyword.get(opts, :server, Beam.Sandbox.Manager)
    GenServer.call(server, {:cancel, execution_id, opts}, 15_000)
  end

  def status(server \\ Beam.Sandbox.Manager) do
    GenServer.call(server, :status)
  end

  def clear_degraded(server \\ Beam.Sandbox.Manager) do
    GenServer.call(server, :clear_degraded)
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  def init(opts) do
    Process.flag(:trap_exit, true)
    # Long-lived supervised Sandbox.Manager owns :beam_linux_backend_runs so
    # ephemeral runner worker_pids never destroy tracking records on exit/kill.
    LinuxBackend.ensure_table()

    state = %Beam.Sandbox.Manager{
      default_runner: Keyword.get(opts, :runner),
      lock_hooks: Keyword.get(opts, :lock_hooks)
    }

    {:ok, state}
  end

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
    runner = Execution.resolve_runner(opts, state)
    run_opts = Keyword.put(opts, :runner, runner)
    manager_pid = self()
    preflight_id = make_ref()

    # Run capability probes and policy evaluation off the GenServer loop so
    # cancel/2, timeouts, and status calls are never blocked by SSH/bwrap probes.
    {preflight_pid, monitor_ref} =
      spawn_monitor(fn ->
        result = preflight_and_build_spec(spec_or_req, runner, run_opts)
        send(manager_pid, {:sandbox_preflight_done, preflight_id, result})
      end)

    entry = %{
      preflight_id: preflight_id,
      from: from,
      runner: runner,
      opts: run_opts,
      pid: preflight_pid,
      monitor_ref: monitor_ref
    }

    {:noreply, %{state | preflights: Map.put(state.preflights, preflight_id, entry)}}
  end

  def handle_call({:cancel, execution_id, opts}, from, state) do
    case state.active do
      %{execution_id: ^execution_id} = active ->
        updated = Execution.initiate_cancellation(active, :cancelling, opts)

        if Keyword.get(opts, :await_cleanup, false) do
          waiting = %{updated | cancel_waiters: [from | updated.cancel_waiters]}
          {:noreply, %{state | active: waiting}}
        else
          {:reply, :ok, %{state | active: updated}}
        end

      _ ->
        case Execution.remove_from_queue(state.queue, execution_id) do
          {:found, removed_entry, new_queue} ->
            GenServer.reply(removed_entry.from, {:error, :cancelled})
            {:reply, :ok, %{state | queue: new_queue}}

          :not_found ->
            {:reply, {:error, :execution_not_found}, state}
        end
    end
  end

  def handle_info({:sandbox_preflight_done, preflight_id, result}, state) do
    case Map.pop(state.preflights, preflight_id) do
      {nil, _} ->
        {:noreply, state}

      {entry, remaining_preflights} ->
        Process.demonitor(entry.monitor_ref, [:flush])
        state = %{state | preflights: remaining_preflights}

        if state.degraded? do
          GenServer.reply(
            entry.from,
            {:error, {:sandbox_degraded_cleanup_failed, state.degraded_reason}}
          )

          {:noreply, state}
        else
          case result do
            {:blocked, %PolicyDecision{} = decision} ->
              GenServer.reply(entry.from, {:blocked, decision})
              {:noreply, state}

            {:approval_needed, %PolicyDecision{} = decision} ->
              GenServer.reply(entry.from, {:approval_needed, decision})
              {:noreply, state}

            {:error, reason} ->
              GenServer.reply(entry.from, {:error, reason})
              {:noreply, state}

            {:ok, %RunSpec{} = spec} ->
              case enqueue_or_launch(spec, entry.runner, entry.opts, entry.from, state) do
                {:noreply, new_state} ->
                  {:noreply, new_state}

                {:reply, reply, new_state} ->
                  GenServer.reply(entry.from, reply)
                  {:noreply, new_state}
              end
          end
        end
    end
  end

  def handle_info({:sandbox_runner_done, execution_id, raw_result}, state) do
    case state.active do
      %{execution_id: ^execution_id} = active ->
        {:noreply, Execution.finish_active(active, {:done, raw_result}, state)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:sandbox_timeout, execution_id}, state) do
    case state.active do
      %{execution_id: ^execution_id, status: :running} = active ->
        updated =
          Execution.initiate_cancellation(active, :timed_out, active.opts)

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
        {:noreply, Execution.finish_active(active, {:down, reason}, state)}

      _ ->
        case Enum.find(state.preflights, fn {_id, entry} -> entry.monitor_ref == ref end) do
          {preflight_id, entry} ->
            GenServer.reply(entry.from, {:error, {:preflight_crashed, Redactor.redact(reason)}})
            {:noreply, %{state | preflights: Map.delete(state.preflights, preflight_id)}}

          nil ->
            {:noreply, state}
        end
    end
  end

  def handle_info(_other, state), do: {:noreply, state}

  def terminate(_reason, state) do
    if active = state.active do
      if active.timeout_ref, do: Process.cancel_timer(active.timeout_ref)
      if active.cancel_ref, do: Process.cancel_timer(active.cancel_ref)
      Process.demonitor(active.monitor_ref, [:flush])

      try do
        _ = active.runner.cancel(active.execution_id, active.opts)
      rescue
        _ -> :ok
      end

      if is_pid(active.worker_pid) and Process.alive?(active.worker_pid) do
        Process.exit(active.worker_pid, :kill)
      end

      Execution.release_lock_hook(state.lock_hooks, active.execution_id)

      Execution.safe_reply(
        active.from,
        {:error, :sandbox_manager_terminated}
      )

      Enum.each(
        active.cancel_waiters,
        &Execution.safe_reply(&1, {:error, :sandbox_manager_terminated})
      )
    end

    Enum.each(state.preflights, fn {_id, entry} ->
      Process.demonitor(entry.monitor_ref, [:flush])

      if is_pid(entry.pid) and Process.alive?(entry.pid) do
        Process.exit(entry.pid, :kill)
      end

      Execution.safe_reply(entry.from, {:error, :sandbox_manager_terminated})
    end)

    Execution.fail_queued(state.queue, {:error, :sandbox_manager_terminated})
    :ok
  end

  # ---------------------------------------------------------------------------
  # Pre-Launch Policy & Capability Verification
  # ---------------------------------------------------------------------------

  defp preflight_and_build_spec(%RunSpec{} = spec, runner, opts) do
    pre_evaluated? =
      Keyword.get(opts, :policy_evaluated, false) == true or
        match?(%PolicyDecision{outcome: :automatic}, Keyword.get(opts, :policy_decision))

    cond do
      is_binary(spec.execution_id) and not LinuxBackend.valid_execution_id?(spec.execution_id) ->
        {:error, :invalid_execution_id}

      Keyword.has_key?(opts, :policy_context) ->
        req =
          spec
          |> Map.from_struct()
          |> Map.put_new(:runner_profile, spec.profile)

        evaluate_policy_for_launch(req, runner, opts, spec)

      not pre_evaluated? ->
        # Gate raw %RunSpec{} calls through Policy.evaluate/2 fail-closed unless
        # explicitly marked pre-evaluated by an upstream policy gate.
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
        with :ok <- validate_pre_evaluated_spec_mounts(spec, opts) do
          case Execution.safe_capabilities(runner, opts) do
            {:ok, %CapabilityReport{available?: true, status: status} = rep}
            when status in [:ok, :fake_runner] ->
              execution_id =
                spec.execution_id || Execution.generate_execution_id()

              {:ok,
               %{
                 spec
                 | execution_id: execution_id,
                   environment_digest: spec.environment_digest || rep.environment_digest
               }}

            {:ok, %CapabilityReport{reason: reason}} ->
              {:error, {:isolation_unavailable, reason || :linux_isolation_unavailable}}

            {:error, reason} ->
              {:error, {:isolation_unavailable, reason}}
          end
        end
    end
  end

  defp preflight_and_build_spec(request, runner, opts) when is_map(request) do
    evaluate_policy_for_launch(request, runner, opts, nil)
  end

  defp preflight_and_build_spec(_, _runner, _opts), do: {:error, :invalid_sandbox_request}

  defp validate_pre_evaluated_spec_mounts(%RunSpec{} = spec, opts) do
    mount_paths =
      ([spec.source_path, spec.deps_path] ++
         Enum.map(spec.fixtures || [], fn f ->
           if is_map(f), do: Map.get(f, :host_path) || Map.get(f, "host_path"), else: nil
         end))
      |> Enum.filter(&(is_binary(&1) and &1 != ""))

    Enum.reduce_while(mount_paths, :ok, fn path, :ok ->
      case Policy.validate_host_mount_path(path, opts) do
        {:ok, _} -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp evaluate_policy_for_launch(request, runner, opts, base_spec) do
    cap_report =
      case Execution.safe_capabilities(runner, opts) do
        {:ok, %CapabilityReport{} = rep} ->
          rep

        {:error, reason} ->
          %CapabilityReport{runner: runner, available?: false, status: :blocked, reason: reason}
      end

    policy_ctx =
      opts
      |> Keyword.get(:policy_context, %{})
      |> Execution.normalize_map()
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
        Execution.generate_execution_id()

    %RunSpec{
      execution_id: execution_id,
      run_id: base.run_id || Map.get(request, :run_id) || Map.get(request, "run_id"),
      task_id: base.task_id || Map.get(request, :task_id) || Map.get(request, "task_id"),
      attempt_id:
        base.attempt_id || Map.get(request, :attempt_id) || Map.get(request, "attempt_id"),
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
    case Execution.launch_active(spec, runner, opts, from, state) do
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
end
