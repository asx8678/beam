defmodule Beam.Runs.RunServer.Lifecycle do
  @moduledoc false
  alias Beam.Runs.RunServer.Admission
  alias Beam.Runs.RunServer.PlannerCredits
  alias Beam.Repo
  alias Beam.RunSupervisor
  alias Beam.Scheduler
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  alias Beam.Workers.Supervisor, as: WorkersSupervisor
  alias Beam.Workers.WorkerServer
  alias Beam.Workflow.RevisionEngine
  @terminal_statuses ["completed", "failed", "cancelled"]

  def start_link(run_id, opts \\ []) when is_binary(run_id) and is_list(opts) do
    gen_opts =
      if Keyword.get(opts, :register, true) and Process.whereis(Beam.RunRegistry) != nil do
        [name: via_tuple(run_id)]
      else
        []
      end

    GenServer.start_link(Beam.Runs.RunServer, {run_id, opts}, gen_opts)
  end

  def via_tuple(run_id) when is_binary(run_id) do
    {:via, Registry, {Beam.RunRegistry, {:run, run_id}}}
  end

  def whereis(run_id) when is_binary(run_id) do
    if Process.whereis(Beam.RunRegistry) != nil do
      case Registry.lookup(Beam.RunRegistry, {:run, run_id}) do
        [{pid, _}] -> pid
        [] -> nil
      end
    else
      nil
    end
  end

  def notify_recovery(run_id, opts \\ []) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> :ok
      pid -> GenServer.cast(pid, {:notify_recovery, opts})
    end
  end

  def kick(pid_or_run_id, opts \\ [])

  def kick(pid, opts) when is_pid(pid) do
    if Process.alive?(pid), do: GenServer.cast(pid, {:kick, opts})
    :ok
  end

  def kick(run_id, opts) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> :ok
      pid -> kick(pid, opts)
    end
  end

  def dispatch_claimed_attempt(%{task: task, attempt: attempt} = claimed) do
    case whereis(task.run_id) do
      pid when is_pid(pid) ->
        GenServer.cast(pid, {:dispatch_claimed, claimed})
        :ok

      nil ->
        if Process.whereis(RunSupervisor) != nil do
          case RunSupervisor.ensure_started(task.run_id) do
            {:ok, pid} ->
              GenServer.cast(pid, {:dispatch_claimed, claimed})
              :ok

            _ ->
              fallback_start_worker(attempt.id)
          end
        else
          fallback_start_worker(attempt.id)
        end
    end
  end

  defp fallback_start_worker(attempt_id) do
    if Process.whereis(WorkersSupervisor) != nil do
      WorkersSupervisor.start_worker(WorkersSupervisor, attempt_id)
    else
      :ok
    end
  end

  def run_planner_turn(pid_or_run_id, opts \\ [])

  def run_planner_turn(pid, opts) when is_pid(pid) do
    timeout = Keyword.get(opts, :timeout_ms, 60_000)
    GenServer.call(pid, {:run_planner_turn, opts}, timeout)
  end

  def run_planner_turn(run_id, opts) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> {:error, :run_server_not_running}
      pid -> run_planner_turn(pid, opts)
    end
  end

  def queue_correction(pid_or_run_id, correction, opts \\ [])

  def queue_correction(pid, correction, opts) when is_pid(pid) and is_map(correction) do
    GenServer.call(pid, {:queue_correction, correction, opts}, 15_000)
  end

  def queue_correction(run_id, correction, opts) when is_binary(run_id) and is_map(correction) do
    case whereis(run_id) do
      nil -> {:error, :run_server_not_running}
      pid -> queue_correction(pid, correction, opts)
    end
  end

  def pause(pid_or_run_id) do
    PlannerCredits.cast_if_alive(pid_or_run_id, :pause)
  end

  def resume(pid_or_run_id) do
    PlannerCredits.cast_if_alive(pid_or_run_id, :resume)
  end

  def cancel(pid_or_run_id) do
    PlannerCredits.cast_if_alive(pid_or_run_id, :cancel)
  end

  def cancel_and_wait(pid_or_run_id, timeout_ms \\ 5_000)

  def cancel_and_wait(pid, timeout_ms) when is_pid(pid) do
    if Process.alive?(pid) and pid != self() do
      try do
        GenServer.call(pid, :cancel_and_wait, timeout_ms)
      catch
        :exit, _ -> :ok
      end
    else
      :ok
    end
  end

  def cancel_and_wait(run_id, timeout_ms) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> :ok
      pid -> cancel_and_wait(pid, timeout_ms)
    end
  end

  def status(pid) when is_pid(pid) do
    if Process.alive?(pid) do
      {:ok, GenServer.call(pid, :status, 10_000)}
    else
      {:error, :run_server_not_running}
    end
  end

  def status(run_id) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> {:error, :run_server_not_running}
      pid -> status(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  def init({run_id, opts}) do
    Process.flag(:trap_exit, true)
    repo = Keyword.get(opts, :repo, Repo)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    if is_pid(dynamic_repo) do
      repo.put_dynamic_repo(dynamic_repo)
    end

    case repo.get(Run, run_id) do
      nil ->
        :ignore

      %Run{status: status} when status in @terminal_statuses ->
        PlannerCredits.release_active_run_slot_if_terminal!(repo, run_id)
        :ignore

      %Run{} = run ->
        state = %Beam.Runs.RunServer{
          run_id: run_id,
          repo: repo,
          dynamic_repo: dynamic_repo,
          scheduler_server: Keyword.get(opts, :scheduler_server, Scheduler),
          workers_supervisor: Keyword.get(opts, :workers_supervisor, WorkersSupervisor),
          admission_limit: Keyword.get(opts, :admission_limit),
          acp_opts: Keyword.get(opts, :acp_opts, []),
          planner_acp_opts: Keyword.get(opts, :planner_acp_opts),
          worker_opts: Keyword.get(opts, :worker_opts, []),
          boot_id: Keyword.get_lazy(opts, :boot_id, &Validations.uuid7/0),
          auto_plan: Keyword.get(opts, :auto_plan, true)
        }

        state = Admission.reload_and_remonitor_workers(state)

        if Keyword.get(opts, :auto_start_claims, true) and
             run.status in ["running", "planning"] and not run.pause_new_work do
          send(self(), {:kick_claims, []})
        end

        {:ok, state}
    end
  end

  def handle_call(:status, _from, state) do
    run = state.repo.get(Run, state.run_id)

    reply = %{
      run_id: state.run_id,
      run: run,
      auto_plan: state.auto_plan,
      planner_in_flight?: not is_nil(state.planner_task_ref),
      reviewer_in_flight?: not is_nil(state.reviewer_task_ref),
      active_worker_count: map_size(state.monitors),
      active_attempt_ids: Map.keys(state.attempt_monitors),
      pending_corrections: Enum.reverse(state.pending_corrections),
      pending_followups: Enum.reverse(state.pending_followups),
      haiku_max_failures: state.haiku_max_failures
    }

    {:reply, reply, state}
  end

  def handle_call({:run_planner_turn, opts}, from, state) do
    if is_nil(state.planner_task_ref) do
      next_state = Beam.Runs.RunServer.Orchestration.start_async_planner_turn(state, opts, [from])
      {:noreply, next_state}
    else
      next_state = %{state | queued_planner_calls: state.queued_planner_calls ++ [{from, opts}]}
      {:noreply, next_state}
    end
  end

  def handle_call({:queue_correction, correction, opts}, _from, state) do
    run = state.repo.get(Run, state.run_id)

    cond do
      is_nil(run) ->
        {:reply, {:error, :run_not_found}, state}

      run.status in @terminal_statuses ->
        {:reply, {:error, :run_already_terminal}, state}

      true ->
        expected_rev =
          Map.get(correction, :based_on_revision) ||
            Map.get(correction, "based_on_revision") ||
            run.current_plan_revision

        if expected_rev != run.current_plan_revision do
          {:reply,
           {:error,
            {:stale_plan_revision, %{expected: run.current_plan_revision, provided: expected_rev}}},
           state}
        else
          entry =
            correction
            |> Map.put(:based_on_revision, run.current_plan_revision)
            |> Map.put(:queued_at, Validations.utc_now_usec())

          if Keyword.get(opts, :apply_immediately, false) and
               PlannerCredits.has_proposal_payload?(correction) do
            case RevisionEngine.apply_proposal(
                   state.run_id,
                   Map.put(correction, "based_on_revision", run.current_plan_revision),
                   repo: state.repo,
                   dynamic_repo: state.dynamic_repo,
                   kind: "user_correction",
                   planner_model: "operator",
                   planner_effort: "default",
                   actor: Keyword.get(opts, :actor, "local_owner")
                 ) do
              {:ok, result} ->
                PlannerCredits.cancel_superseded_workers(result.cancelled_attempt_ids)

                next_state = %{state | initial_plan_failed?: false}
                next_state = Admission.drain_claims(next_state, [])
                send(self(), :advance_orchestration)
                {:reply, {:ok, %{applied: true, revision: result}}, next_state}

              {:error, err} ->
                {:reply, {:error, err}, state}
            end
          else
            next_state = %{
              state
              | pending_corrections: [entry | state.pending_corrections],
                initial_plan_failed?: false
            }

            send(self(), :advance_orchestration)

            {:reply,
             {:ok,
              %{queued: true, based_on_revision: run.current_plan_revision, correction: entry}},
             next_state}
          end
        end
    end
  end

  def handle_call(:cancel_and_wait, _from, state) do
    state = Beam.Runs.RunServer.Orchestration.stop_async_tasks(state)
    Admission.cancel_all_monitored_workers_and_wait(state, 1_500)

    PlannerCredits.release_active_run_slot_if_terminal!(
      state.repo,
      state.run_id
    )

    {:stop, :normal, :ok, state}
  end

  def handle_cast({:notify_recovery, opts}, state) do
    state = %{state | initial_plan_failed?: false}
    state = Admission.reload_and_remonitor_workers(state)
    state = Admission.drain_claims(state, opts)
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_cast({:kick, opts}, state) do
    state = %{state | initial_plan_failed?: false}
    state = Admission.drain_claims(state, opts)
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_cast({:dispatch_claimed, %{attempt: attempt}}, state) do
    state = Admission.spawn_and_monitor_worker(state, attempt.id)
    {:noreply, state}
  end

  def handle_cast(:pause, state) do
    {:noreply, state}
  end

  def handle_cast(:resume, state) do
    state = %{state | initial_plan_failed?: false}
    state = Admission.drain_claims(state, [])
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_cast(:cancel, state) do
    state = Beam.Runs.RunServer.Orchestration.stop_async_tasks(state)

    for {_attempt_id, %{pid: pid}} <- state.attempt_monitors do
      WorkerServer.cancel(pid)
    end

    PlannerCredits.release_active_run_slot_if_terminal!(
      state.repo,
      state.run_id
    )

    {:stop, :normal, state}
  end

  def handle_info({:kick_claims, opts}, state) do
    state = Admission.drain_claims(state, opts)
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info(:advance_orchestration, state) do
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info({:worker_finished, attempt_id, outcome}, state) do
    state = Admission.demonitor_attempt(state, attempt_id)
    state = Beam.Runs.RunServer.Orchestration.maybe_record_worker_followups(state, outcome)
    state = Admission.drain_claims(state, [])
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info({:planner_turn_result, ref, reply, meta}, %{planner_task_ref: ref} = state) do
    Process.demonitor(ref, [:flush])
    waiters = state.planner_waiters
    snapshot = state.planner_snapshot

    state = %{
      state
      | planner_task_ref: nil,
        planner_task_pid: nil,
        planner_waiters: [],
        planner_snapshot: nil
    }

    state =
      Admission.apply_planner_turn_state_update(state, reply, meta, snapshot)

    Enum.each(waiters, &GenServer.reply(&1, reply))

    state = Admission.drain_claims(state, [])
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info(
        {:fresh_review_result, ref, task_id, _outcome},
        %{reviewer_task_ref: ref} = state
      ) do
    Process.demonitor(ref, [:flush])

    state = %{
      state
      | reviewer_task_ref: nil,
        reviewer_task_pid: nil,
        reviewed_dispute_task_ids: MapSet.put(state.reviewed_dispute_task_ids, task_id)
    }

    state = Admission.drain_claims(state, [])
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{planner_task_ref: ref} = state) do
    waiters = state.planner_waiters

    state = %{
      state
      | planner_task_ref: nil,
        planner_task_pid: nil,
        planner_waiters: [],
        planner_snapshot: nil,
        initial_plan_failed?: true
    }

    Enum.each(waiters, &GenServer.reply(&1, {:error, {:planner_task_crashed, reason}}))
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{reviewer_task_ref: ref} = state) do
    state = %{state | reviewer_task_ref: nil, reviewer_task_pid: nil}
    Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case Map.pop(state.monitors, ref) do
      {nil, _} ->
        {:noreply, state}

      {%{attempt_id: attempt_id}, rest_monitors} ->
        state = %{
          state
          | monitors: rest_monitors,
            attempt_monitors: Map.delete(state.attempt_monitors, attempt_id)
        }

        Admission.handle_worker_down(state, attempt_id, reason)
        state = Admission.drain_claims(state, [])
        Beam.Runs.RunServer.Orchestration.advance_orchestration(state)
    end
  end

  def handle_info(_msg, state), do: {:noreply, state}

  def terminate(_reason, state) do
    _ = Beam.Runs.RunServer.Orchestration.stop_async_tasks(state)
    :ok
  end
end
