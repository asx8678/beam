defmodule Beam.Runs.RunServer.Admission do
  @moduledoc false
  alias Beam.Runs.RunServer.PlannerCredits
  require Logger
  import Ecto.Query
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Scheduler
  alias Beam.Recovery.Reconciler
  alias Beam.Schemas.Run
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  alias Beam.Workers.Supervisor, as: WorkersSupervisor
  alias Beam.Workers.WorkerServer
  @terminal_statuses ["completed", "failed", "cancelled"]

  def stop_single_async(nil, _ref), do: :ok

  def stop_single_async(pid, ref) when is_pid(pid) do
    if Process.alive?(pid) do
      # Allow an in-flight async planner/reviewer task a brief graceful window to finish
      # its current SQLite query / ACP round-trip cleanly before force-terminating, so
      # stopping RunServer never kills a process mid-SQLite transaction or Sandbox checkout.
      waited_down? =
        if is_reference(ref) do
          receive do
            {:DOWN, ^ref, :process, ^pid, _} -> true
          after
            1_000 -> false
          end
        else
          false
        end

      if not waited_down? and Process.alive?(pid) do
        if Process.whereis(Beam.AsyncTasks) != nil do
          _ = Elixir.Task.Supervisor.terminate_child(Beam.AsyncTasks, pid)
        else
          Process.exit(pid, :shutdown)
        end

        if is_reference(ref) do
          receive do
            {:DOWN, ^ref, :process, ^pid, _} -> :ok
          after
            500 ->
              Process.demonitor(ref, [:flush])
          end
        end
      end
    else
      if is_reference(ref), do: Process.demonitor(ref, [:flush])
    end

    :ok
  end

  def cancel_all_monitored_workers_and_wait(state, timeout_ms) do
    refs =
      for {_attempt_id, %{pid: pid, ref: ref}} <- state.attempt_monitors do
        WorkerServer.cancel(pid)
        ref
      end

    deadline = System.monotonic_time(:millisecond) + timeout_ms
    wait_for_worker_downs(MapSet.new(refs), deadline)
  end

  defp wait_for_worker_downs(pending_refs, deadline) do
    if MapSet.size(pending_refs) == 0 do
      :ok
    else
      remaining = max(0, deadline - System.monotonic_time(:millisecond))

      if remaining == 0 do
        :ok
      else
        receive do
          {:DOWN, ref, :process, _pid, _reason} ->
            wait_for_worker_downs(MapSet.delete(pending_refs, ref), deadline)
        after
          remaining -> :ok
        end
      end
    end
  end

  def apply_planner_turn_state_update(
        state,
        {:ok, %{cancelled_attempt_ids: cancelled} = res},
        _meta,
        snapshot
      ) do
    PlannerCredits.cancel_superseded_workers(cancelled || [])

    # Preserve any NEW corrections/followups queued while this planner turn was in flight!
    remaining_corrections =
      drop_consumed_tail(state.pending_corrections, snapshot && snapshot.correction_count)

    remaining_followups =
      drop_consumed_tail(state.pending_followups, snapshot && snapshot.followup_count)

    new_escalations =
      (Map.get(res, :escalations) || [])
      |> Enum.filter(&(&1[:status] == :requested))

    %{
      state
      | pending_corrections: remaining_corrections,
        pending_followups: remaining_followups,
        pending_escalations: state.pending_escalations ++ new_escalations,
        haiku_max_failures: 0,
        initial_plan_failed?: false
    }
  end

  def apply_planner_turn_state_update(state, {:ok, _other}, _meta, snapshot) do
    remaining_corrections =
      drop_consumed_tail(state.pending_corrections, snapshot && snapshot.correction_count)

    remaining_followups =
      drop_consumed_tail(state.pending_followups, snapshot && snapshot.followup_count)

    %{
      state
      | pending_corrections: remaining_corrections,
        pending_followups: remaining_followups,
        haiku_max_failures: 0,
        initial_plan_failed?: false
    }
  end

  def apply_planner_turn_state_update(state, {:error, _err}, meta, _snapshot) do
    planner_model = meta[:planner_model]

    next_failures =
      if planner_model == "haiku_max",
        do: state.haiku_max_failures + 1,
        else: state.haiku_max_failures

    run = state.repo.get(Run, state.run_id)
    rev0_failed? = run != nil and run.current_plan_revision == 0

    %{
      state
      | haiku_max_failures: next_failures,
        initial_plan_failed?: state.initial_plan_failed? or rev0_failed?,
        # Clear pending_followups on error so a bad planner doesn't tight-loop forever
        pending_followups: []
    }
  end

  defp drop_consumed_tail(list, nil), do: list

  defp drop_consumed_tail(list, 0), do: list

  defp drop_consumed_tail(list, consumed_count)
       when is_integer(consumed_count) and consumed_count > 0 do
    keep = max(0, length(list) - consumed_count)
    Enum.take(list, keep)
  end

  # ---------------------------------------------------------------------------
  # Reload, Monitor & Crash Handling
  # ---------------------------------------------------------------------------

  def reload_and_remonitor_workers(state) do
    attempts =
      TaskAttempt
      |> where(
        [a],
        a.run_id == ^state.run_id and
          (a.outcome_status in ["in_progress", "needs_reconciliation"] or
             a.reconciliation_status == "pending")
      )
      |> state.repo.all()

    reconcile_opts =
      [repo: state.repo]
      |> PlannerCredits.maybe_put_kw(:dynamic_repo, state.dynamic_repo)

    Enum.reduce(attempts, state, fn attempt, acc ->
      cond do
        attempt.outcome_status == "needs_reconciliation" or
            attempt.reconciliation_status == "pending" ->
          _ = safe_reconcile_crashed_attempt(attempt.id, reconcile_opts)
          acc

        true ->
          case WorkerServer.whereis(attempt.id) do
            pid when is_pid(pid) ->
              if Map.has_key?(acc.attempt_monitors, attempt.id) do
                acc
              else
                ref = Process.monitor(pid)
                info = %{attempt_id: attempt.id, task_id: attempt.task_id, pid: pid, ref: ref}

                %{
                  acc
                  | monitors: Map.put(acc.monitors, ref, info),
                    attempt_monitors: Map.put(acc.attempt_monitors, attempt.id, info)
                }
              end

            nil ->
              handle_worker_down(acc, attempt.id, :reconciled_orphan)
              acc
          end
      end
    end)
  end

  def handle_worker_down(state, attempt_id, reason) do
    repo = state.repo

    reconcile_opts =
      [repo: repo]
      |> PlannerCredits.maybe_put_kw(:dynamic_repo, state.dynamic_repo)

    case repo.get(TaskAttempt, attempt_id) do
      %TaskAttempt{outcome_status: "in_progress"} = attempt when reason != :normal ->
        now_utc = Validations.utc_now_usec()
        now_iso = Validations.iso8601_usec(now_utc)
        proc_status = if reason == :reconciled_orphan, do: "reconciled_orphan", else: "crashed"
        reconcile_status = if is_binary(attempt.worktree_path), do: "pending", else: "none"

        case repo.transaction(
               fn ->
                 repo.query!(
                   """
                   UPDATE task_attempts
                   SET process_status = ?1,
                       outcome_status = 'needs_reconciliation',
                       reconciliation_status = ?2,
                       error_code = 'worker_crashed',
                       error_summary = ?3,
                       finished_at = ?4
                   WHERE id = ?5 AND outcome_status = 'in_progress'
                   """,
                   [
                     proc_status,
                     reconcile_status,
                     Redactor.redact(inspect(reason)),
                     now_iso,
                     attempt.id
                   ]
                 )

                 Events.append_event!(
                   state.run_id,
                   %{
                     event_type: "worker_crashed",
                     entity_type: "task_attempt",
                     entity_id: attempt.id,
                     actor: "run_server",
                     occurred_at: now_utc,
                     payload: %{
                       attempt_id: attempt.id,
                       task_id: attempt.task_id,
                       reason: Redactor.redact(inspect(reason)),
                       has_worktree: is_binary(attempt.worktree_path)
                     }
                   },
                   repo: repo
                 )
               end,
               mode: :immediate
             ) do
          {:ok, ev} -> Events.broadcast_after_commit(ev)
          _ -> :ok
        end

        _ = safe_reconcile_crashed_attempt(attempt.id, reconcile_opts)
        :ok

      %TaskAttempt{outcome_status: "needs_reconciliation"} = attempt ->
        _ = safe_reconcile_crashed_attempt(attempt.id, reconcile_opts)
        :ok

      %TaskAttempt{reconciliation_status: "pending"} = attempt ->
        _ = safe_reconcile_crashed_attempt(attempt.id, reconcile_opts)
        :ok

      _ ->
        :ok
    end
  end

  defp safe_reconcile_crashed_attempt(attempt_id, opts) do
    if Code.ensure_loaded?(Reconciler) and
         function_exported?(Reconciler, :reconcile_crashed_attempt, 2) do
      case Reconciler.reconcile_crashed_attempt(attempt_id, opts) do
        {:ok, _} = ok ->
          ok

        {:error, reason} = err ->
          Logger.warning(
            "RunServer failed to reconcile attempt #{attempt_id}: #{inspect(reason)}"
          )

          err
      end
    else
      :ok
    end
  rescue
    e ->
      Logger.warning(
        "RunServer reconciliation exception for attempt #{attempt_id}: #{Exception.message(e)}"
      )

      {:error, e}
  end

  # ---------------------------------------------------------------------------
  # Atomic Claim & Ephemeral Worker Spawning
  # ---------------------------------------------------------------------------

  def drain_claims(state, opts) do
    case state.repo.get(Run, state.run_id) do
      %Run{status: status, pause_new_work: false} when status in ["running", "planning"] ->
        limit = resolve_admission_limit(state, opts)
        do_drain_claims(state, limit, opts, 0)

      %Run{status: status} when status in @terminal_statuses ->
        PlannerCredits.release_active_run_slot_if_terminal!(
          state.repo,
          state.run_id
        )

        state

      _ ->
        state
    end
  end

  defp do_drain_claims(state, limit, _opts, spawned) when spawned >= limit, do: state

  defp do_drain_claims(state, limit, opts, spawned) do
    claim_opts =
      [
        admission_limit: limit,
        worker_node: "#{node()}:#{state.boot_id}",
        repo: state.repo
      ]
      |> PlannerCredits.maybe_put_kw(:dynamic_repo, state.dynamic_repo)
      |> PlannerCredits.maybe_put_kw(
        :reserved_verify_slots,
        Keyword.get(opts, :reserved_verify_slots)
      )

    case Scheduler.claim_next_task(state.run_id, claim_opts) do
      {:ok, %{attempt: attempt}} ->
        next_state = spawn_and_monitor_worker(state, attempt.id)
        do_drain_claims(next_state, limit, opts, spawned + 1)

      _ ->
        state
    end
  end

  def spawn_and_monitor_worker(state, attempt_id) do
    if Map.has_key?(state.attempt_monitors, attempt_id) do
      state
    else
      worker_opts =
        state.worker_opts
        |> Keyword.put_new(:repo, state.repo)
        |> Keyword.put_new(:scheduler_server, state.scheduler_server)
        |> Keyword.put_new(:acp_opts, state.acp_opts)
        |> Keyword.put(:notify_pid, self())
        |> PlannerCredits.maybe_put_kw(:dynamic_repo, state.dynamic_repo)

      start_res =
        if PlannerCredits.server_alive?(state.workers_supervisor) do
          WorkersSupervisor.start_worker(state.workers_supervisor, attempt_id, worker_opts)
        else
          WorkerServer.start_link(attempt_id, worker_opts)
        end

      case start_res do
        {:ok, pid} ->
          ref = Process.monitor(pid)
          info = %{attempt_id: attempt_id, pid: pid, ref: ref}

          %{
            state
            | monitors: Map.put(state.monitors, ref, info),
              attempt_monitors: Map.put(state.attempt_monitors, attempt_id, info)
          }

        {:error, {:already_started, pid}} ->
          ref = Process.monitor(pid)
          info = %{attempt_id: attempt_id, pid: pid, ref: ref}

          %{
            state
            | monitors: Map.put(state.monitors, ref, info),
              attempt_monitors: Map.put(state.attempt_monitors, attempt_id, info)
          }

        {:error, reason} ->
          # Never orphan a committed claimed attempt on transient start_worker error!
          Logger.warning(
            "RunServer failed to start WorkerServer for attempt #{attempt_id}: #{inspect(reason)}"
          )

          handle_worker_down(state, attempt_id, {:worker_start_failed, reason})
          state
      end
    end
  end

  def demonitor_attempt(state, attempt_id) do
    case Map.pop(state.attempt_monitors, attempt_id) do
      {nil, _} ->
        state

      {%{ref: ref}, rest_attempts} ->
        Process.demonitor(ref, [:flush])
        %{state | monitors: Map.delete(state.monitors, ref), attempt_monitors: rest_attempts}
    end
  end

  defp resolve_admission_limit(state, opts) do
    cond do
      is_integer(Keyword.get(opts, :admission_limit)) ->
        Keyword.get(opts, :admission_limit)

      is_integer(state.admission_limit) ->
        state.admission_limit

      PlannerCredits.server_alive?(state.scheduler_server) ->
        try do
          Scheduler.status(state.scheduler_server).admission_limit
        catch
          _, _ -> 2
        end

      true ->
        2
    end
  end
end
