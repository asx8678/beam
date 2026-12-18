defmodule Beam.Workers.WorkerServer.Lifecycle do
  @moduledoc false
  alias Beam.Workers.WorkerServer.Attempts
  alias Beam.Workers.WorkerServer.Notifications
  alias Beam.Workers.WorkerServer.TaskExecution
  require Logger

  alias Beam.Budget
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Scheduler
  alias Beam.ACP.Client
  alias Beam.Auth.LocalSession
  alias Beam.Git.Mirror
  alias Beam.Recovery.Reconciler
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def start_link(attempt_id, opts \\ []) when is_binary(attempt_id) and is_list(opts) do
    gen_opts =
      if Keyword.get(opts, :register, true) and Process.whereis(Beam.RunRegistry) != nil do
        [name: via_tuple(attempt_id)]
      else
        []
      end

    GenServer.start_link(Beam.Workers.WorkerServer, {attempt_id, opts}, gen_opts)
  end

  def via_tuple(attempt_id) when is_binary(attempt_id) do
    {:via, Registry, {Beam.RunRegistry, {:worker, attempt_id}}}
  end

  def whereis(attempt_id) when is_binary(attempt_id) do
    if Process.whereis(Beam.RunRegistry) != nil do
      case Registry.lookup(Beam.RunRegistry, {:worker, attempt_id}) do
        [{pid, _}] -> pid
        [] -> nil
      end
    else
      nil
    end
  end

  def cancel(pid) when is_pid(pid) do
    if Process.alive?(pid) do
      GenServer.cast(pid, :cancel)
    end

    :ok
  end

  def cancel(attempt_id) when is_binary(attempt_id) do
    case whereis(attempt_id) do
      nil -> :ok
      pid -> cancel(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks (Non-Blocking Owner of Linked Execution Child)
  # ---------------------------------------------------------------------------

  def init({attempt_id, opts}) do
    Process.flag(:trap_exit, true)
    repo = Keyword.get(opts, :repo, Repo)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    if is_pid(dynamic_repo) do
      repo.put_dynamic_repo(dynamic_repo)
    end

    state = %Beam.Workers.WorkerServer{
      attempt_id: attempt_id,
      repo: repo,
      dynamic_repo: dynamic_repo,
      scheduler_server: Keyword.get(opts, :scheduler_server, Scheduler),
      notify_pid: Keyword.get(opts, :notify_pid),
      acp_opts: Keyword.get(opts, :acp_opts, []),
      integrator_opts: Keyword.get(opts, :integrator_opts, []),
      runner_opts: Keyword.get(opts, :runner_opts, []),
      publish_opts: Keyword.get(opts, :publish_opts, []),
      state_dir: Keyword.get(opts, :state_dir, LocalSession.state_dir()),
      edit_hook: Keyword.get(opts, :edit_hook),
      budget_reservation_id: Keyword.get(opts, :budget_reservation_id)
    }

    send(self(), :execute)
    {:ok, state}
  end

  def handle_cast(:cancel, state) do
    state = %{state | cancelled?: true}
    abort_active_acp(state)

    if is_pid(state.exec_pid) and Process.alive?(state.exec_pid) do
      # Allow the child process to unwind cleanly on {:error, :cancelled} / :session_stopped
      # (avoiding interrupting an active SQLite transaction or Ecto Sandbox checkout) before
      # falling back to a bounded force-exit if the child is blocked on a non-ACP call.
      timer = state.force_kill_timer || Process.send_after(self(), :force_kill_exec, 400)
      {:noreply, %{state | force_kill_timer: timer}}
    else
      cancel_force_kill_timer(state.force_kill_timer)
      finalize_cancelled_attempt(state)

      state =
        Notifications.notify_completion_once(
          %{state | force_kill_timer: nil},
          {:ok, :cancelled}
        )

      {:stop, :normal, state}
    end
  end

  def handle_info(:force_kill_exec, state) do
    state = %{state | force_kill_timer: nil}

    if state.cancelled? and is_pid(state.exec_pid) and Process.alive?(state.exec_pid) do
      abort_active_acp(state)
      Process.exit(state.exec_pid, :cancelled)
    end

    {:noreply, state}
  end

  def handle_info(:execute, %{cancelled?: true} = state) do
    finalize_cancelled_attempt(state)

    state =
      Notifications.notify_completion_once(state, {:ok, :cancelled})

    {:stop, :normal, state}
  end

  def handle_info(:execute, state) do
    worker_pid = self()

    exec_pid =
      spawn_link(fn ->
        if is_pid(state.dynamic_repo) do
          state.repo.put_dynamic_repo(state.dynamic_repo)
        end

        outcome = run_attempt(worker_pid, state)
        send(worker_pid, {:exec_done, self(), outcome})
      end)

    {:noreply, %{state | exec_pid: exec_pid}}
  end

  def handle_info({:worker_progress, updates}, state) when is_map(updates) do
    state = struct(state, updates)

    if state.cancelled? do
      abort_active_acp(state)
    end

    {:noreply, state}
  end

  def handle_info({:exec_done, pid, outcome}, %{exec_pid: pid} = state) do
    cancel_force_kill_timer(state.force_kill_timer)
    state = %{state | exec_pid: nil, force_kill_timer: nil}

    final_outcome =
      if state.cancelled? do
        finalize_cancelled_attempt(state)
        {:ok, :cancelled}
      else
        maybe_auto_reconcile_attempt(state, outcome)
        outcome
      end

    state = Notifications.notify_completion_once(state, final_outcome)
    {:stop, :normal, state}
  end

  def handle_info({:EXIT, pid, :normal}, %{exec_pid: pid} = state) do
    cancel_force_kill_timer(state.force_kill_timer)
    {:noreply, %{state | exec_pid: nil, force_kill_timer: nil}}
  end

  def handle_info({:EXIT, pid, reason}, %{exec_pid: pid} = state) do
    cancel_force_kill_timer(state.force_kill_timer)
    state = %{state | exec_pid: nil, force_kill_timer: nil}
    abort_active_acp(state)
    cleanup_isolated_workdir(state)

    if state.cancelled? do
      finalize_cancelled_attempt(state)

      state =
        Notifications.notify_completion_once(state, {:ok, :cancelled})

      {:stop, :normal, state}
    else
      ensure_crashed_attempt_reconciled!(state, reason)

      state =
        Notifications.notify_completion_once(
          state,
          {:error, {:worker_child_exited, reason}}
        )

      {:stop, :normal, state}
    end
  end

  def handle_info({:EXIT, _other_pid, _reason}, state), do: {:noreply, state}

  def handle_info(_msg, state), do: {:noreply, state}

  def terminate(_reason, state) do
    cancel_force_kill_timer(state.force_kill_timer)
    abort_active_acp(state)

    if is_pid(state.exec_pid) and Process.alive?(state.exec_pid) do
      Process.exit(state.exec_pid, :kill)
    end

    cleanup_isolated_workdir(state)
    :ok
  end

  defp cancel_force_kill_timer(ref) when is_reference(ref) do
    _ = Process.cancel_timer(ref)
    :ok
  end

  defp cancel_force_kill_timer(_), do: :ok

  defp abort_active_acp(state) do
    if is_pid(state.acp_pid) and Process.alive?(state.acp_pid) do
      if is_binary(state.current_turn_id) do
        _ =
          safe_acp_call(fn ->
            Client.cancel_turn(state.acp_pid, state.current_turn_id, state.acp_opts)
          end)
      end

      _ = safe_acp_call(fn -> Client.stop_session(state.acp_pid, :cancelled, state.acp_opts) end)
    end

    :ok
  end

  def safe_acp_call(fun) do
    fun.()
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  defp cleanup_isolated_workdir(%{isolated_workdir: path}) when is_binary(path) and path != "" do
    _ = Mirror.cleanup_readonly_snapshot(path)
    :ok
  rescue
    _ -> :ok
  end

  defp cleanup_isolated_workdir(_), do: :ok

  def report_progress(worker_pid, updates) when is_pid(worker_pid) and is_map(updates) do
    send(worker_pid, {:worker_progress, updates})
    :ok
  end

  defp finalize_cancelled_attempt(state) do
    cleanup_isolated_workdir(state)
    repo = state.repo

    case TaskExecution.load_context(repo, state.attempt_id) do
      {:ok, %{attempt: attempt, task: task, run: run}} ->
        if attempt.outcome_status in ["in_progress", "needs_reconciliation"] do
          Attempts.mark_attempt_cancelled!(repo, run.id, attempt, task)
        else
          _ = Budget.release_attempt_estimate_holds(repo, run.id, attempt.id)
        end

        if is_binary(attempt.worktree_path) or is_binary(state.worktree_path) or
             task.kind in ["reproduce", "verify", "publish"] do
          _ = safe_reconcile_crashed_attempt(repo, state.dynamic_repo, attempt.id)
        end

      _ ->
        :ok
    end
  rescue
    _ -> :ok
  end

  defp maybe_auto_reconcile_attempt(_state, {:ok, {:approval_needed, _}}), do: :ok

  defp maybe_auto_reconcile_attempt(_state, {:ok, {:effort_mismatch_blocked, _}}), do: :ok

  defp maybe_auto_reconcile_attempt(_state, {:ok, :late_ignored}), do: :ok

  defp maybe_auto_reconcile_attempt(state, _outcome) do
    case state.repo.get(TaskAttempt, state.attempt_id) do
      %TaskAttempt{outcome_status: status} = att
      when status in ["in_progress", "needs_reconciliation"] ->
        _ = safe_reconcile_crashed_attempt(state.repo, state.dynamic_repo, att.id)
        :ok

      %TaskAttempt{reconciliation_status: "pending"} = att ->
        _ = safe_reconcile_crashed_attempt(state.repo, state.dynamic_repo, att.id)
        :ok

      _ ->
        :ok
    end
  rescue
    _ -> :ok
  end

  defp ensure_crashed_attempt_reconciled!(state, reason) do
    repo = state.repo

    case repo.get(TaskAttempt, state.attempt_id) do
      %TaskAttempt{outcome_status: "in_progress"} = att ->
        now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

        _ =
          repo.transaction(
            fn ->
              repo.query!(
                """
                UPDATE task_attempts
                SET process_status = 'crashed',
                    outcome_status = 'needs_reconciliation',
                    reconciliation_status = 'pending',
                    error_code = 'worker_crashed',
                    error_summary = ?1,
                    finished_at = COALESCE(finished_at, ?2)
                WHERE id = ?3 AND outcome_status = 'in_progress'
                """,
                [Redactor.redact(inspect(reason)), now_iso, att.id]
              )
            end,
            mode: :immediate
          )

        _ = safe_reconcile_crashed_attempt(repo, state.dynamic_repo, att.id)
        :ok

      %TaskAttempt{outcome_status: "needs_reconciliation"} = att ->
        _ = safe_reconcile_crashed_attempt(repo, state.dynamic_repo, att.id)
        :ok

      %TaskAttempt{reconciliation_status: "pending"} = att ->
        _ = safe_reconcile_crashed_attempt(repo, state.dynamic_repo, att.id)
        :ok

      _ ->
        :ok
    end
  rescue
    _ -> :ok
  end

  def safe_reconcile_crashed_attempt(repo, dynamic_repo, attempt_id) do
    opts =
      [repo: repo]
      |> Notifications.maybe_put_kw(:dynamic_repo, dynamic_repo)

    if Code.ensure_loaded?(Reconciler) and
         function_exported?(Reconciler, :reconcile_crashed_attempt, 2) do
      Reconciler.reconcile_crashed_attempt(attempt_id, opts)
    else
      :ok
    end
  rescue
    e ->
      Logger.warning(
        "WorkerServer auto-reconciliation failed for #{attempt_id}: #{Exception.message(e)}"
      )

      {:error, e}
  end

  # ---------------------------------------------------------------------------
  # Attempt Execution Dispatcher (Runs inside linked child process)
  # ---------------------------------------------------------------------------

  defp run_attempt(worker_pid, state) do
    repo = state.repo

    case TaskExecution.load_context(repo, state.attempt_id) do
      {:error, reason} ->
        {:error, reason}

      {:ok, %{attempt: attempt, task: task, run: run, project: project}} ->
        report_progress(worker_pid, %{run_id: run.id, task_id: task.id})

        if attempt.outcome_status != "in_progress" or not is_nil(attempt.superseded_at) or
             task.active_attempt_id != attempt.id do
          Attempts.mark_late_ignored!(repo, attempt, task)
          {:ok, :late_ignored}
        else
          Attempts.mark_attempt_running!(
            repo,
            attempt,
            task,
            worker_pid
          )

          case task.kind do
            "investigate" ->
              execute_investigate(worker_pid, state, attempt, task, run, project)

            "reproduce" ->
              TaskExecution.execute_reproduce(state, attempt, task)

            "edit" ->
              Beam.Workers.WorkerServer.Execution.execute_edit(
                worker_pid,
                state,
                attempt,
                task,
                run,
                project
              )

            "verify" ->
              TaskExecution.execute_verify(state, attempt, task)

            "publish" ->
              TaskExecution.execute_publish(state, attempt, task, run)

            other ->
              Attempts.release_attempt_estimate!(repo, run.id, attempt)

              Attempts.fail_attempt!(
                repo,
                attempt,
                task,
                "unsupported_task_kind",
                "Unsupported kind #{inspect(other)}"
              )

              {:error, {:unsupported_task_kind, other}}
          end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # 1. Investigate (Read-Only Isolated Dir — ZERO Git Worktree!)
  # ---------------------------------------------------------------------------

  defp execute_investigate(worker_pid, state, attempt, task, run, project) do
    repo = state.repo

    with :ok <- TaskExecution.assert_investigate_readonly(task),
         :ok <-
           Beam.Workers.WorkerServer.Execution.guard_non_opus_or_verified_reservation(
             repo,
             run.id,
             task,
             state.budget_reservation_id
           ),
         {:ok, workdir} <-
           TaskExecution.prepare_isolated_readonly_workdir(
             state,
             attempt,
             task,
             project
           ) do
      report_progress(worker_pid, %{isolated_workdir: workdir})
      Attempts.update_attempt_workdir!(repo, attempt.id, workdir)

      try do
        Beam.Workers.WorkerServer.Execution.run_investigate_acp(
          worker_pid,
          state,
          attempt,
          task,
          run,
          workdir
        )
      after
        _ = Mirror.cleanup_readonly_snapshot(workdir)
        report_progress(worker_pid, %{isolated_workdir: nil})
      end
    else
      {:error, :unbudgeted_opus_forbidden} ->
        Attempts.release_attempt_estimate!(repo, run.id, attempt)

        Attempts.fail_attempt!(
          repo,
          attempt,
          task,
          "unbudgeted_opus_forbidden",
          "Refused Opus 5.5 dispatch in WorkerServer without a verified Budget reservation"
        )

        {:error, :unbudgeted_opus_forbidden}

      {:error, reason} ->
        Attempts.release_attempt_estimate!(repo, run.id, attempt)

        Attempts.fail_attempt!(
          repo,
          attempt,
          task,
          "workdir_setup_failed",
          inspect(reason)
        )

        {:error, reason}
    end
  end
end
