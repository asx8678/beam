defmodule Beam.Runs.RunServer.Orchestration do
  @moduledoc false
  alias Beam.Runs.RunServer.Admission
  alias Beam.Runs.RunServer.OpusPlanner
  alias Beam.Runs.RunServer.PlannerCredits
  import Ecto.Query
  alias Beam.Budget
  alias Beam.Runs
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  alias Beam.Workflow.FreshReviewer
  @terminal_statuses ["completed", "failed", "cancelled"]

  def advance_orchestration(state) do
    case state.repo.get(Run, state.run_id) do
      nil ->
        {:stop, :normal, state}

      %Run{status: status} when status in @terminal_statuses ->
        PlannerCredits.release_active_run_slot_if_terminal!(
          state.repo,
          state.run_id
        )

        {:stop, :normal, state}

      %Run{pause_new_work: true} ->
        {:noreply, state}

      %Run{status: "paused"} ->
        {:noreply, state}

      %Run{} = run ->
        cond do
          # An async planner or fresh-reviewer turn is already running
          not is_nil(state.planner_task_ref) or not is_nil(state.reviewer_task_ref) ->
            {:noreply, state}

          # Service queued explicit run_planner_turn/2 calls first
          state.queued_planner_calls != [] ->
            [{from, opts} | rest] = state.queued_planner_calls

            next_state =
              start_async_planner_turn(%{state | queued_planner_calls: rest}, opts, [from])

            {:noreply, next_state}

          # Manual stepping mode (opt-out for unit tests that drive planner manually)
          not state.auto_plan ->
            {:noreply, state}

          # Past deadline -> stop cleanly
          DateTime.compare(Validations.utc_now_usec(), run.deadline_at) != :lt ->
            _ =
              Runs.transition_orchestrator_status(run.id, "blocked",
                repo: state.repo,
                dynamic_repo: state.dynamic_repo,
                stop_server: false,
                reason: "Run execution deadline exceeded"
              )

            {:noreply, state}

          run.status not in ["running", "planning"] ->
            {:noreply, state}

          true ->
            advance_active_run(state, run)
        end
    end
  end

  defp advance_active_run(state, run) do
    tasks =
      Task
      |> where([t], t.run_id == ^run.id)
      |> order_by([t], asc: t.inserted_at)
      |> state.repo.all()

    in_progress_db_count =
      TaskAttempt
      |> where([a], a.run_id == ^run.id and a.outcome_status == "in_progress")
      |> state.repo.aggregate(:count, :id)

    workers_busy? = map_size(state.attempt_monitors) > 0 or in_progress_db_count > 0

    cond do
      # 1. Initial revision 0 planning with 0 tasks
      run.current_plan_revision == 0 and tasks == [] ->
        if state.initial_plan_failed? do
          {:noreply, state}
        else
          next_state = start_async_planner_turn(state, [phase: :planning], [])
          {:noreply, next_state}
        end

      # 2. Active workers still running -> wait for wave to settle
      workers_busy? ->
        {:noreply, state}

      # 3. Wave settled: check disputed findings requiring independent FreshReviewer
      disputed_task = find_unreviewed_disputed_task(tasks, state.reviewed_dispute_task_ids) ->
        next_state = start_async_fresh_review(state, run, disputed_task)
        {:noreply, next_state}

      # 4. Wave settled: trigger escalation / amendment turn for queued escalations, corrections, or follow-ups
      state.pending_escalations != [] ->
        [esc | rest] = state.pending_escalations

        esc_opts = [
          phase: if(esc[:purpose] == "final_review", do: :final_review, else: :planning),
          decision_id: esc[:decision_id],
          decision_question: esc[:question] || esc[:reason],
          hard_strategic_choice: esc[:purpose] != "final_review"
        ]

        next_state =
          start_async_planner_turn(%{state | pending_escalations: rest}, esc_opts, [])

        {:noreply, next_state}

      state.pending_corrections != [] or state.pending_followups != [] ->
        next_state = start_async_planner_turn(state, [phase: :amendment], [])
        {:noreply, next_state}

      # 5. Wave settled with no pending amendments/reviews -> evaluate run settlement
      true ->
        evaluate_settled_run(state, run, tasks)
    end
  end

  defp evaluate_settled_run(state, run, tasks) do
    active_tasks = Enum.reject(tasks, &(&1.status in ["superseded", "cancelled"]))

    pending_decisions =
      PendingDecision
      |> where([d], d.run_id == ^run.id and d.status == "pending")
      |> state.repo.all()

    has_in_flight? =
      Enum.any?(active_tasks, &(&1.status in ["claimed", "running", "awaiting_integration"]))

    has_ready? = Enum.any?(active_tasks, &(&1.status == "ready"))
    has_pending_dep? = Enum.any?(active_tasks, &(&1.status == "pending"))
    has_awaiting_approval? = Enum.any?(active_tasks, &(&1.status == "awaiting_approval"))
    has_blocked? = Enum.any?(active_tasks, &(&1.status == "blocked"))
    has_failed? = Enum.any?(active_tasks, &(&1.status == "failed"))

    has_review_or_publish_decision? =
      Enum.any?(
        pending_decisions,
        &(&1.decision_kind in ["human_critical_review", "git_publish_pr"])
      )

    cond do
      active_tasks == [] ->
        {:noreply, state}

      has_in_flight? or has_ready? ->
        {:noreply, state}

      has_awaiting_approval? or pending_decisions != [] ->
        if has_review_or_publish_decision? and not has_pending_dep? do
          _ =
            Runs.transition_orchestrator_status(run.id, "awaiting_review",
              repo: state.repo,
              dynamic_repo: state.dynamic_repo,
              stop_server: false
            )
        end

        {:noreply, state}

      has_blocked? ->
        _ =
          Runs.transition_orchestrator_status(run.id, "blocked",
            repo: state.repo,
            dynamic_repo: state.dynamic_repo,
            stop_server: false,
            reason:
              run.blocker_summary || "One or more tasks are blocked awaiting operator action"
          )

        {:noreply, state}

      has_pending_dep? ->
        # Remaining tasks are 'pending' on dependencies that can never satisfy (e.g. failed or accepted_unknown)
        if has_failed? do
          _ =
            Runs.transition_orchestrator_status(run.id, "failed",
              repo: state.repo,
              dynamic_repo: state.dynamic_repo,
              stop_server: false,
              reason: "Upstream dependency task failed"
            )

          {:stop, :normal, state}
        else
          _ =
            Runs.transition_orchestrator_status(run.id, "blocked",
              repo: state.repo,
              dynamic_repo: state.dynamic_repo,
              stop_server: false,
              reason: "Remaining dependent tasks cannot satisfy upstream prerequisites"
            )

          {:noreply, state}
        end

      Enum.all?(active_tasks, &(&1.status == "completed")) ->
        handle_all_tasks_completed(state, run)

      has_failed? ->
        _ =
          Runs.transition_orchestrator_status(run.id, "failed",
            repo: state.repo,
            dynamic_repo: state.dynamic_repo,
            stop_server: false,
            reason: "Run failed after task failure"
          )

        {:stop, :normal, state}

      true ->
        {:noreply, state}
    end
  end

  defp handle_all_tasks_completed(state, run) do
    {:ok, budget_summary} = Budget.summary(run.id, repo: state.repo)

    cond do
      run.opus_final_review_required and not budget_summary.final_review_satisfied? ->
        if budget_summary.opus_turns_remaining > 0 and not state.final_review_attempted? do
          next_state =
            start_async_planner_turn(
              %{state | final_review_attempted?: true},
              [phase: :final_review, decision_question: "Final Critical review for #{run.goal}"],
              []
            )

          {:noreply, next_state}
        else
          OpusPlanner.ensure_human_critical_review_decision!(state.repo, run)

          _ =
            Runs.transition_orchestrator_status(run.id, "awaiting_review",
              repo: state.repo,
              dynamic_repo: state.dynamic_repo,
              stop_server: false,
              reason: "Critical final review required before completion/publication"
            )

          {:noreply, state}
        end

      true ->
        _ =
          Runs.transition_orchestrator_status(run.id, "completed",
            repo: state.repo,
            dynamic_repo: state.dynamic_repo,
            stop_server: false
          )

        {:stop, :normal, state}
    end
  end

  defp find_unreviewed_disputed_task(tasks, reviewed_ids) do
    Enum.find(tasks, fn t ->
      t.status not in ["superseded", "cancelled"] and
        t.finding_status == "disputed" and
        not MapSet.member?(reviewed_ids, t.id)
    end)
  end

  def maybe_record_worker_followups(state, {:ok, %{proposed_followups: followups}})
      when is_list(followups) and followups != [] do
    valid =
      Enum.filter(followups, fn
        s when is_binary(s) -> String.trim(s) != ""
        m when is_map(m) -> map_size(m) > 0
        _ -> false
      end)

    if valid == [] do
      state
    else
      %{state | pending_followups: Enum.reverse(valid) ++ state.pending_followups}
    end
  end

  def maybe_record_worker_followups(state, _outcome), do: state

  # ---------------------------------------------------------------------------
  # Supervised Async Planner & FreshReviewer Spawning
  # ---------------------------------------------------------------------------

  def start_async_planner_turn(state, opts, waiters) do
    parent = self()

    snapshot = %{
      corrections: Enum.reverse(state.pending_corrections),
      correction_count: length(state.pending_corrections),
      followups: Enum.reverse(state.pending_followups),
      followup_count: length(state.pending_followups)
    }

    task_state = %{
      run_id: state.run_id,
      repo: state.repo,
      dynamic_repo: state.dynamic_repo,
      acp_opts: state.planner_acp_opts || state.acp_opts,
      haiku_max_failures: state.haiku_max_failures,
      pending_corrections: snapshot.corrections,
      pending_followups: snapshot.followups
    }

    {:ok, pid} =
      spawn_supervised_async(fn ->
        if is_pid(task_state.dynamic_repo) do
          task_state.repo.put_dynamic_repo(task_state.dynamic_repo)
        end

        {reply, meta} =
          try do
            Beam.Runs.RunServer.Planner.execute_planner_turn(task_state, opts)
          rescue
            e ->
              {{:error, {:planner_exception, Exception.message(e)}}, %{planner_model: nil}}
          end

        receive do
          {:planner_ref, ref} ->
            send(parent, {:planner_turn_result, ref, reply, meta})
        after
          5_000 -> :ok
        end
      end)

    ref = Process.monitor(pid)
    send(pid, {:planner_ref, ref})

    %{
      state
      | planner_task_ref: ref,
        planner_task_pid: pid,
        planner_waiters: waiters,
        planner_snapshot: snapshot
    }
  end

  defp start_async_fresh_review(state, run, task) do
    parent = self()
    repo = state.repo
    dynamic_repo = state.dynamic_repo
    acp_opts = state.planner_acp_opts || state.acp_opts

    {:ok, pid} =
      spawn_supervised_async(fn ->
        if is_pid(dynamic_repo) do
          repo.put_dynamic_repo(dynamic_repo)
        end

        outcome =
          try do
            evidence =
              EvidenceItem
              |> where([e], e.task_id == ^task.id and e.applicability_status == "valid")
              |> order_by([e], asc: e.created_at)
              |> repo.all()

            latest_attempt =
              TaskAttempt
              |> where([a], a.task_id == ^task.id)
              |> order_by([a], desc: a.attempt_number)
              |> limit(1)
              |> repo.one()

            FreshReviewer.review(
              %{
                run_id: run.id,
                task_id: task.id,
                attempt_id: latest_attempt && latest_attempt.id,
                claim: task.objective,
                evidence_items: evidence,
                reviewer_profile: "haiku_reviewer"
              },
              Keyword.merge(acp_opts, persist: true, repo: repo, dynamic_repo: dynamic_repo)
            )
          rescue
            e -> {:error, {:fresh_review_exception, Exception.message(e)}}
          end

        receive do
          {:reviewer_ref, ref} ->
            send(parent, {:fresh_review_result, ref, task.id, outcome})
        after
          5_000 -> :ok
        end
      end)

    ref = Process.monitor(pid)
    send(pid, {:reviewer_ref, ref})

    %{state | reviewer_task_ref: ref, reviewer_task_pid: pid}
  end

  defp spawn_supervised_async(fun) do
    if Process.whereis(Beam.AsyncTasks) != nil do
      Elixir.Task.Supervisor.start_child(Beam.AsyncTasks, fun)
    else
      Elixir.Task.start(fun)
    end
  end

  def stop_async_tasks(state) do
    Admission.stop_single_async(
      state.planner_task_pid,
      state.planner_task_ref
    )

    Admission.stop_single_async(
      state.reviewer_task_pid,
      state.reviewer_task_ref
    )

    Enum.each(state.planner_waiters, fn from ->
      GenServer.reply(from, {:error, :run_cancelled})
    end)

    Enum.each(state.queued_planner_calls, fn {from, _opts} ->
      GenServer.reply(from, {:error, :run_cancelled})
    end)

    %{
      state
      | planner_task_ref: nil,
        planner_task_pid: nil,
        planner_waiters: [],
        queued_planner_calls: [],
        planner_snapshot: nil,
        reviewer_task_ref: nil,
        reviewer_task_pid: nil
    }
  end
end
