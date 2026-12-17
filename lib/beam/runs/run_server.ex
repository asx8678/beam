defmodule Beam.Runs.RunServer do
  @moduledoc """
  Per-run OTP coordinator (`GenServer`, `restart: :transient`, registered in
  `Beam.RunRegistry` under `{:run, run_id}`).

  Architecture guarantees (`IMPLEMENTATION_PLAN.md` §2.2):
  - SQLite — never GenServer memory — is the sole source of truth. On start or
    restart, `RunServer` reloads the run from SQLite, re-monitors any live
    `{:worker, attempt_id}` processes, and triggers crash reconciliation for
    any orphaned attempts whose worker PID is dead.
  - Monitors every spawned `Beam.Workers.WorkerServer` (`Process.monitor/1`).
    Abnormal `:DOWN` transitions the attempt to `crashed` /
    `needs_reconciliation` and delegates cleanup to
    `Beam.Recovery.Reconciler.reconcile_crashed_attempt/2`.
  - Drives atomic task claims via `Beam.Scheduler.claim_next_task/2` and
    coordinates planner turn boundaries (initial assessment -> Haiku / Haiku Max
    -> optional Opus escalation via `BriefBuilder` & `Budget`).
  - Atomically releases `'active_run_slot'` on terminal run transitions
    (`completed | failed | cancelled`).
  """

  use GenServer, restart: :transient

  import Ecto.Query

  alias Beam.{Budget, Events, Redactor, Repo, Scheduler}
  alias Beam.ACP.{BriefBuilder, Client}
  alias Beam.ACP.Client.{Mismatch, PromptRequest, PromptResult, SessionSpec}
  alias Beam.Recovery.Reconciler
  alias Beam.Routing.{Policy, RiskEngine}
  alias Beam.Schemas.{EvidenceItem, Project, Run, Task, TaskAttempt, Validations}
  alias Beam.Workers.Supervisor, as: WorkersSupervisor
  alias Beam.Workers.WorkerServer
  alias Beam.Workflow.RevisionEngine

  @terminal_statuses ["completed", "failed", "cancelled"]

  defstruct [
    :run_id,
    :repo,
    :dynamic_repo,
    :scheduler_server,
    :workers_supervisor,
    :admission_limit,
    :acp_opts,
    :worker_opts,
    :boot_id,
    monitors: %{},
    attempt_monitors: %{},
    pending_corrections: [],
    haiku_max_failures: 0
  ]

  # ---------------------------------------------------------------------------
  # Public Client API
  # ---------------------------------------------------------------------------

  @spec start_link(String.t(), keyword()) :: GenServer.on_start()
  def start_link(run_id, opts \\ []) when is_binary(run_id) and is_list(opts) do
    gen_opts =
      if Keyword.get(opts, :register, true) and Process.whereis(Beam.RunRegistry) != nil do
        [name: via_tuple(run_id)]
      else
        []
      end

    GenServer.start_link(__MODULE__, {run_id, opts}, gen_opts)
  end

  @doc "Registry `via` tuple for `{:run, run_id}`."
  @spec via_tuple(String.t()) :: {:via, Registry, {module(), {:run, String.t()}}}
  def via_tuple(run_id) when is_binary(run_id) do
    {:via, Registry, {Beam.RunRegistry, {:run, run_id}}}
  end

  @doc "Returns the PID of the running `RunServer` for `run_id`, or `nil`."
  @spec whereis(String.t()) :: pid() | nil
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

  @doc """
  Safe cross-worker notification called by `Beam.RecoveryBoot` or
  `Beam.Recovery.Reconciler` after reconciling orphaned attempts/actions.
  Reloads authoritative SQLite state, re-monitors live workers, and kicks claims.
  """
  @spec notify_recovery(String.t(), keyword()) :: :ok
  def notify_recovery(run_id, opts \\ []) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> :ok
      pid -> GenServer.cast(pid, {:notify_recovery, opts})
    end
  end

  @doc """
  Requests an immediate atomic claim & worker-dispatch pass for `run_id`.
  """
  @spec kick(String.t() | pid(), keyword()) :: :ok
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

  @doc """
  Hook invoked by `Beam.Scheduler` when a background claim succeeds,
  handing the claimed attempt off to the run's `RunServer` (or directly to
  `Workers.Supervisor` if `RunServer` is not started).
  """
  @spec dispatch_claimed_attempt(map()) :: {:ok, pid()} | {:error, term()} | :ok
  def dispatch_claimed_attempt(%{task: task, attempt: attempt} = claimed) do
    case whereis(task.run_id) do
      pid when is_pid(pid) ->
        GenServer.cast(pid, {:dispatch_claimed, claimed})
        :ok

      nil ->
        if Process.whereis(WorkersSupervisor) != nil do
          WorkersSupervisor.start_worker(WorkersSupervisor, attempt.id)
        else
          :ok
        end
    end
  end

  @doc """
  Executes one planner boundary turn for `run_id` (risk reassessment -> planner
  routing -> ACP session with pre-dispatch capability/effort verification ->
  atomic `RevisionEngine.apply_proposal/3` -> worker claim kick).
  """
  @spec run_planner_turn(String.t() | pid(), keyword()) :: {:ok, map()} | {:error, term()}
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

  @doc """
  Queues an operator correction bound to the run's `current_plan_revision`
  for application at the next planner turn boundary (or immediately when
  `apply_immediately: true`).
  """
  @spec queue_correction(String.t() | pid(), map(), keyword()) :: {:ok, map()} | {:error, term()}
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

  @doc "Pauses new work on the run server (in-flight workers finish cleanly)."
  @spec pause(String.t() | pid()) :: :ok
  def pause(pid_or_run_id) do
    cast_if_alive(pid_or_run_id, :pause)
  end

  @doc "Resumes new claims on the run server."
  @spec resume(String.t() | pid()) :: :ok
  def resume(pid_or_run_id) do
    cast_if_alive(pid_or_run_id, :resume)
  end

  @doc "Cancels active workers on the run server and stops it cleanly."
  @spec cancel(String.t() | pid()) :: :ok
  def cancel(pid_or_run_id) do
    cast_if_alive(pid_or_run_id, :cancel)
  end

  @doc "Returns live `RunServer` status and monitored worker telemetry."
  @spec status(String.t() | pid()) :: {:ok, map()} | {:error, :run_server_not_running}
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

  @impl true
  def init({run_id, opts}) do
    repo = Keyword.get(opts, :repo, Repo)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    if is_pid(dynamic_repo) do
      repo.put_dynamic_repo(dynamic_repo)
    end

    case repo.get(Run, run_id) do
      nil ->
        :ignore

      %Run{} = run ->
        state = %__MODULE__{
          run_id: run_id,
          repo: repo,
          dynamic_repo: dynamic_repo,
          scheduler_server: Keyword.get(opts, :scheduler_server, Scheduler),
          workers_supervisor: Keyword.get(opts, :workers_supervisor, WorkersSupervisor),
          admission_limit: Keyword.get(opts, :admission_limit),
          acp_opts: Keyword.get(opts, :acp_opts, []),
          worker_opts: Keyword.get(opts, :worker_opts, []),
          boot_id: Keyword.get_lazy(opts, :boot_id, &Validations.uuid7/0)
        }

        state = reload_and_remonitor_workers(state)

        if Keyword.get(opts, :auto_start_claims, true) and
             run.status in ["running", "planning"] and not run.pause_new_work do
          send(self(), {:kick_claims, []})
        end

        {:ok, state}
    end
  end

  @impl true
  def handle_call(:status, _from, state) do
    run = state.repo.get(Run, state.run_id)

    reply = %{
      run_id: state.run_id,
      run: run,
      active_worker_count: map_size(state.monitors),
      active_attempt_ids: Map.keys(state.attempt_monitors),
      pending_corrections: Enum.reverse(state.pending_corrections),
      haiku_max_failures: state.haiku_max_failures
    }

    {:reply, reply, state}
  end

  def handle_call({:run_planner_turn, opts}, _from, state) do
    {reply, next_state} = execute_planner_turn(state, opts)
    {:reply, reply, next_state}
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
            {:stale_plan_revision,
             %{expected: run.current_plan_revision, provided: expected_rev}}}, state}
        else
          entry =
            correction
            |> Map.put(:based_on_revision, run.current_plan_revision)
            |> Map.put(:queued_at, Validations.utc_now_usec())

          if Keyword.get(opts, :apply_immediately, false) and has_proposal_payload?(correction) do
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
                cancel_superseded_workers(result.cancelled_attempt_ids)
                next_state = drain_claims(state, [])
                {:reply, {:ok, %{applied: true, revision: result}}, next_state}

              {:error, err} ->
                {:reply, {:error, err}, state}
            end
          else
            {:reply, {:ok, %{queued: true, based_on_revision: run.current_plan_revision, correction: entry}},
             %{state | pending_corrections: [entry | state.pending_corrections]}}
          end
        end
    end
  end

  @impl true
  def handle_cast({:notify_recovery, opts}, state) do
    state = reload_and_remonitor_workers(state)
    state = drain_claims(state, opts)
    {:noreply, state}
  end

  def handle_cast({:kick, opts}, state) do
    state = drain_claims(state, opts)
    {:noreply, state}
  end

  def handle_cast({:dispatch_claimed, %{attempt: attempt}}, state) do
    state = spawn_and_monitor_worker(state, attempt.id)
    {:noreply, state}
  end

  def handle_cast(:pause, state) do
    {:noreply, state}
  end

  def handle_cast(:resume, state) do
    state = drain_claims(state, [])
    {:noreply, state}
  end

  def handle_cast(:cancel, state) do
    for {_attempt_id, %{pid: pid}} <- state.attempt_monitors do
      WorkerServer.cancel(pid)
    end

    release_active_run_slot_if_terminal!(state.repo, state.run_id)
    {:stop, :normal, state}
  end

  @impl true
  def handle_info({:kick_claims, opts}, state) do
    state = drain_claims(state, opts)
    {:noreply, state}
  end

  def handle_info({:worker_finished, attempt_id, _outcome}, state) do
    state = demonitor_attempt(state, attempt_id)
    state = drain_claims(state, [])
    {:noreply, state}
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

        handle_worker_down(state, attempt_id, reason)
        state = drain_claims(state, [])
        {:noreply, state}
    end
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # ---------------------------------------------------------------------------
  # Reload, Monitor & Crash Handling
  # ---------------------------------------------------------------------------

  defp reload_and_remonitor_workers(state) do
    live_attempts =
      TaskAttempt
      |> where([a], a.run_id == ^state.run_id and a.outcome_status == "in_progress")
      |> state.repo.all()

    Enum.reduce(live_attempts, state, fn attempt, acc ->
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
    end)
  end

  defp handle_worker_down(state, attempt_id, reason) do
    repo = state.repo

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
                   [proc_status, reconcile_status, Redactor.redact(inspect(reason)), now_iso, attempt.id]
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

        reconcile_opts =
          [repo: repo]
          |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)

        _ = safe_reconcile_crashed_attempt(attempt.id, reconcile_opts)
        :ok

      _ ->
        :ok
    end
  end

  defp safe_reconcile_crashed_attempt(attempt_id, opts) do
    if Code.ensure_loaded?(Reconciler) and function_exported?(Reconciler, :reconcile_crashed_attempt, 2) do
      Reconciler.reconcile_crashed_attempt(attempt_id, opts)
    else
      :ok
    end
  rescue
    _ -> :ok
  end

  # ---------------------------------------------------------------------------
  # Atomic Claim & Ephemeral Worker Spawning
  # ---------------------------------------------------------------------------

  defp drain_claims(state, opts) do
    case state.repo.get(Run, state.run_id) do
      %Run{status: status, pause_new_work: false} when status in ["running", "planning"] ->
        limit = resolve_admission_limit(state, opts)
        do_drain_claims(state, limit, opts, 0)

      %Run{status: status} when status in @terminal_statuses ->
        release_active_run_slot_if_terminal!(state.repo, state.run_id)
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
      |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)
      |> maybe_put_kw(:reserved_verify_slots, Keyword.get(opts, :reserved_verify_slots))

    case Scheduler.claim_next_task(state.run_id, claim_opts) do
      {:ok, %{attempt: attempt}} ->
        next_state = spawn_and_monitor_worker(state, attempt.id)
        do_drain_claims(next_state, limit, opts, spawned + 1)

      _ ->
        state
    end
  end

  defp spawn_and_monitor_worker(state, attempt_id) do
    if Map.has_key?(state.attempt_monitors, attempt_id) do
      state
    else
      worker_opts =
        state.worker_opts
        |> Keyword.put_new(:repo, state.repo)
        |> Keyword.put_new(:scheduler_server, state.scheduler_server)
        |> Keyword.put_new(:acp_opts, state.acp_opts)
        |> Keyword.put(:notify_pid, self())
        |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)

      start_res =
        if server_alive?(state.workers_supervisor) do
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

        {:error, _reason} ->
          state
      end
    end
  end

  defp demonitor_attempt(state, attempt_id) do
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

      server_alive?(state.scheduler_server) ->
        try do
          Scheduler.status(state.scheduler_server).admission_limit
        catch
          _, _ -> 2
        end

      true ->
        2
    end
  end

  # ---------------------------------------------------------------------------
  # Planner Turn Boundary (Routing + BriefBuilder + Budget + RevisionEngine)
  # ---------------------------------------------------------------------------

  defp execute_planner_turn(state, opts) do
    repo = state.repo
    run = repo.get!(Run, state.run_id)
    project = repo.get!(Project, run.project_id)

    tasks =
      Task
      |> where([t], t.run_id == ^run.id)
      |> order_by([t], asc: t.inserted_at)
      |> repo.all()

    evidence =
      EvidenceItem
      |> where([e], e.run_id == ^run.id and e.applicability_status == "valid")
      |> order_by([e], asc: e.created_at)
      |> repo.all()

    # Reassess risk deterministically on latest findings & touched paths
    run = maybe_reassess_risk(repo, run, project, tasks, evidence, opts)
    {:ok, budget_summary} = Budget.summary(run.id, repo: repo)

    phase = Keyword.get(opts, :phase, if(run.current_plan_revision == 0, do: :planning, else: :amendment))

    routing_ctx = %{
      phase: phase,
      risk_category: run.risk_category,
      remaining_opus_turns: budget_summary.opus_turns_remaining,
      opus_final_review_satisfied: budget_summary.final_review_satisfied?,
      haiku_max_failed_attempts: state.haiku_max_failures,
      hard_strategic_choice: Keyword.get(opts, :hard_strategic_choice, false),
      unresolved_critical_dependencies: Keyword.get(opts, :unresolved_critical_dependencies, false),
      conflicting_evidence: Keyword.get(opts, :conflicting_evidence, false),
      moderate_complexity: Keyword.get(opts, :moderate_complexity, false)
    }

    case Policy.select_planner(routing_ctx) do
      {:blocked, block_info} ->
        {{:error, {:planner_blocked, block_info}}, state}

      {:ok, plan_choice} ->
        run_selected_planner(state, run, project, tasks, evidence, plan_choice, opts)
    end
  end

  defp run_selected_planner(state, run, _project, _tasks, evidence, %{planner: "opus_5_5"} = choice, opts) do
    repo = state.repo
    decision_id = Keyword.get_lazy(opts, :decision_id, fn -> "opus_#{run.current_plan_revision}_#{Validations.uuid7()}" end)
    active_sha = run.candidate_commit_sha || run.head_commit_sha

    brief_input = %{
      decision: Keyword.get(opts, :decision_question, "Strategic plan / review for: #{run.goal}"),
      constraints: [
        "risk_category=#{run.risk_category}",
        "read_only_mode=#{run.read_only_mode}",
        "current_plan_revision=#{run.current_plan_revision}"
      ],
      alternatives: Keyword.get(opts, :alternatives, []),
      relevant_diff: Keyword.get(opts, :relevant_diff),
      measurements: Keyword.get(opts, :measurements, []),
      conflicting_findings:
        evidence
        |> Enum.filter(&(&1.certainty == "disputed"))
        |> Enum.map(& &1.summary_redacted),
      evidence_links:
        Enum.map(evidence, fn e ->
          %{
            id: e.id,
            source_ref: e.source_ref,
            commit_sha: e.commit_sha,
            observed_at: e.observed_at,
            certainty: e.certainty,
            uncertainty_notes: e.uncertainty_notes
          }
        end)
    }

    with {:ok, brief} <- BriefBuilder.build_opus_brief(brief_input, reject_transcripts: false),
         {:ok, reservation} <-
           reserve_for_planner(run.id, decision_id, choice.purpose || "strategy", active_sha, brief.brief_sha256, repo, state.dynamic_repo) do
      dispatch_opus_planner_acp(state, run, reservation, choice, brief, opts)
    else
      {:error, reason} ->
        {{:error, reason}, state}
    end
  end

  defp run_selected_planner(state, run, _project, tasks, evidence, choice, opts) do
    acp_opts = Keyword.merge(state.acp_opts, Keyword.get(opts, :acp_opts, []))

    spec = %SessionSpec{
      session_id: "planner_#{run.id}_r#{run.current_plan_revision}_#{Validations.uuid7()}",
      run_id: run.id,
      role: :planner,
      allow_workspace_write: false,
      metadata: %{planner: choice.planner, based_on_revision: run.current_plan_revision}
    }

    case Client.start_session(spec, acp_opts) do
      {:ok, acp_pid, _caps} ->
        try do
          case Client.configure_session(acp_pid, choice.acp_target, 10_000, acp_opts) do
            {:ok, active_cfg} ->
              execute_haiku_planner_prompt(state, run, acp_pid, choice.planner, active_cfg, tasks, evidence, acp_opts, opts)

            {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
              # Never silently spend Opus on Haiku Max effort mismatch!
              case Policy.handle_effort_mismatch(choice.planner, mismatch, run.effort_fallback_policy) do
                {:downgrade, decision} ->
                  persist_run_effort_mismatch!(state.repo, run.id, decision.mismatch_payload, :downgraded, decision.badge)

                  case Client.configure_session(acp_pid, decision.acp_target, 10_000, acp_opts) do
                    {:ok, down_cfg} ->
                      execute_haiku_planner_prompt(state, run, acp_pid, "haiku_5_5", down_cfg, tasks, evidence, acp_opts, opts)

                    {:error, err} ->
                      {{:error, err}, state}
                  end

                {:block_and_ask, decision} ->
                  persist_run_effort_mismatch!(state.repo, run.id, decision.mismatch_payload, :blocked, nil)
                  {{:error, {:effort_mismatch_blocked, decision}}, state}
              end

            {:error, reason} ->
              {{:error, reason}, state}
          end
        after
          _ = Client.stop_session(acp_pid, :normal, acp_opts)
        end

      {:error, reason} ->
        {{:error, reason}, state}
    end
  end

  defp execute_haiku_planner_prompt(state, run, acp_pid, planner_model, active_cfg, tasks, evidence, acp_opts, opts) do
    prompt = build_planner_prompt(run, tasks, evidence, Enum.reverse(state.pending_corrections))
    req = %PromptRequest{turn_id: "plan_#{run.current_plan_revision + 1}", prompt: prompt}

    case Client.send_prompt(acp_pid, req, acp_opts) do
      {:ok, %PromptResult{} = res} ->
        settle_planner_credits!(state.repo, run.id, planner_model, active_cfg.effort, res.usage)
        apply_planner_reply(state, run, planner_model, active_cfg.effort, nil, res, opts)

      {:error, reason} ->
        {{:error, reason}, state}
    end
  end

  defp dispatch_opus_planner_acp(state, run, reservation, choice, brief, opts) do
    acp_opts = Keyword.merge(state.acp_opts, Keyword.get(opts, :acp_opts, []))

    spec = %SessionSpec{
      session_id: "opus_planner_#{reservation.id}",
      run_id: run.id,
      role: :planner,
      allow_workspace_write: false,
      metadata: %{planner: "opus_5_5", reservation_id: reservation.id, purpose: reservation.purpose}
    }

    case Client.start_session(spec, acp_opts) do
      {:ok, acp_pid, _caps} ->
        try do
          case Client.configure_session(acp_pid, choice.acp_target, 10_000, acp_opts) do
            {:ok, active_cfg} ->
              {:ok, _} =
                Budget.mark_turn_dispatched(reservation.id,
                  verified_effort: active_cfg.effort,
                  brief_sha256: brief.brief_sha256,
                  repo: state.repo,
                  dynamic_repo: state.dynamic_repo
                )

              req = %PromptRequest{
                turn_id: "opus_turn_#{reservation.id}",
                prompt: brief.text,
                brief_sha256: brief.brief_sha256
              }

              case Client.send_prompt(acp_pid, req, acp_opts) do
                {:ok, %PromptResult{} = res} ->
                  approved? = is_map(res.structured) and res.structured["approved"] == true

                  {:ok, _} =
                    Budget.complete_opus_turn(
                      reservation.id,
                      %{
                        usage: res.usage,
                        approved: approved?,
                        candidate_commit_sha: run.candidate_commit_sha || run.head_commit_sha,
                        verified_effort: active_cfg.effort
                      },
                      repo: state.repo,
                      dynamic_repo: state.dynamic_repo
                    )

                  if reservation.purpose == "final_review" and not has_proposal_payload?(res.structured) do
                    {{:ok, %{planner: "opus_5_5", purpose: "final_review", approved: approved?, reservation: reservation, result: res}},
                     state}
                  else
                    apply_planner_reply(state, run, "opus_5_5", active_cfg.effort, reservation.id, res, opts)
                  end

                {:error, {:transport_dropped, reason}} ->
                  _ = Budget.mark_turn_uncertain(reservation.id, reason: reason, repo: state.repo, dynamic_repo: state.dynamic_repo)
                  {{:error, {:opus_delivery_uncertain, reason}}, state}

                {:error, reason} ->
                  _ = Budget.mark_turn_uncertain(reservation.id, reason: reason, repo: state.repo, dynamic_repo: state.dynamic_repo)
                  {{:error, {:opus_delivery_uncertain, reason}}, state}
              end

            {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
              _ =
                Budget.release_unused_reservation(reservation.id,
                  reason: "opus_effort_mismatch",
                  effort_mismatch: mismatch,
                  repo: state.repo,
                  dynamic_repo: state.dynamic_repo
                )

              {:block_and_ask, decision} =
                Policy.handle_effort_mismatch("opus_5_5", mismatch, run.effort_fallback_policy)

              {{:error, {:effort_mismatch_blocked, decision}}, state}

            {:error, reason} ->
              _ =
                Budget.release_unused_reservation(reservation.id,
                  reason: inspect(reason),
                  repo: state.repo,
                  dynamic_repo: state.dynamic_repo
                )

              {{:error, reason}, state}
          end
        after
          _ = Client.stop_session(acp_pid, :normal, acp_opts)
        end

      {:error, reason} ->
        _ =
          Budget.release_unused_reservation(reservation.id,
            reason: inspect(reason),
            repo: state.repo,
            dynamic_repo: state.dynamic_repo
          )

        {{:error, reason}, state}
    end
  end

  defp apply_planner_reply(state, run, planner_model, effort, budget_reservation_id, %PromptResult{} = res, opts) do
    raw_proposal =
      cond do
        is_map(res.structured) -> res.structured
        is_binary(res.text) -> res.text
        true -> %{}
      end

    case RevisionEngine.apply_proposal(
           run.id,
           raw_proposal,
           repo: state.repo,
           dynamic_repo: state.dynamic_repo,
           planner_model: planner_model,
           planner_effort: effort,
           budget_reservation_id: budget_reservation_id,
           runner_capabilities: Keyword.get(opts, :runner_capabilities),
           validator_opts: Keyword.get(opts, :validator_opts, [])
         ) do
      {:ok, rev_result} ->
        update_run_active_planner!(state.repo, run.id, planner_model, effort)
        cancel_superseded_workers(rev_result.cancelled_attempt_ids)
        next_state = %{state | pending_corrections: [], haiku_max_failures: 0}
        next_state = drain_claims(next_state, [])
        {{:ok, Map.put(rev_result, :planner_model, planner_model)}, next_state}

      {:error, err} ->
        next_failures =
          if planner_model == "haiku_max", do: state.haiku_max_failures + 1, else: state.haiku_max_failures

        {{:error, err}, %{state | haiku_max_failures: next_failures}}
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp reserve_for_planner(run_id, decision_id, purpose, active_sha, brief_sha, repo, dynamic_repo) do
    case Budget.reserve_opus_turn(
           run_id,
           decision_id,
           purpose,
           candidate_commit_sha: active_sha,
           brief_sha256: brief_sha,
           repo: repo,
           dynamic_repo: dynamic_repo
         ) do
      {:ok, res} -> {:ok, res}
      {:ok, :idempotent_existing, res} -> {:ok, res}
      {:error, reason} -> {:error, reason}
    end
  end

  defp maybe_reassess_risk(repo, run, project, tasks, evidence, opts) do
    paths =
      tasks
      |> Enum.flat_map(fn t ->
        case Jason.decode(t.write_paths_json || "[]") do
          {:ok, list} when is_list(list) -> list
          _ -> []
        end
      end)
      |> Kernel.++(Keyword.get(opts, :paths, []))

    ctx = %{
      goal: run.goal,
      paths: paths,
      affected_systems: Keyword.get(opts, :affected_systems, []),
      findings: Enum.map(evidence, & &1.summary_redacted),
      proposed_risk: Keyword.get(opts, :proposed_risk)
    }

    reassessment = RiskEngine.reassess(run.risk_category, project, ctx)

    if reassessment.elevated? do
      case Budget.reclassify_risk(run.id, reassessment.risk_category,
             reason: reassessment.reason_summary,
             repo: repo
           ) do
        {:ok, updated} -> updated
        _ -> run
      end
    else
      run
    end
  end

  defp build_planner_prompt(run, tasks, evidence, corrections) do
    task_lines =
      Enum.map_join(tasks, "\n", fn t ->
        "- #{t.logical_key} [#{t.kind}] status=#{t.status} finding=#{t.finding_status}: #{t.objective}"
      end)

    ev_lines =
      Enum.map_join(evidence, "\n", fn e ->
        "- [#{e.certainty}] #{e.summary_redacted} (#{e.source_ref})"
      end)

    corr_lines =
      Enum.map_join(corrections, "\n", fn c ->
        "- #{Redactor.redact(inspect(c))}"
      end)

    """
    ## Planner Turn (based_on_revision=#{run.current_plan_revision}, mode=#{run.mode}, read_only=#{run.read_only_mode})
    Goal: #{Redactor.redact(run.goal)}

    ### Existing Tasks
    #{if task_lines == "", do: "None.", else: task_lines}

    ### Verified Evidence
    #{if ev_lines == "", do: "None.", else: ev_lines}

    ### Queued Operator Corrections
    #{if corr_lines == "", do: "None.", else: corr_lines}

    Respond with a valid JSON proposal containing based_on_revision=#{run.current_plan_revision}.
    """
    |> String.trim()
  end

  defp update_run_active_planner!(repo, run_id, planner, effort) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.query!(
      """
      UPDATE runs
      SET active_planner = ?1,
          active_effort = ?2,
          status = CASE WHEN status IN ('initializing', 'planning') THEN 'running' ELSE status END,
          updated_at = ?3
      WHERE id = ?4
      """,
      [planner, effort, now_iso, run_id]
    )
  end

  defp persist_run_effort_mismatch!(repo, run_id, mismatch_payload, action, badge) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)
    payload = Map.merge(mismatch_payload, %{"fallback_action" => to_string(action), "badge" => badge})
    json = payload |> Redactor.redact() |> Jason.encode!()

    case repo.transaction(
           fn ->
             repo.query!(
               "UPDATE runs SET effort_mismatch_json = ?1, updated_at = ?2 WHERE id = ?3",
               [json, now_iso, run_id]
             )

             Events.append_event!(
               run_id,
               %{
                 event_type: "effort_mismatch_detected",
                 entity_type: "run",
                 entity_id: run_id,
                 actor: "run_server",
                 occurred_at: now_utc,
                 payload: payload
               },
               repo: repo
             )
           end,
           mode: :immediate
         ) do
      {:ok, ev} -> Events.broadcast_after_commit(ev)
      _ -> :ok
    end
  end

  defp settle_planner_credits!(repo, run_id, model_id, effort, usage) do
    case usage do
      %{metering_status: :reported, reported_credits_micros: micros} = u when is_integer(micros) ->
        _ =
          Budget.settle_reported_credits(
            run_id,
            %{
              model_id: model_id,
              effort_level: effort || "default",
              reported_credits_micros: micros,
              provider_usage_id: u.provider_usage_id,
              metering_delayed: false
            },
            repo: repo
          )

      _ ->
        _ =
          Budget.settle_reported_credits(
            run_id,
            %{
              model_id: model_id,
              effort_level: effort || "default",
              reported_credits_micros: nil,
              metering_delayed: true
            },
            repo: repo
          )
    end

    :ok
  end

  defp release_active_run_slot_if_terminal!(repo, run_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'active_run_slot' AND owner_run_id = ?1
      """,
      [run_id]
    )

    :ok
  rescue
    _ -> :ok
  end

  defp cancel_superseded_workers(attempt_ids) when is_list(attempt_ids) do
    Enum.each(attempt_ids, &WorkerServer.cancel/1)
  end

  defp has_proposal_payload?(map) when is_map(map) do
    Map.has_key?(map, "operations") or
      Map.has_key?(map, :operations) or
      Map.has_key?(map, "tasks") or
      Map.has_key?(map, :tasks)
  end

  defp has_proposal_payload?(_), do: false

  defp cast_if_alive(pid, msg) when is_pid(pid) do
    if Process.alive?(pid), do: GenServer.cast(pid, msg)
    :ok
  end

  defp cast_if_alive(run_id, msg) when is_binary(run_id) do
    case whereis(run_id) do
      nil -> :ok
      pid -> cast_if_alive(pid, msg)
    end
  end

  defp server_alive?(pid) when is_pid(pid), do: Process.alive?(pid)
  defp server_alive?(name) when is_atom(name), do: Process.whereis(name) != nil
  defp server_alive?(_), do: false

  defp maybe_put_kw(kw, _k, nil), do: kw
  defp maybe_put_kw(kw, k, v), do: Keyword.put(kw, k, v)
end
