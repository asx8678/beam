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

  alias Beam.{Events, Repo}
  alias Beam.Scheduler.{AdmissionController, HostPressure}
  alias Beam.Schemas.{CreditLedgerEntry, Task, TaskAttempt, Validations}

  @default_tick_ms 2_000
  @default_lease_ttl_sec 300
  @default_min_haiku_est_micros 10_000

  @paid_models MapSet.new(["haiku_5_5", "haiku_max", "opus_5_5"])

  # ---------------------------------------------------------------------------
  # GenServer Client API
  # ---------------------------------------------------------------------------

  @doc """
  Starts the permanent `Beam.Scheduler` GenServer holding non-durable
  adaptive scaling state (`AdmissionController`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    gen_opts = if name, do: [name: name], else: []
    GenServer.start_link(__MODULE__, opts, gen_opts)
  end

  @doc """
  Requests an immediate claim pass for `run_id`.
  """
  @spec kick(String.t(), GenServer.server()) :: :ok
  def kick(run_id, server \\ __MODULE__) when is_binary(run_id) do
    GenServer.cast(server, {:kick, run_id})
  end

  @doc """
  Returns the current adaptive admission policy snapshot and controller state.
  """
  @spec status(GenServer.server()) :: map()
  def status(server \\ __MODULE__) do
    GenServer.call(server, :status)
  end

  @doc """
  Notifies the scheduler of a clean worker completion to advance AIMD ramp-up.
  """
  @spec report_completion(GenServer.server(), keyword()) :: :ok
  def report_completion(server \\ __MODULE__, opts \\ []) do
    GenServer.call(server, {:report_completion, opts})
  end

  @doc """
  Notifies the scheduler of an ACP 429 / provider throttle signal, halving
  `provider_rate_limit_cap`, starting exponential cooldown, and optionally
  recording a `scheduler_throttled` event when `:run_id` is passed.
  """
  @spec report_throttle(GenServer.server(), keyword()) :: map()
  def report_throttle(server \\ __MODULE__, opts \\ []) do
    GenServer.call(server, {:report_throttle, opts})
  end

  @doc """
  Samples host pressure immediately and updates the controller's capacity limit.
  """
  @spec sample_host_pressure(GenServer.server(), keyword()) :: map()
  def sample_host_pressure(server \\ __MODULE__, opts \\ []) do
    GenServer.call(server, {:sample_host_pressure, opts})
  end

  # ---------------------------------------------------------------------------
  # Direct Transactional Claim & Lock Maintenance API
  # ---------------------------------------------------------------------------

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
  def claim_next_task(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      tx_result =
        repo.transaction(
          fn ->
            do_claim_next_task(repo, run_id, opts)
          end,
          mode: :immediate
        )

      case tx_result do
        {:ok, {:claimed, claimed}} ->
          if broadcast? do
            Events.broadcast_after_commit(claimed.event)
          end

          {:ok, claimed}

        {:ok, {:noop, reason}} ->
          {:noop, reason}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  @doc """
  Atomically clears expired `'sandbox_slot'` and `'git_integration_slot'` leases
  in `resource_locks` whose `lease_expires_at <= now_utc`.

  Never touches `'active_run_slot'` (owned by `Beam.Runs` & `RecoveryBoot`).
  Returns `{:ok, released_lock_names}`.
  """
  @spec release_expired_locks(keyword()) :: {:ok, [String.t()]} | {:error, term()}
  def release_expired_locks(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      repo.transaction(
        fn ->
          %{rows: rows} =
            repo.query!(
              """
              SELECT lock_name
              FROM resource_locks
              WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
                AND owner_attempt_id IS NOT NULL
                AND lease_expires_at IS NOT NULL
                AND lease_expires_at <= ?1
              ORDER BY lock_name ASC
              """,
              [now_iso]
            )

          lock_names = Enum.map(rows, fn [name] -> name end)

          if lock_names != [] do
            repo.query!(
              """
              UPDATE resource_locks
              SET owner_run_id = NULL,
                  owner_task_id = NULL,
                  owner_attempt_id = NULL,
                  owner_token = NULL,
                  acquired_at = NULL,
                  lease_expires_at = NULL
              WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
                AND owner_attempt_id IS NOT NULL
                AND lease_expires_at IS NOT NULL
                AND lease_expires_at <= ?1
              """,
              [now_iso]
            )
          end

          lock_names
        end,
        mode: :immediate
      )
    end)
  end

  # ---------------------------------------------------------------------------
  # Transactional Claim Algorithm (IMPLEMENTATION_PLAN.md §3.4(a))
  # ---------------------------------------------------------------------------

  defp do_claim_next_task(repo, run_id, opts) do
    admission_limit = Keyword.get(opts, :admission_limit, 2)
    reserved_verify_slots = Keyword.get(opts, :reserved_verify_slots, 1)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)
    min_haiku_est = Keyword.get(opts, :min_haiku_est, @default_min_haiku_est_micros)
    est_credits_fn = Keyword.get(opts, :est_credits_fn, &default_est_credits/1)
    worker_node = Keyword.get(opts, :worker_node, "#{node()}:local")
    lease_ttl_sec = Keyword.get(opts, :lease_ttl_sec, @default_lease_ttl_sec)

    # Step 1: Load & gate root run + active_run_slot ownership
    with {:ok, run_row} <- load_and_gate_run(repo, run_id, now_iso),
         :ok <- check_active_run_slot(repo, run_id),
         # Step 2: Count active worker slots atomically
         {:ok, active_total, active_verify} <-
           count_and_gate_active_slots(repo, run_id, admission_limit) do
      stop_cap =
        if run_row.metering_delayed == 1 do
          div(run_row.credit_limit_micros * run_row.credit_stop_threshold_bps, 10_000)
        else
          run_row.credit_limit_micros
        end

      paid_allowed =
        if run_row.credits_reported_total_micros + run_row.credits_estimated_outstanding_micros +
             min_haiku_est <= stop_cap do
          1
        else
          0
        end

      has_ready_verify =
        case Keyword.fetch(opts, :has_ready_verify) do
          {:ok, flag} when is_boolean(flag) ->
            flag

          :error ->
            has_ready_verify_task?(repo, run_id, run_row, now_iso, paid_allowed)
        end

      effective_non_verify_cap =
        if has_ready_verify and active_verify == 0 and admission_limit >= 2 do
          max(0, admission_limit - reserved_verify_slots)
        else
          admission_limit
        end

      # Step 3: Select highest-priority eligible task atomically
      case select_next_eligible_task(
             repo,
             run_id,
             run_row,
             now_iso,
             paid_allowed,
             active_total,
             effective_non_verify_cap
           ) do
        nil ->
          {:noop, :no_eligible_task}

        task_id ->
          # Step 4: Atomic claim mutation
          execute_claim_mutation(
            repo,
            run_id,
            run_row,
            task_id,
            now_utc,
            now_iso,
            worker_node,
            lease_ttl_sec,
            est_credits_fn
          )
      end
    end
  end

  defp load_and_gate_run(repo, run_id, now_iso) do
    case repo.query!(
           """
           SELECT status,
                  pause_new_work,
                  deadline_at,
                  read_only_mode,
                  COALESCE(candidate_commit_sha, head_commit_sha) AS active_sha,
                  opus_final_review_required,
                  opus_final_review_candidate_sha,
                  human_critical_review_candidate_sha,
                  credit_limit_micros,
                  credit_stop_threshold_bps,
                  credits_reported_total_micros,
                  credits_estimated_outstanding_micros,
                  metering_delayed,
                  current_plan_revision
           FROM runs
           WHERE id = ?1
           """,
           [run_id]
         ) do
      %{rows: []} ->
        {:noop, :run_not_found}

      %{
        rows: [
          [
            status,
            pause_new_work,
            deadline_at,
            read_only_mode,
            active_sha,
            opus_final_review_required,
            opus_final_review_candidate_sha,
            human_critical_review_candidate_sha,
            credit_limit_micros,
            credit_stop_threshold_bps,
            credits_reported_total_micros,
            credits_estimated_outstanding_micros,
            metering_delayed,
            current_plan_revision
          ]
        ]
      } ->
        if status not in ["running", "planning"] or pause_new_work == 1 or now_iso >= deadline_at do
          {:noop, :not_runnable}
        else
          {:ok,
           %{
             status: status,
             pause_new_work: pause_new_work,
             deadline_at: deadline_at,
             read_only_mode: read_only_mode,
             active_sha: active_sha,
             opus_final_review_required: opus_final_review_required,
             opus_final_review_candidate_sha: opus_final_review_candidate_sha,
             human_critical_review_candidate_sha: human_critical_review_candidate_sha,
             credit_limit_micros: credit_limit_micros,
             credit_stop_threshold_bps: credit_stop_threshold_bps,
             credits_reported_total_micros: credits_reported_total_micros,
             credits_estimated_outstanding_micros: credits_estimated_outstanding_micros,
             metering_delayed: metering_delayed,
             current_plan_revision: current_plan_revision
           }}
        end
    end
  end

  defp check_active_run_slot(repo, run_id) do
    case repo.query!(
           "SELECT owner_run_id FROM resource_locks WHERE lock_name = 'active_run_slot'",
           []
         ) do
      %{rows: [[owner_run_id]]} when is_binary(owner_run_id) and owner_run_id != run_id ->
        {:noop, :another_run_active}

      _ ->
        :ok
    end
  end

  defp count_and_gate_active_slots(_repo, _run_id, admission_limit) when admission_limit <= 0 do
    {:noop, :at_admission_limit}
  end

  defp count_and_gate_active_slots(repo, run_id, admission_limit) do
    %{rows: [[active_total, active_verify]]} =
      repo.query!(
        """
        SELECT
          COUNT(*) AS active_total,
          COUNT(*) FILTER (WHERE t.kind IN ('reproduce', 'verify')) AS active_verify
        FROM task_attempts a
        JOIN tasks t ON t.id = a.task_id
        WHERE a.run_id = ?1 AND a.outcome_status = 'in_progress'
        """,
        [run_id]
      )

    if active_total >= admission_limit do
      {:noop, :at_admission_limit}
    else
      {:ok, active_total, active_verify}
    end
  end

  defp has_ready_verify_task?(repo, run_id, run_row, now_iso, paid_allowed) do
    %{rows: [[flag]]} =
      repo.query!(
        """
        SELECT EXISTS (
          SELECT 1
          FROM tasks t
          WHERE t.run_id = ?1
            AND t.kind IN ('reproduce', 'verify')
            AND t.status IN ('pending', 'ready')
            AND t.active_attempt_id IS NULL
            AND t.attempt_count < t.max_attempts
            AND (t.deadline_at IS NULL OR t.deadline_at > ?2)
            AND (?3 = 1 OR t.worker_profile IN ('deterministic_sandbox', 'deterministic_git'))
            AND NOT EXISTS (
              SELECT 1 FROM pending_decisions d
              WHERE d.task_id = t.id AND d.status IN ('pending', 'blocked_no_override')
            )
            AND NOT EXISTS (
              SELECT 1 FROM external_actions ea
              WHERE ea.task_id = t.id AND ea.status IN ('planned', 'in_flight', 'uncertain_needs_reconcile')
            )
            AND NOT EXISTS (
              SELECT 1 FROM task_attempts a0
              WHERE a0.task_id = t.id AND a0.reconciliation_status = 'pending'
            )
            AND NOT EXISTS (
              SELECT 1
              FROM task_dependencies td
              JOIN tasks up ON up.id = td.depends_on_task_id
              WHERE td.task_id = t.id
                AND NOT (
                  (td.satisfaction_mode = 'completed_confirmed'
                    AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                  OR (td.satisfaction_mode = 'completed_any_finding'
                    AND up.status = 'completed' AND up.finding_status IN ('accepted_confirmed', 'accepted_unknown'))
                  OR (td.satisfaction_mode = 'integrated_edit'
                    AND up.kind = 'edit' AND up.status = 'completed'
                    AND EXISTS (
                      SELECT 1 FROM task_attempts ua
                      WHERE ua.task_id = up.id AND ua.outcome_status = 'completed_valid'
                        AND ua.result_commit_sha IS NOT NULL
                    ))
                  OR (td.satisfaction_mode = 'reproduced_failure'
                    AND up.kind = 'reproduce' AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                  OR (td.satisfaction_mode = 'verified_candidate'
                    AND up.kind = 'verify' AND up.status = 'completed'
                    AND EXISTS (
                      SELECT 1 FROM evidence_items ev
                      WHERE ev.task_id = up.id AND ev.evidence_kind = 'verification_check'
                        AND ev.applicability_status = 'valid' AND ev.assertions_passed = 1
                        AND ev.commit_sha = ?4
                    ))
                  OR (td.satisfaction_mode = 'published'
                    AND up.kind = 'publish' AND up.status = 'completed')
                )
            )
        )
        """,
        [run_id, now_iso, paid_allowed, run_row.active_sha]
      )

    flag == 1
  end

  defp select_next_eligible_task(
         repo,
         run_id,
         run_row,
         now_iso,
         paid_allowed,
         active_total,
         effective_non_verify_cap
       ) do
    case repo.query!(
           """
           SELECT t.id
           FROM tasks t
           WHERE t.run_id = ?1
             AND t.status IN ('pending', 'ready')
             AND t.active_attempt_id IS NULL
             AND t.attempt_count < t.max_attempts
             AND (t.deadline_at IS NULL OR t.deadline_at > ?2)
             AND NOT (?3 = 1 AND t.kind IN ('edit', 'publish'))
             AND (?4 = 1 OR t.worker_profile IN ('deterministic_sandbox', 'deterministic_git'))
             AND (t.kind IN ('reproduce', 'verify') OR ?5 < ?6)
             AND NOT EXISTS (
               SELECT 1 FROM pending_decisions d
               WHERE d.task_id = t.id AND d.status IN ('pending', 'blocked_no_override')
             )
             AND NOT EXISTS (
               SELECT 1 FROM external_actions ea
               WHERE ea.task_id = t.id AND ea.status IN ('planned', 'in_flight', 'uncertain_needs_reconcile')
             )
             AND NOT EXISTS (
               SELECT 1 FROM task_attempts a0
               WHERE a0.task_id = t.id AND a0.reconciliation_status = 'pending'
             )
             AND NOT EXISTS (
               SELECT 1
               FROM task_dependencies td
               JOIN tasks up ON up.id = td.depends_on_task_id
               WHERE td.task_id = t.id
                 AND NOT (
                   (td.satisfaction_mode = 'completed_confirmed'
                     AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                   OR (td.satisfaction_mode = 'completed_any_finding'
                     AND up.status = 'completed' AND up.finding_status IN ('accepted_confirmed', 'accepted_unknown'))
                   OR (td.satisfaction_mode = 'integrated_edit'
                     AND up.kind = 'edit' AND up.status = 'completed'
                     AND EXISTS (
                       SELECT 1 FROM task_attempts ua
                       WHERE ua.task_id = up.id AND ua.outcome_status = 'completed_valid'
                         AND ua.result_commit_sha IS NOT NULL
                     ))
                   OR (td.satisfaction_mode = 'reproduced_failure'
                     AND up.kind = 'reproduce' AND up.status = 'completed' AND up.finding_status = 'accepted_confirmed')
                   OR (td.satisfaction_mode = 'verified_candidate'
                     AND up.kind = 'verify' AND up.status = 'completed'
                     AND EXISTS (
                       SELECT 1 FROM evidence_items ev
                       WHERE ev.task_id = up.id AND ev.evidence_kind = 'verification_check'
                         AND ev.applicability_status = 'valid' AND ev.assertions_passed = 1
                         AND ev.commit_sha = ?7
                     ))
                   OR (td.satisfaction_mode = 'published'
                     AND up.kind = 'publish' AND up.status = 'completed')
                 )
             )
             AND (
               t.kind != 'edit'
               OR (
                 EXISTS (SELECT 1 FROM task_write_reservations r0 WHERE r0.task_id = t.id)
                 AND NOT EXISTS (
                   SELECT 1
                   FROM task_write_reservations cand
                   JOIN task_write_reservations act
                     ON act.run_id = t.run_id AND act.is_active = 1
                   WHERE cand.task_id = t.id
                     AND (
                       cand.path_norm = act.path_norm
                       OR cand.path_norm = '.' OR act.path_norm = '.'
                       OR substr(cand.path_norm, 1, length(act.path_norm) + 1) = act.path_norm || '/'
                       OR substr(act.path_norm, 1, length(cand.path_norm) + 1) = cand.path_norm || '/'
                     )
                 )
               )
             )
             AND (
               t.kind NOT IN ('reproduce', 'verify')
               OR EXISTS (SELECT 1 FROM resource_locks WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL)
             )
             AND (
               t.kind != 'publish'
               OR (
                 EXISTS (SELECT 1 FROM resource_locks WHERE lock_name = 'git_integration_slot' AND owner_attempt_id IS NULL)
                 AND (
                   ?8 = 0
                   OR ?9 = ?7
                   OR ?10 = ?7
                 )
                 AND EXISTS (
                   SELECT 1 FROM pending_decisions pd
                   WHERE pd.run_id = t.run_id AND pd.task_id = t.id
                     AND pd.decision_kind = 'git_publish_pr'
                     AND pd.status = 'approved_consumed'
                     AND pd.candidate_commit_sha = ?7
                 )
               )
             )
           ORDER BY
             CASE WHEN t.kind IN ('reproduce', 'verify') THEN 0 ELSE 1 END ASC,
             t.priority ASC,
             t.inserted_at ASC
           LIMIT 1
           """,
           [
             run_id,
             now_iso,
             run_row.read_only_mode,
             paid_allowed,
             active_total,
             effective_non_verify_cap,
             run_row.active_sha,
             run_row.opus_final_review_required,
             run_row.opus_final_review_candidate_sha,
             run_row.human_critical_review_candidate_sha
           ]
         ) do
      %{rows: [[task_id]]} -> task_id
      %{rows: []} -> nil
    end
  end

  defp execute_claim_mutation(
         repo,
         run_id,
         run_row,
         task_id,
         now_utc,
         now_iso,
         worker_node,
         lease_ttl_sec,
         est_credits_fn
       ) do
    task = repo.get!(Task, task_id)
    attempt_id = Validations.uuid7()
    attempt_number = task.attempt_count + 1
    model_id = model_for_profile(task.worker_profile)
    requested_effort = effort_for_profile(task.worker_profile)
    est_credits = max(0, est_credits_fn.(task))

    attempt_changeset =
      TaskAttempt.changeset(%TaskAttempt{}, %{
        id: attempt_id,
        run_id: run_id,
        task_id: task.id,
        attempt_number: attempt_number,
        plan_revision: run_row.current_plan_revision,
        worker_node: worker_node,
        model_id: model_id,
        requested_effort: requested_effort,
        base_commit_sha: run_row.active_sha,
        process_status: "starting",
        outcome_status: "in_progress",
        reconciliation_status: "none",
        new_evidence_count: 0,
        estimated_credits_micros: est_credits,
        started_at: now_utc,
        heartbeat_at: now_utc
      })

    attempt =
      case repo.insert(attempt_changeset) do
        {:ok, inserted} -> inserted
        {:error, reason} -> repo.rollback(reason)
      end

    %{num_rows: updated_task_rows} =
      repo.query!(
        """
        UPDATE tasks
        SET status = 'claimed',
            attempt_count = attempt_count + 1,
            active_attempt_id = ?1,
            updated_at = ?2
        WHERE id = ?3 AND active_attempt_id IS NULL
        """,
        [attempt_id, now_iso, task.id]
      )

    if updated_task_rows != 1 do
      repo.rollback(:claim_race_lost)
    end

    if task.kind == "edit" do
      repo.query!(
        """
        UPDATE task_write_reservations
        SET is_active = 1,
            updated_at = ?1
        WHERE task_id = ?2
        """,
        [now_iso, task.id]
      )
    end

    if task.kind in ["reproduce", "verify"] do
      acquire_slot_lock!(repo, "sandbox_slot", run_id, task.id, attempt_id, worker_node, now_utc, lease_ttl_sec)
    end

    if task.kind == "publish" do
      acquire_slot_lock!(
        repo,
        "git_integration_slot",
        run_id,
        task.id,
        attempt_id,
        worker_node,
        now_utc,
        lease_ttl_sec
      )
    end

    if est_credits > 0 and MapSet.member?(@paid_models, model_id) do
      entry_cs =
        CreditLedgerEntry.changeset(%CreditLedgerEntry{}, %{
          id: Validations.uuid7(),
          run_id: run_id,
          task_id: task.id,
          attempt_id: attempt_id,
          model_id: model_id,
          effort_level: requested_effort || "default",
          entry_kind: "estimate_hold",
          credits_micros: est_credits,
          metering_state: "estimated",
          recorded_at: now_utc
        })

      case repo.insert(entry_cs) do
        {:ok, _} -> :ok
        {:error, reason} -> repo.rollback(reason)
      end

      repo.query!(
        """
        UPDATE runs
        SET credits_estimated_outstanding_micros = credits_estimated_outstanding_micros + ?1,
            updated_at = ?2
        WHERE id = ?3
        """,
        [est_credits, now_iso, run_id]
      )
    end

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "task_claimed",
          entity_type: "task",
          entity_id: task.id,
          actor: "scheduler",
          occurred_at: now_utc,
          payload: %{
            task_id: task.id,
            logical_key: task.logical_key,
            kind: task.kind,
            worker_profile: task.worker_profile,
            attempt_id: attempt_id,
            attempt_number: attempt_number,
            base_commit_sha: run_row.active_sha,
            estimated_credits_micros: est_credits
          }
        },
        repo: repo
      )

    updated_task = repo.get!(Task, task.id)

    {:claimed, %{task: updated_task, attempt: attempt, event: event}}
  end

  defp acquire_slot_lock!(repo, lock_name, run_id, task_id, attempt_id, token, now_utc, lease_ttl_sec) do
    now_iso = Validations.iso8601_usec(now_utc)
    lease_exp_iso = now_utc |> DateTime.add(lease_ttl_sec, :second) |> Validations.iso8601_usec()

    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = ?1,
            owner_task_id = ?2,
            owner_attempt_id = ?3,
            owner_token = ?4,
            acquired_at = ?5,
            lease_expires_at = ?6
        WHERE lock_name = ?7 AND owner_attempt_id IS NULL
        """,
        [run_id, task_id, attempt_id, token, now_iso, lease_exp_iso, lock_name]
      )

    if changed != 1 do
      repo.rollback({:lock_unavailable, lock_name})
    end

    :ok
  end

  defp default_est_credits(%Task{worker_profile: profile}) do
    case profile do
      "deterministic_sandbox" -> 0
      "deterministic_git" -> 0
      "haiku_read_only" -> 10_000
      "haiku_edit" -> 15_000
      "haiku_reviewer" -> 10_000
      "haiku_max_planner" -> 30_000
      "opus_planner" -> 200_000
      "opus_reviewer" -> 200_000
      _ -> 10_000
    end
  end

  defp model_for_profile(profile) do
    case profile do
      "haiku_read_only" -> "haiku_5_5"
      "haiku_edit" -> "haiku_5_5"
      "haiku_reviewer" -> "haiku_5_5"
      "haiku_max_planner" -> "haiku_max"
      "opus_planner" -> "opus_5_5"
      "opus_reviewer" -> "opus_5_5"
      _ -> nil
    end
  end

  defp effort_for_profile(profile) do
    case profile do
      "haiku_max_planner" -> "max"
      "opus_planner" -> "low"
      "opus_reviewer" -> "low"
      "haiku_read_only" -> "default"
      "haiku_edit" -> "default"
      "haiku_reviewer" -> "default"
      _ -> nil
    end
  end

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    previous = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(previous)
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    boot_id = Keyword.get_lazy(opts, :boot_id, &Validations.uuid7/0)
    tick_ms = Keyword.get(opts, :tick_interval_ms, @default_tick_ms)
    controller = AdmissionController.new(opts)

    state = %{
      boot_id: boot_id,
      worker_node: "#{node()}:#{boot_id}",
      controller: controller,
      host_pressure_mod: Keyword.get(opts, :host_pressure_mod, HostPressure),
      host_pressure_opts: Keyword.get(opts, :host_pressure_opts, []),
      repo: Keyword.get(opts, :repo, Repo),
      dispatch_fn: Keyword.get(opts, :dispatch_fn),
      tick_interval_ms: tick_ms,
      enable_tick: Keyword.get(opts, :enable_tick, true),
      last_pressure_sample: nil
    }

    if state.enable_tick do
      schedule_tick(tick_ms)
    end

    {:ok, state}
  end

  @impl true
  def handle_call(:status, _from, state) do
    policy = AdmissionController.compute_policy(state.controller)

    reply =
      Map.merge(policy, %{
        worker_node: state.worker_node,
        controller: state.controller,
        last_pressure_sample: state.last_pressure_sample
      })

    {:reply, reply, state}
  end

  @impl true
  def handle_call({:report_completion, opts}, _from, state) do
    controller = AdmissionController.on_clean_completion(state.controller, opts)
    {:reply, :ok, %{state | controller: controller}}
  end

  @impl true
  def handle_call({:report_throttle, opts}, _from, state) do
    controller = AdmissionController.on_throttle(state.controller, opts)
    policy = AdmissionController.compute_policy(controller, opts)

    if run_id = Keyword.get(opts, :run_id) do
      case Events.append_event(
             run_id,
             %{
               event_type: "scheduler_throttled",
               entity_type: "run",
               entity_id: run_id,
               actor: "scheduler",
               payload: %{
                 provider_rate_limit_cap: controller.provider_rate_limit_cap,
                 admission_limit: policy.admission_limit,
                 throttle_backoff_count: controller.throttle_backoff_count,
                 retry_after_ms: Keyword.get(opts, :retry_after_ms)
               }
             },
             repo: state.repo
           ) do
        {:ok, event} -> Events.broadcast_after_commit(event)
        _ -> :ok
      end
    end

    {:reply, policy, %{state | controller: controller}}
  end

  @impl true
  def handle_call({:sample_host_pressure, opts}, _from, state) do
    sample = state.host_pressure_mod.sample(Keyword.merge(state.host_pressure_opts, opts))
    controller = AdmissionController.on_host_pressure(state.controller, sample)
    policy = AdmissionController.compute_policy(controller)

    {:reply, Map.put(policy, :sample, sample),
     %{state | controller: controller, last_pressure_sample: sample}}
  end

  @impl true
  def handle_cast({:kick, run_id}, state) do
    state = maybe_drain_run_claims(state, run_id)
    {:noreply, state}
  end

  @impl true
  def handle_info(:tick, state) do
    state = run_reconciliation_tick(state)

    if state.enable_tick do
      schedule_tick(state.tick_interval_ms)
    end

    {:noreply, state}
  end

  defp run_reconciliation_tick(state) do
    sample = state.host_pressure_mod.sample(state.host_pressure_opts)
    controller = AdmissionController.on_host_pressure(state.controller, sample)
    state = %{state | controller: controller, last_pressure_sample: sample}

    _ = safe_release_expired_locks(state.repo)

    if is_function(state.dispatch_fn, 1) do
      Enum.reduce(list_runnable_run_ids(state.repo), state, fn run_id, acc ->
        maybe_drain_run_claims(acc, run_id)
      end)
    else
      state
    end
  end

  defp maybe_drain_run_claims(%{dispatch_fn: nil} = state, _run_id), do: state

  defp maybe_drain_run_claims(%{dispatch_fn: dispatch_fn} = state, run_id)
       when is_function(dispatch_fn, 1) do
    policy = AdmissionController.compute_policy(state.controller)

    if policy.admission_limit > 0 do
      drain_loop(state, run_id, policy.admission_limit, 0)
    end

    state
  end

  defp drain_loop(_state, _run_id, limit, claimed_count) when claimed_count >= limit, do: :ok

  defp drain_loop(state, run_id, limit, claimed_count) do
    case claim_next_task(run_id,
           admission_limit: limit,
           worker_node: state.worker_node,
           repo: state.repo
         ) do
      {:ok, claimed} ->
        state.dispatch_fn.(claimed)
        drain_loop(state, run_id, limit, claimed_count + 1)

      _ ->
        :ok
    end
  end

  defp safe_release_expired_locks(repo) do
    release_expired_locks(repo: repo)
  rescue
    _ -> {:ok, []}
  end

  defp list_runnable_run_ids(repo) do
    case repo.query(
           """
           SELECT id
           FROM runs
           WHERE status IN ('running', 'planning')
             AND pause_new_work = 0
           ORDER BY inserted_at ASC
           """,
           []
         ) do
      {:ok, %{rows: rows}} -> Enum.map(rows, fn [id] -> id end)
      _ -> []
    end
  rescue
    _ -> []
  end

  defp schedule_tick(ms) do
    Process.send_after(self(), :tick, ms)
  end
end
