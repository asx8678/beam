defmodule Beam.Scheduler.Dispatch do
  @moduledoc false
  alias Beam.Scheduler.Claims
  alias Beam.Scheduler.Eligibility
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Schemas.Validations
  @default_lease_ttl_sec 300
  @default_min_haiku_est_micros 10_000

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, Beam.Scheduler)
    gen_opts = if name, do: [name: name], else: []
    GenServer.start_link(Beam.Scheduler, opts, gen_opts)
  end

  def enable_ticks(server \\ Beam.Scheduler) do
    GenServer.call(server, :enable_ticks)
  end

  def kick(run_id, server \\ Beam.Scheduler) when is_binary(run_id) do
    GenServer.cast(server, {:kick, run_id})
  end

  def status(server \\ Beam.Scheduler) do
    GenServer.call(server, :status)
  end

  def report_completion(server \\ Beam.Scheduler, opts \\ []) do
    GenServer.call(server, {:report_completion, opts})
  end

  def report_throttle(server \\ Beam.Scheduler, opts \\ []) do
    GenServer.call(server, {:report_throttle, opts})
  end

  def sample_host_pressure(server \\ Beam.Scheduler, opts \\ []) do
    GenServer.call(server, {:sample_host_pressure, opts})
  end

  # ---------------------------------------------------------------------------
  # Direct Transactional Claim & Lock Maintenance API
  # ---------------------------------------------------------------------------

  def claim_next_task(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Claims.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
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

  def release_expired_locks(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)

    Claims.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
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

  def renew_lock_lease(lock_name, owner_attempt_id, opts \\ [])
      when is_binary(lock_name) and is_binary(owner_attempt_id) and is_list(opts) do
    repo = Keyword.get(opts, :repo, Repo)
    lease_ttl_sec = max(1, Keyword.get(opts, :lease_ttl_sec, @default_lease_ttl_sec))
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)
    lease_exp_iso = now_utc |> DateTime.add(lease_ttl_sec, :second) |> Validations.iso8601_usec()
    owner_token = Keyword.get(opts, :owner_token)

    Claims.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      Claims.run_in_immediate_tx(repo, fn ->
        %{num_rows: changed} =
          if is_binary(owner_token) do
            repo.query!(
              """
              UPDATE resource_locks
              SET lease_expires_at = ?1
              WHERE lock_name = ?2
                AND owner_attempt_id = ?3
                AND owner_token = ?4
              """,
              [lease_exp_iso, lock_name, owner_attempt_id, owner_token]
            )
          else
            repo.query!(
              """
              UPDATE resource_locks
              SET lease_expires_at = ?1
              WHERE lock_name = ?2
                AND owner_attempt_id = ?3
              """,
              [lease_exp_iso, lock_name, owner_attempt_id]
            )
          end

        if changed == 1 do
          repo.query!(
            """
            UPDATE task_attempts
            SET heartbeat_at = ?1
            WHERE id = ?2
            """,
            [now_iso, owner_attempt_id]
          )

          {:ok, :renewed}
        else
          {:error, :lock_not_owned}
        end
      end)
      |> case do
        {:ok, :renewed} -> :ok
        {:error, reason} -> {:error, reason}
      end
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

    est_credits_fn =
      Keyword.get(opts, :est_credits_fn, &Claims.default_est_credits/1)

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

      used_credits =
        run_row.credits_reported_total_micros + run_row.credits_estimated_outstanding_micros

      paid_allowed =
        if used_credits + min_haiku_est <= stop_cap do
          1
        else
          0
        end

      has_ready_verify =
        case Keyword.fetch(opts, :has_ready_verify) do
          {:ok, flag} when is_boolean(flag) ->
            flag

          :error ->
            Eligibility.has_ready_verify_task?(
              repo,
              run_id,
              run_row,
              now_iso,
              paid_allowed
            )
        end

      effective_non_verify_cap =
        if has_ready_verify and active_verify == 0 and admission_limit >= 2 do
          max(0, admission_limit - reserved_verify_slots)
        else
          admission_limit
        end

      custom_est_fn? = Keyword.has_key?(opts, :est_credits_fn)

      # Step 3: Select highest-priority eligible task atomically (respecting per-profile stop_cap & task.budget_cap_micros)
      case Eligibility.select_next_eligible_task(
             repo,
             run_id,
             run_row,
             now_iso,
             paid_allowed,
             active_total,
             effective_non_verify_cap,
             used_credits,
             stop_cap,
             est_credits_fn,
             custom_est_fn?
           ) do
        nil ->
          {:noop, :no_eligible_task}

        task_id ->
          # Step 4: Atomic claim mutation (re-verifies exact per-profile cost vs stop_cap & task.budget_cap_micros)
          Eligibility.execute_claim_mutation(
            repo,
            run_id,
            run_row,
            task_id,
            now_utc,
            now_iso,
            worker_node,
            lease_ttl_sec,
            est_credits_fn,
            stop_cap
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
end
