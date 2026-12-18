defmodule Beam.Scheduler.Lifecycle do
  @moduledoc false
  alias Beam.Scheduler.Claims
  alias Beam.Scheduler.Dispatch
  alias Beam.Approvals
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Scheduler.AdmissionController
  alias Beam.Scheduler.HostPressure
  alias Beam.Schemas.Validations
  @default_tick_ms 2_000

  def init(opts) do
    boot_id = Keyword.get_lazy(opts, :boot_id, &Validations.uuid7/0)
    tick_ms = Keyword.get(opts, :tick_interval_ms, @default_tick_ms)
    controller = AdmissionController.new(opts)
    enable_tick? = Keyword.get(opts, :enable_tick, false) == true

    tick_ref = if enable_tick?, do: schedule_tick(tick_ms), else: nil

    state = %{
      boot_id: boot_id,
      worker_node: "#{node()}:#{boot_id}",
      controller: controller,
      host_pressure_mod: Keyword.get(opts, :host_pressure_mod, HostPressure),
      host_pressure_opts: Keyword.get(opts, :host_pressure_opts, []),
      repo: Keyword.get(opts, :repo, Repo),
      dynamic_repo: Keyword.get(opts, :dynamic_repo),
      dispatch_fn: Keyword.get(opts, :dispatch_fn),
      tick_interval_ms: tick_ms,
      enable_tick: enable_tick?,
      tick_ref: tick_ref,
      last_pressure_sample: nil
    }

    {:ok, state}
  end

  def handle_call(:enable_ticks, _from, state) do
    if state.enable_tick and not is_nil(state.tick_ref) do
      {:reply, :ok, state}
    else
      tick_ref = schedule_tick(state.tick_interval_ms)
      {:reply, :ok, %{state | enable_tick: true, tick_ref: tick_ref}}
    end
  end

  def handle_call(:status, _from, state) do
    policy = AdmissionController.compute_policy(state.controller)

    reply =
      Map.merge(policy, %{
        worker_node: state.worker_node,
        enable_tick: state.enable_tick,
        controller: state.controller,
        last_pressure_sample: state.last_pressure_sample
      })

    {:reply, reply, state}
  end

  def handle_call({:report_completion, opts}, _from, state) do
    controller = AdmissionController.on_clean_completion(state.controller, opts)
    {:reply, :ok, %{state | controller: controller}}
  end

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

  def handle_call({:sample_host_pressure, opts}, _from, state) do
    sample = state.host_pressure_mod.sample(Keyword.merge(state.host_pressure_opts, opts))
    controller = AdmissionController.on_host_pressure(state.controller, sample)
    policy = AdmissionController.compute_policy(controller)

    {:reply, Map.put(policy, :sample, sample),
     %{state | controller: controller, last_pressure_sample: sample}}
  end

  def handle_cast({:kick, run_id}, state) do
    state = maybe_drain_run_claims(state, run_id)
    {:noreply, state}
  end

  def handle_info(:tick, state) do
    if state.enable_tick do
      state = run_reconciliation_tick(state)
      tick_ref = schedule_tick(state.tick_interval_ms)
      {:noreply, %{state | tick_ref: tick_ref}}
    else
      {:noreply, %{state | tick_ref: nil}}
    end
  end

  defp run_reconciliation_tick(state) do
    sample = state.host_pressure_mod.sample(state.host_pressure_opts)
    controller = AdmissionController.on_host_pressure(state.controller, sample)
    state = %{state | controller: controller, last_pressure_sample: sample}

    Claims.with_optional_dynamic_repo(state.repo, state.dynamic_repo, fn ->
      _ = safe_release_expired_locks(state.repo)
      _ = safe_expire_stale_decisions(state.repo)

      if is_function(state.dispatch_fn, 1) do
        now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

        Enum.reduce(list_runnable_run_ids(state.repo, now_iso), state, fn run_id, acc ->
          maybe_drain_run_claims(acc, run_id)
        end)
      else
        state
      end
    end)
  end

  defp maybe_drain_run_claims(%{dispatch_fn: nil} = state, _run_id), do: state

  defp maybe_drain_run_claims(%{dispatch_fn: dispatch_fn} = state, run_id)
       when is_function(dispatch_fn, 1) do
    policy = AdmissionController.compute_policy(state.controller)

    if policy.admission_limit > 0 do
      Claims.with_optional_dynamic_repo(state.repo, state.dynamic_repo, fn ->
        drain_loop(state, run_id, policy.admission_limit, 0)
      end)
    end

    state
  end

  defp drain_loop(_state, _run_id, limit, claimed_count) when claimed_count >= limit, do: :ok

  defp drain_loop(state, run_id, limit, claimed_count) do
    case Dispatch.claim_next_task(run_id,
           admission_limit: limit,
           worker_node: state.worker_node,
           repo: state.repo,
           dynamic_repo: state.dynamic_repo
         ) do
      {:ok, claimed} ->
        state.dispatch_fn.(claimed)
        drain_loop(state, run_id, limit, claimed_count + 1)

      _ ->
        :ok
    end
  end

  defp safe_release_expired_locks(repo) do
    Dispatch.release_expired_locks(repo: repo)
  rescue
    _ -> {:ok, []}
  end

  defp safe_expire_stale_decisions(repo) do
    Approvals.expire_stale_decisions(repo: repo)
  rescue
    _ -> {:ok, %{expired_ids: [], count: 0, events: []}}
  end

  defp list_runnable_run_ids(repo, now_iso) do
    case repo.query(
           """
           SELECT id
           FROM runs
           WHERE status IN ('running', 'planning')
             AND pause_new_work = 0
             AND deadline_at > ?1
           ORDER BY inserted_at ASC
           """,
           [now_iso]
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
