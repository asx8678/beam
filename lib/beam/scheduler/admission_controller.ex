defmodule Beam.Scheduler.AdmissionController do
  @moduledoc """
  Pure functional AIMD adaptive concurrency policy for `Beam.Scheduler`.

  Computes the dynamic `admission_limit` and verification-slot reservation:
  - Starts conservatively at `initial_concurrency = 2`.
  - Ramps `+1` every `K = 2` clean completions up to
    `min(schedulers_online, configured_max_workers)` (scaling `> 2` when
    independent work and host capacity exist).
  - Halves `provider_rate_limit_cap` (floor `1`) on ACP 429 throttle with
    exponential cooldown and recovers only after cooldown expiry + clean
    post-cooldown completions.
  - Halves `local_capacity_limit` (floor `1`) on `:elevated` host pressure and
    pauses new admissions (`0`) on `:critical` OOM pressure.
  - Reserves `1` verification slot whenever `admission_limit >= 2`, a
    `reproduce`/`verify` task is ready, and `active_verify == 0`.
  """

  alias Beam.Scheduler.HostPressure.Sample

  @type pressure_level :: :healthy | :elevated | :critical
  @type backpressure_state ::
          :healthy
          | :throttled
          | :memory_capped
          | :critical_paused
          | :verification_slot_reserved

  defstruct initial_concurrency: 2,
            configured_max_workers: 6,
            schedulers_online: 4,
            hard_max_workers: 4,
            ramp_step_completions: 2,
            local_capacity_limit: 2,
            provider_rate_limit_cap: 4,
            clean_completions_since_ramp: 0,
            post_cooldown_clean_completions: 0,
            pressure_level: :healthy,
            throttle_backoff_count: 0,
            cooldown_until_ms: nil,
            base_cooldown_ms: 2_000,
            max_cooldown_ms: 60_000

  @type t :: %__MODULE__{
          initial_concurrency: pos_integer(),
          configured_max_workers: pos_integer(),
          schedulers_online: pos_integer(),
          hard_max_workers: pos_integer(),
          ramp_step_completions: pos_integer(),
          local_capacity_limit: pos_integer(),
          provider_rate_limit_cap: pos_integer(),
          clean_completions_since_ramp: non_neg_integer(),
          post_cooldown_clean_completions: non_neg_integer(),
          pressure_level: pressure_level(),
          throttle_backoff_count: non_neg_integer(),
          cooldown_until_ms: integer() | nil,
          base_cooldown_ms: pos_integer(),
          max_cooldown_ms: pos_integer()
        }

  @doc """
  Initializes a new `AdmissionController` state.

  Options:
  - `:initial_concurrency` - conservative starting cap (default `2`)
  - `:configured_max_workers` - configured upper bound (default `min(schedulers_online, 8)`)
  - `:schedulers_online` - host CPU count (default `System.schedulers_online()`)
  - `:ramp_step_completions` - clean completions required per `+1` ramp (default `2`)
  - `:base_cooldown_ms` - base exponential backoff cooldown on 429 (default `2_000`)
  - `:max_cooldown_ms` - maximum throttle cooldown cap (default `60_000`)
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    schedulers = max(1, Keyword.get(opts, :schedulers_online, System.schedulers_online()))
    initial = max(1, Keyword.get(opts, :initial_concurrency, 2))
    default_max = max(initial, min(schedulers, 8))
    configured_max = max(1, Keyword.get(opts, :configured_max_workers, default_max))
    hard_max = max(1, min(schedulers, configured_max))
    ramp_k = max(1, Keyword.get(opts, :ramp_step_completions, 2))
    base_cooldown_ms = max(1, Keyword.get(opts, :base_cooldown_ms, 2_000))
    max_cooldown_ms = max(base_cooldown_ms, Keyword.get(opts, :max_cooldown_ms, 60_000))

    %__MODULE__{
      initial_concurrency: initial,
      configured_max_workers: configured_max,
      schedulers_online: schedulers,
      hard_max_workers: hard_max,
      ramp_step_completions: ramp_k,
      local_capacity_limit: min(initial, hard_max),
      provider_rate_limit_cap: hard_max,
      clean_completions_since_ramp: 0,
      post_cooldown_clean_completions: 0,
      pressure_level: :healthy,
      throttle_backoff_count: 0,
      cooldown_until_ms: nil,
      base_cooldown_ms: base_cooldown_ms,
      max_cooldown_ms: max_cooldown_ms
    }
  end

  @doc """
  Computes the current scalar `admission_limit` given optional workload and
  budget bounds (`:ready_independent_work`, `:budget_slot_cap`, `:now_ms`).
  """
  @spec admission_limit(t(), keyword()) :: non_neg_integer()
  def admission_limit(%__MODULE__{} = state, opts \\ []) do
    compute_policy(state, opts).admission_limit
  end

  @doc """
  Computes the full admission & verification-slot policy snapshot.

  Options:
  - `:now_ms` - current monotonic ms (default `System.monotonic_time(:millisecond)`)
  - `:ready_independent_work` - optional non-neg integer bound of ready tasks
  - `:budget_slot_cap` - optional non-neg integer bound from budget
  - `:has_ready_verify` - boolean indicating a ready `reproduce`/`verify` task (default `false`)
  - `:active_verify` - count of currently running `reproduce`/`verify` attempts (default `0`)
  """
  @spec compute_policy(t(), keyword()) :: %{
          admission_limit: non_neg_integer(),
          reserved_verify_slots: 0 | 1,
          effective_non_verify_cap: non_neg_integer(),
          local_capacity_limit: non_neg_integer(),
          provider_rate_limit_cap: pos_integer(),
          pressure_level: pressure_level(),
          in_cooldown: boolean(),
          backpressure_state: backpressure_state()
        }
  def compute_policy(%__MODULE__{} = state, opts \\ []) do
    now_ms = Keyword.get(opts, :now_ms, System.monotonic_time(:millisecond))
    ready_work = Keyword.get(opts, :ready_independent_work)
    budget_cap = Keyword.get(opts, :budget_slot_cap)
    has_ready_verify = Keyword.get(opts, :has_ready_verify, false)
    active_verify = Keyword.get(opts, :active_verify, 0)

    effective_local =
      if state.pressure_level == :critical do
        0
      else
        state.local_capacity_limit
      end

    base_cap = min(effective_local, state.provider_rate_limit_cap)

    limit =
      [base_cap, ready_work, budget_cap]
      |> Enum.reject(&is_nil/1)
      |> Enum.min()
      |> max(0)

    reserved_verify_slots =
      if has_ready_verify and active_verify == 0 and limit >= 2 do
        1
      else
        0
      end

    effective_non_verify_cap = max(0, limit - reserved_verify_slots)
    cooldown? = in_cooldown?(state, now_ms)

    %{
      admission_limit: limit,
      reserved_verify_slots: reserved_verify_slots,
      effective_non_verify_cap: effective_non_verify_cap,
      local_capacity_limit: effective_local,
      provider_rate_limit_cap: state.provider_rate_limit_cap,
      pressure_level: state.pressure_level,
      in_cooldown: cooldown?,
      backpressure_state: classify_backpressure(state, cooldown?, reserved_verify_slots)
    }
  end

  @doc """
  Records a clean worker completion, advancing additive increase (`+1` every
  `ramp_step_completions` clean completions) when host pressure is `:healthy`
  and any provider throttle cooldown has expired.
  """
  @spec on_clean_completion(t(), keyword()) :: t()
  def on_clean_completion(%__MODULE__{} = state, opts \\ []) do
    now_ms = Keyword.get(opts, :now_ms, System.monotonic_time(:millisecond))

    if in_cooldown?(state, now_ms) do
      state
    else
      state = clear_expired_cooldown(state, now_ms)
      state = maybe_recover_provider_cap(state)
      maybe_ramp_local_cap(state)
    end
  end

  @doc """
  Records a provider 429 / throttle signal.

  Immediately halves the active admission cap into `provider_rate_limit_cap`
  (floor `1`) and activates exponential cooldown (bounded by `max_cooldown_ms`,
  honoring any longer provider `retry_after_ms`).
  """
  @spec on_throttle(t(), keyword()) :: t()
  def on_throttle(%__MODULE__{} = state, opts \\ []) do
    now_ms = Keyword.get(opts, :now_ms, System.monotonic_time(:millisecond))
    retry_after_ms = Keyword.get(opts, :retry_after_ms, 0) || 0
    jitter_ms = Keyword.get(opts, :jitter_ms, 0) || 0

    current_effective = min(state.provider_rate_limit_cap, max(1, state.local_capacity_limit))
    halved_cap = max(1, div(current_effective, 2))
    backoff_count = state.throttle_backoff_count + 1

    shift = min(backoff_count - 1, 10)
    exp_ms = min(state.max_cooldown_ms, state.base_cooldown_ms * Bitwise.bsl(1, shift))
    cooldown_ms = min(state.max_cooldown_ms, max(retry_after_ms, exp_ms) + max(0, jitter_ms))

    %{
      state
      | provider_rate_limit_cap: halved_cap,
        throttle_backoff_count: backoff_count,
        cooldown_until_ms: now_ms + cooldown_ms,
        clean_completions_since_ramp: 0,
        post_cooldown_clean_completions: 0
    }
  end

  @doc """
  Applies a host memory/CPU pressure reading (`:healthy | :elevated | :critical`
  or `%Beam.Scheduler.HostPressure.Sample{}`).
  """
  @spec on_host_pressure(t(), pressure_level() | Sample.t()) :: t()
  def on_host_pressure(%__MODULE__{} = state, %Sample{level: level}) do
    on_host_pressure(state, level)
  end

  def on_host_pressure(%__MODULE__{} = state, :healthy) do
    %{state | pressure_level: :healthy}
  end

  def on_host_pressure(%__MODULE__{} = state, :elevated) do
    halved_local = max(1, div(state.local_capacity_limit, 2))

    %{
      state
      | pressure_level: :elevated,
        local_capacity_limit: halved_local,
        clean_completions_since_ramp: 0
    }
  end

  def on_host_pressure(%__MODULE__{} = state, :critical) do
    halved_local = max(1, div(state.local_capacity_limit, 2))

    %{
      state
      | pressure_level: :critical,
        local_capacity_limit: halved_local,
        clean_completions_since_ramp: 0
    }
  end

  @doc """
  Returns `true` if a provider throttle cooldown is currently active at `now_ms`.
  """
  @spec in_cooldown?(t(), integer()) :: boolean()
  def in_cooldown?(%__MODULE__{cooldown_until_ms: nil}, _now_ms), do: false

  def in_cooldown?(%__MODULE__{cooldown_until_ms: until_ms}, now_ms) do
    now_ms < until_ms
  end

  # ---------------------------------------------------------------------------
  # Internal AIMD Helpers
  # ---------------------------------------------------------------------------

  defp clear_expired_cooldown(%__MODULE__{cooldown_until_ms: nil} = state, _now_ms), do: state

  defp clear_expired_cooldown(%__MODULE__{cooldown_until_ms: until_ms} = state, now_ms)
       when now_ms >= until_ms do
    %{state | cooldown_until_ms: nil}
  end

  defp clear_expired_cooldown(state, _now_ms), do: state

  defp maybe_recover_provider_cap(%__MODULE__{} = state) do
    if state.provider_rate_limit_cap < state.hard_max_workers do
      count = state.post_cooldown_clean_completions + 1

      if count >= state.ramp_step_completions do
        new_cap = min(state.hard_max_workers, state.provider_rate_limit_cap + 1)

        new_backoff =
          if new_cap >= state.hard_max_workers, do: 0, else: state.throttle_backoff_count

        %{
          state
          | provider_rate_limit_cap: new_cap,
            post_cooldown_clean_completions: 0,
            throttle_backoff_count: new_backoff
        }
      else
        %{state | post_cooldown_clean_completions: count}
      end
    else
      state
    end
  end

  defp maybe_ramp_local_cap(%__MODULE__{pressure_level: :healthy} = state) do
    if state.local_capacity_limit < state.hard_max_workers do
      count = state.clean_completions_since_ramp + 1

      if count >= state.ramp_step_completions do
        %{
          state
          | local_capacity_limit: min(state.hard_max_workers, state.local_capacity_limit + 1),
            clean_completions_since_ramp: 0
        }
      else
        %{state | clean_completions_since_ramp: count}
      end
    else
      state
    end
  end

  defp maybe_ramp_local_cap(state), do: state

  defp classify_backpressure(%__MODULE__{pressure_level: :critical}, _cooldown?, _reserved),
    do: :critical_paused

  defp classify_backpressure(%__MODULE__{} = state, cooldown?, reserved) do
    cond do
      cooldown? or state.provider_rate_limit_cap < state.hard_max_workers -> :throttled
      state.pressure_level == :elevated -> :memory_capped
      reserved > 0 -> :verification_slot_reserved
      true -> :healthy
    end
  end
end
