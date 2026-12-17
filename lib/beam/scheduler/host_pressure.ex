defmodule Beam.Scheduler.HostPressure.Sample do
  @moduledoc """
  Snapshot of local BEAM memory and scheduler run-queue pressure sampled by
  `Beam.Scheduler.HostPressure`.
  """

  @enforce_keys [:level, :sampled_at]
  defstruct [
    :level,
    :total_memory_bytes,
    :memory_limit_bytes,
    :memory_ratio,
    :run_queue_length,
    :schedulers_online,
    :sampled_at
  ]

  @type level :: :healthy | :elevated | :critical

  @type t :: %__MODULE__{
          level: level(),
          total_memory_bytes: non_neg_integer() | nil,
          memory_limit_bytes: pos_integer() | nil,
          memory_ratio: float() | nil,
          run_queue_length: non_neg_integer() | nil,
          schedulers_online: pos_integer() | nil,
          sampled_at: DateTime.t()
        }
end

defmodule Beam.Scheduler.HostPressure do
  @moduledoc """
  Behaviour and default BEAM host pressure sampler for adaptive concurrency
  control (`Beam.Scheduler.AdmissionController`).

  Reads `:erlang.memory/0` and `:erlang.statistics(:total_run_queue_lengths_all)`
  to classify local host pressure into `:healthy`, `:elevated`, or `:critical`.
  Supports deterministic test overrides via `opts[:override]`, custom sampler
  modules implementing this behaviour, or `set_override/1` / `clear_override/0`.
  """

  alias Beam.Scheduler.HostPressure.Sample
  alias Beam.Schemas.Validations

  @callback sample(keyword()) :: Sample.t()

  @default_memory_limit_bytes 4 * 1024 * 1024 * 1024
  @default_elevated_memory_ratio 0.75
  @default_critical_memory_ratio 0.90
  @default_elevated_run_queue_factor 4
  @default_critical_run_queue_factor 8

  @override_key :host_pressure_override

  @doc """
  Samples current host pressure, returning a `%Sample{}` with `:level` in
  `[:healthy, :elevated, :critical]`.
  """
  @spec sample(keyword()) :: Sample.t()
  def sample(opts \\ []) do
    override =
      Keyword.get_lazy(opts, :override, fn ->
        Application.get_env(:beam, @override_key)
      end)

    case override do
      %Sample{} = sample ->
        sample

      level when level in [:healthy, :elevated, :critical] ->
        synthetic_sample(level)

      fun when is_function(fun, 0) ->
        normalize_override_result(fun.())

      fun when is_function(fun, 1) ->
        normalize_override_result(fun.(opts))

      mod when is_atom(mod) and not is_nil(mod) ->
        mod.sample(opts)

      nil ->
        measure_beam_pressure(opts)
    end
  end

  @doc """
  Convenience helper returning only the classified pressure level
  (`:healthy | :elevated | :critical`).
  """
  @spec pressure_level(keyword()) :: Sample.level()
  def pressure_level(opts \\ []) do
    sample(opts).level
  end

  @doc """
  Installs a deterministic test override (`:healthy | :elevated | :critical`,
  a `%Sample{}`, a 0/1-arity function, or a module implementing `HostPressure`).
  """
  @spec set_override(Sample.level() | Sample.t() | function() | module() | nil) :: :ok
  def set_override(nil), do: clear_override()

  def set_override(override) do
    Application.put_env(:beam, @override_key, override)
    :ok
  end

  @doc """
  Removes any active host pressure override.
  """
  @spec clear_override() :: :ok
  def clear_override do
    Application.delete_env(:beam, @override_key)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Live BEAM Metrics Measurement
  # ---------------------------------------------------------------------------

  defp measure_beam_pressure(opts) do
    cfg = Application.get_env(:beam, __MODULE__, [])

    memory_limit =
      Keyword.get(opts, :memory_limit_bytes) ||
        Keyword.get(cfg, :memory_limit_bytes, @default_memory_limit_bytes)

    elevated_mem_ratio =
      Keyword.get(opts, :elevated_memory_ratio) ||
        Keyword.get(cfg, :elevated_memory_ratio, @default_elevated_memory_ratio)

    critical_mem_ratio =
      Keyword.get(opts, :critical_memory_ratio) ||
        Keyword.get(cfg, :critical_memory_ratio, @default_critical_memory_ratio)

    elevated_rq_factor =
      Keyword.get(opts, :elevated_run_queue_factor) ||
        Keyword.get(cfg, :elevated_run_queue_factor, @default_elevated_run_queue_factor)

    critical_rq_factor =
      Keyword.get(opts, :critical_run_queue_factor) ||
        Keyword.get(cfg, :critical_run_queue_factor, @default_critical_run_queue_factor)

    memory = :erlang.memory()
    total_bytes = Keyword.get(memory, :total, 0)
    schedulers = max(1, System.schedulers_online())
    run_queue = :erlang.statistics(:total_run_queue_lengths_all)
    memory_ratio = total_bytes / max(1, memory_limit)

    level =
      cond do
        memory_ratio >= critical_mem_ratio or run_queue >= schedulers * critical_rq_factor ->
          :critical

        memory_ratio >= elevated_mem_ratio or run_queue >= schedulers * elevated_rq_factor ->
          :elevated

        true ->
          :healthy
      end

    %Sample{
      level: level,
      total_memory_bytes: total_bytes,
      memory_limit_bytes: memory_limit,
      memory_ratio: Float.round(memory_ratio, 4),
      run_queue_length: run_queue,
      schedulers_online: schedulers,
      sampled_at: Validations.utc_now_usec()
    }
  end

  defp normalize_override_result(%Sample{} = sample), do: sample

  defp normalize_override_result(level) when level in [:healthy, :elevated, :critical],
    do: synthetic_sample(level)

  defp synthetic_sample(level) do
    ratio =
      case level do
        :healthy -> 0.25
        :elevated -> 0.80
        :critical -> 0.95
      end

    %Sample{
      level: level,
      total_memory_bytes: trunc(@default_memory_limit_bytes * ratio),
      memory_limit_bytes: @default_memory_limit_bytes,
      memory_ratio: ratio,
      run_queue_length: 0,
      schedulers_online: System.schedulers_online(),
      sampled_at: Validations.utc_now_usec()
    }
  end
end
