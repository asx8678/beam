defmodule Beam.EngineSupervisor do
  @moduledoc """
  `:one_for_one` OTP supervisor owning the core orchestration engine processes
  (`IMPLEMENTATION_PLAN.md` §2.1):

  1. `Beam.Git.Integrator` — single global Git integration & publish serializer
  2. `Beam.Sandbox.Manager` — single global offline sandbox slot & cleanup verifier
  3. `Beam.ACP.Supervisor` — temporary Kiro ACP / FakePeer sessions
  4. `Beam.Workers.Supervisor` — temporary per-attempt `WorkerServer` processes
  5. `Beam.Scheduler` — adaptive concurrency controller & atomic claim driver
  6. `Beam.RunSupervisor` — transient per-run `RunServer` processes
  """

  use Supervisor

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    sup_opts = if name, do: [name: name], else: []
    Supervisor.start_link(__MODULE__, opts, sup_opts)
  end

  @impl true
  def init(opts) do
    wait_for_recovery_boot? = Keyword.get(opts, :wait_for_recovery_boot, false)

    enable_tick =
      if wait_for_recovery_boot? do
        false
      else
        case Keyword.fetch(opts, :enable_tick) do
          {:ok, val} ->
            val == true

          :error ->
            Keyword.get_lazy(opts, :enable_scheduler_tick, fn ->
              case Application.fetch_env(:beam, :enable_scheduler_tick) do
                {:ok, val} -> val == true
                :error -> false
              end
            end)
        end
      end

    scheduler_opts =
      [
        dispatch_fn: &Beam.Runs.RunServer.dispatch_claimed_attempt/1,
        enable_tick: enable_tick
      ]
      |> maybe_put_opt(:tick_interval_ms, Keyword.get(opts, :tick_interval_ms))
      |> maybe_put_opt(:repo, Keyword.get(opts, :repo))

    children = [
      Beam.Git.Integrator,
      Beam.Sandbox.Manager,
      Beam.ACP.Supervisor,
      Beam.Workers.Supervisor,
      {Beam.Scheduler, scheduler_opts},
      Beam.RunSupervisor
    ]

    Supervisor.init(children, strategy: :one_for_one)
  end

  defp maybe_put_opt(opts, _key, nil), do: opts
  defp maybe_put_opt(opts, key, val), do: Keyword.put(opts, key, val)
end
