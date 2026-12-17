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
    enable_tick =
      Keyword.get_lazy(opts, :enable_scheduler_tick, fn ->
        case Application.fetch_env(:beam, :enable_scheduler_tick) do
          {:ok, val} -> val == true
          :error -> not repo_uses_sandbox?()
        end
      end)

    scheduler_opts = [
      dispatch_fn: &Beam.Runs.RunServer.dispatch_claimed_attempt/1,
      enable_tick: enable_tick
    ]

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

  defp repo_uses_sandbox? do
    Application.get_env(:beam, Beam.Repo, [])[:pool] == Ecto.Adapters.SQL.Sandbox
  end
end
