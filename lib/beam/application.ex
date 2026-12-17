defmodule Beam.Application do
  @moduledoc """
  OTP supervision tree for `:beam` using `:rest_for_one`
  (`IMPLEMENTATION_PLAN.md` §2.1):

  - `Beam.Redactor` (runtime secret registry & Logger filter)
  - `Beam.Repo` (SQLite3 WAL repository)
  - `Phoenix.PubSub` (`Beam.PubSub`)
  - `Registry` (`Beam.RunRegistry`, unique keys)
  - `Task.Supervisor` (`Beam.AsyncTasks`)
  - `Beam.EngineSupervisor` (Integrator, Sandbox.Manager, ACP/Workers Supervisors, Scheduler, RunSupervisor)
  - `Beam.RecoveryBoot` (reconciles orphans/uncertain actions & boots active runs BEFORE Endpoint; skipped automatically when `Beam.Repo` uses `Ecto.Adapters.SQL.Sandbox` or when `:skip_recovery_boot` is set)
  - `BeamWeb.Endpoint` (strictly bound to `127.0.0.1`)
  """

  use Application

  alias Beam.Auth.LocalSession

  @impl true
  def start(_type, _args) do
    ensure_repo_dir!()

    base_children = [
      Beam.Redactor,
      Beam.Repo,
      {Phoenix.PubSub, name: Beam.PubSub},
      {Registry, keys: :unique, name: Beam.RunRegistry},
      {Task.Supervisor, name: Beam.AsyncTasks},
      Beam.EngineSupervisor
    ]

    recovery_children =
      if start_recovery_boot?() do
        [{Beam.RecoveryBoot, []}]
      else
        []
      end

    children = base_children ++ recovery_children ++ [BeamWeb.Endpoint]

    opts = [
      strategy: :rest_for_one,
      max_restarts: 5,
      max_seconds: 10,
      name: Beam.Supervisor
    ]

    case Supervisor.start_link(children, opts) do
      {:ok, pid} ->
        # Ensure operator state dir (0700), secret_key_base (0600), and operator.token (0600)
        # exist and are registered with Beam.Redactor immediately on boot.
        {:ok, _} = LocalSession.ensure_initialized()
        {:ok, pid}

      error ->
        error
    end
  end

  @impl true
  def config_change(changed, _new, removed) do
    BeamWeb.Endpoint.config_change(changed, removed)
    :ok
  end

  defp start_recovery_boot? do
    cond do
      Application.get_env(:beam, :skip_recovery_boot, false) == true ->
        false

      match?({:ok, _}, Application.fetch_env(:beam, :start_recovery_boot)) ->
        Application.get_env(:beam, :start_recovery_boot) == true

      true ->
        not repo_uses_sandbox?()
    end
  end

  defp repo_uses_sandbox? do
    Application.get_env(:beam, Beam.Repo, [])[:pool] == Ecto.Adapters.SQL.Sandbox
  end

  defp ensure_repo_dir! do
    case Application.get_env(:beam, Beam.Repo, [])[:database] do
      db when is_binary(db) and db != "" and db != ":memory:" ->
        File.mkdir_p!(Path.dirname(db))

      _ ->
        :ok
    end
  end
end
