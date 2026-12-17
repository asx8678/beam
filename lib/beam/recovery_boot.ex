defmodule Beam.RecoveryBoot do
  @moduledoc """
  Transient boot task (`IMPLEMENTATION_PLAN.md` §2.1, §2.2, M4/M6/M8) that runs
  before `BeamWeb.Endpoint` starts:

  1. Executes `Beam.Recovery.Reconciler.reconcile_all/1` to refresh
     `'active_run_slot'`, release stale worker slot locks, reconcile crashed
     worktrees, reconcile `'uncertain_reconciling'` Opus turns, reconcile
     durable connector fetch receipts, and reconcile accepted PRs.
  2. Boots a `Beam.Runs.RunServer` via `Beam.RunSupervisor.ensure_started/2`
     for every active non-terminal run and notifies recovery cleanly.
  """

  require Logger

  alias Beam.Recovery.Reconciler
  alias Beam.RunSupervisor
  alias Beam.Runs.RunServer

  @doc """
  Returns a transient OTP `Task` child specification for `Beam.Application`.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts \\ []) when is_list(opts) do
    %{
      id: Keyword.get(opts, :id, __MODULE__),
      start: {Task, :start_link, [fn -> run(opts) end]},
      restart: :transient,
      type: :worker
    }
  end

  @doc """
  Runs crash reconciliation across all persisted runs and ensures active
  non-terminal runs are started under `Beam.RunSupervisor`.
  """
  @spec run(keyword()) :: {:ok, map()} | {:error, term()}
  def run(opts \\ []) when is_list(opts) do
    boot_runs? = Keyword.get(opts, :boot_runs, true)

    with {:ok, summary} <- Reconciler.reconcile_all(opts) do
      booted =
        if boot_runs? do
          boot_active_runs(summary.active_run_ids, opts)
        else
          []
        end

      {:ok, %{reconcile: summary, booted_runs: booted}}
    end
  end

  defp boot_active_runs(run_ids, opts) do
    ensure_started_fn = Keyword.get(opts, :ensure_started_fn)
    notify_recovery_fn = Keyword.get(opts, :notify_recovery_fn)

    Enum.map(run_ids, fn run_id ->
      res = start_run_server(run_id, ensure_started_fn, opts)

      if match?({:ok, _}, res) do
        safe_notify_recovery(run_id, notify_recovery_fn, opts)
      end

      {run_id, res}
    end)
  end

  defp start_run_server(run_id, custom_fn, opts) when is_function(custom_fn, 2) do
    custom_fn.(run_id, opts)
  end

  defp start_run_server(run_id, nil, opts) do
    if Code.ensure_loaded?(RunSupervisor) and
         function_exported?(RunSupervisor, :ensure_started, 2) and
         not is_nil(Process.whereis(RunSupervisor)) do
      try do
        RunSupervisor.ensure_started(run_id, opts)
      catch
        :exit, reason ->
          Logger.warning("RecoveryBoot failed to start RunServer for #{run_id}: #{inspect(reason)}")
          {:error, reason}
      end
    else
      {:skipped, :run_supervisor_not_started}
    end
  end

  defp safe_notify_recovery(run_id, custom_fn, opts) when is_function(custom_fn, 2) do
    _ = custom_fn.(run_id, opts)
    :ok
  rescue
    _ -> :ok
  end

  defp safe_notify_recovery(run_id, nil, opts) do
    if Code.ensure_loaded?(RunServer) and function_exported?(RunServer, :notify_recovery, 2) do
      try do
        _ = RunServer.notify_recovery(run_id, opts)
        :ok
      catch
        :exit, _ -> :ok
      end
    else
      :ok
    end
  rescue
    _ -> :ok
  end
end
