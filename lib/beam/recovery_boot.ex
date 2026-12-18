defmodule Beam.RecoveryBoot do
  @moduledoc """
  Synchronous OTP boot barrier (`GenServer`, `IMPLEMENTATION_PLAN.md` §2.1, §2.2,
  M4/M6/M8) started strictly BEFORE `BeamWeb.Endpoint`:

  1. Executes `Beam.Recovery.Reconciler.reconcile_all/1` synchronously inside
     `init/1` to refresh `'active_run_slot'`, release stale worker slot locks,
     reconcile crashed worktrees, reconcile `'uncertain_reconciling'` /
     orphaned `'reserved'` Opus turns, reconcile durable connector fetch
     receipts, and reconcile accepted PRs.
  2. Boots a `Beam.Runs.RunServer` via `Beam.RunSupervisor.ensure_started/2`
     for every active non-terminal run and notifies recovery cleanly.
  3. Signals `Beam.Scheduler.enable_ticks/1` only AFTER reconciliation and
     run-server boot finish.
  4. Fails OTP boot (`{:stop, reason}`) if reconciliation returns `{:error, reason}`
     so `BeamWeb.Endpoint` never serves traffic over unreconciled state.
  """

  use GenServer

  require Logger

  alias Beam.Recovery.Reconciler
  alias Beam.Repo
  alias Beam.RunSupervisor
  alias Beam.Runs.RunServer
  alias Beam.Scheduler
  alias Beam.Schemas.Validations

  @doc """
  Starts `Beam.RecoveryBoot`, executing recovery synchronously in `init/1`.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) when is_list(opts) do
    name = Keyword.get(opts, :name, __MODULE__)
    gen_opts = if name, do: [name: name], else: []
    GenServer.start_link(__MODULE__, opts, gen_opts)
  end

  @doc """
  Returns a synchronous `GenServer` child specification for `Beam.Application`.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts \\ []) when is_list(opts) do
    %{
      id: Keyword.get(opts, :id, __MODULE__),
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      type: :worker
    }
  end

  @doc """
  Returns the completed boot reconciliation summary from a running `RecoveryBoot`.
  """
  @spec status(GenServer.server()) :: map()
  def status(server \\ __MODULE__) do
    GenServer.call(server, :status)
  end

  @impl true
  def init(opts) do
    repo = Keyword.get(opts, :repo, Repo)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    if is_pid(dynamic_repo) do
      repo.put_dynamic_repo(dynamic_repo)
    end

    case run(opts) do
      {:ok, result} ->
        if Keyword.get(opts, :enable_scheduler_ticks, true) do
          signal_scheduler_ready(opts)
        end

        {:ok,
         %{
           status: :ready,
           result: result,
           completed_at: Validations.utc_now_usec()
         }}

      {:error, reason} ->
        Logger.error(
          "RecoveryBoot failed during synchronous boot reconciliation: #{inspect(reason)}"
        )

        {:stop, reason}
    end
  end

  @impl true
  def handle_call(:status, _from, state) do
    {:reply, state, state}
  end

  @doc """
  Runs crash reconciliation across all persisted runs and ensures active
  non-terminal runs are started under `Beam.RunSupervisor`.
  """
  @spec run(keyword()) :: {:ok, map()} | {:error, term()}
  def run(opts \\ []) when is_list(opts) do
    repo = Keyword.get(opts, :repo, Repo)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    with_optional_dynamic_repo(repo, dynamic_repo, fn ->
      boot_runs? = Keyword.get(opts, :boot_runs, true)
      reconcile_fn = Keyword.get(opts, :reconcile_fn, &Reconciler.reconcile_all/1)

      with {:ok, summary} <- reconcile_fn.(opts) do
        Beam.ACP.Tracker.recover(repo)
        booted =
          if boot_runs? do
            boot_active_runs(summary.active_run_ids, opts)
          else
            []
          end

        {:ok, %{reconcile: summary, booted_runs: booted}}
      end
    end)
  end

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) when is_pid(dynamic_pid) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end

  defp signal_scheduler_ready(opts) do
    case Keyword.get(opts, :enable_ticks_fn) do
      fun when is_function(fun, 0) ->
        fun.()

      _ ->
        scheduler = Keyword.get(opts, :scheduler, Scheduler)

        if scheduler_alive?(scheduler) do
          Scheduler.enable_ticks(scheduler)
        else
          :ok
        end
    end
  end

  defp scheduler_alive?(pid) when is_pid(pid), do: Process.alive?(pid)
  defp scheduler_alive?(name) when is_atom(name), do: not is_nil(Process.whereis(name))
  defp scheduler_alive?(_), do: false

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
          Logger.warning(
            "RecoveryBoot failed to start RunServer for #{run_id}: #{inspect(reason)}"
          )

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
