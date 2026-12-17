defmodule Beam.RunSupervisor do
  @moduledoc """
  `DynamicSupervisor` owning per-run `Beam.Runs.RunServer` processes
  (`restart: :transient`) (`IMPLEMENTATION_PLAN.md` §2.1).

  Provides the cross-worker `ensure_started/2` contract invoked by
  `Beam.Runs` and `Beam.RecoveryBoot`.
  """

  use DynamicSupervisor

  alias Beam.Runs.RunServer

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    sup_opts = if name, do: [name: name], else: []
    DynamicSupervisor.start_link(__MODULE__, opts, sup_opts)
  end

  @impl true
  def init(_opts) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  @doc """
  Ensures a `Beam.Runs.RunServer` is running for `run_id` under
  `Beam.RunSupervisor` (or `opts[:supervisor]`), returning `{:ok, pid}`
  idempotently if already running.
  """
  @spec ensure_started(String.t(), keyword()) :: {:ok, pid()} | {:error, term()}
  def ensure_started(run_id, opts \\ []) when is_binary(run_id) and is_list(opts) do
    supervisor = Keyword.get(opts, :supervisor, __MODULE__)
    child_opts = Keyword.delete(opts, :supervisor)

    case RunServer.whereis(run_id) do
      pid when is_pid(pid) ->
        {:ok, pid}

      nil ->
        child_spec = %{
          id: {RunServer, run_id},
          start: {RunServer, :start_link, [run_id, child_opts]},
          restart: :transient,
          shutdown: 10_000,
          type: :worker
        }

        case DynamicSupervisor.start_child(supervisor, child_spec) do
          {:ok, pid} -> {:ok, pid}
          {:ok, pid, _info} -> {:ok, pid}
          {:error, {:already_started, pid}} -> {:ok, pid}
          :ignore -> {:error, :run_not_found}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  @doc "Stops a supervised `RunServer` by `run_id` or `pid`."
  @spec stop_run(Supervisor.supervisor(), String.t() | pid()) :: :ok | {:error, :not_found}
  def stop_run(supervisor \\ __MODULE__, pid_or_run_id)

  def stop_run(supervisor, pid) when is_pid(pid) do
    DynamicSupervisor.terminate_child(supervisor, pid)
  end

  def stop_run(supervisor, run_id) when is_binary(run_id) do
    case RunServer.whereis(run_id) do
      nil -> :ok
      pid -> DynamicSupervisor.terminate_child(supervisor, pid)
    end
  end

  @doc "Lists PIDs of all currently supervised `RunServer` processes."
  @spec which_runs(Supervisor.supervisor()) :: [pid()]
  def which_runs(supervisor \\ __MODULE__) do
    supervisor
    |> DynamicSupervisor.which_children()
    |> Enum.flat_map(fn
      {_, pid, _, _} when is_pid(pid) -> [pid]
      _ -> []
    end)
  end

  @doc "Returns the count of active supervised `RunServer` processes."
  @spec count_runs(Supervisor.supervisor()) :: non_neg_integer()
  def count_runs(supervisor \\ __MODULE__) do
    DynamicSupervisor.count_children(supervisor)[:active] || 0
  end
end
