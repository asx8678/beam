defmodule Beam.Workers.Supervisor do
  @moduledoc """
  `DynamicSupervisor` owning ephemeral per-attempt `Beam.Workers.WorkerServer`
  processes (`IMPLEMENTATION_PLAN.md` §2.1, §2.2).

  Every child spec unconditionally enforces `restart: :temporary` so OTP never
  blindly restarts a crashed worker (preventing silent Opus spend or reuse of
  a dirty Git worktree before `Beam.Recovery.Reconciler` cleans it).
  """

  use DynamicSupervisor

  alias Beam.Workers.WorkerServer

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
  Builds a child spec for `WorkerServer` strictly enforcing `restart: :temporary`.
  """
  @spec child_spec_for(String.t(), keyword()) :: Supervisor.child_spec()
  def child_spec_for(attempt_id, opts \\ []) when is_binary(attempt_id) and is_list(opts) do
    sanitized_opts = Keyword.delete(opts, :restart)

    %{
      id: {WorkerServer, attempt_id},
      start: {WorkerServer, :start_link, [attempt_id, sanitized_opts]},
      restart: :temporary,
      shutdown: Keyword.get(opts, :shutdown, 15_000),
      type: :worker
    }
  end

  @doc """
  Starts a temporary `WorkerServer` for `attempt_id` under `supervisor`.
  """
  @spec start_worker(Supervisor.supervisor(), String.t(), keyword()) ::
          DynamicSupervisor.on_start_child()
  def start_worker(supervisor \\ __MODULE__, attempt_id, opts \\ [])
      when is_binary(attempt_id) and is_list(opts) do
    DynamicSupervisor.start_child(supervisor, child_spec_for(attempt_id, opts))
  end

  @doc """
  Terminates a supervised worker process.
  """
  @spec stop_worker(Supervisor.supervisor(), pid()) :: :ok | {:error, :not_found}
  def stop_worker(supervisor \\ __MODULE__, pid) when is_pid(pid) do
    DynamicSupervisor.terminate_child(supervisor, pid)
  end

  @doc """
  Returns PIDs of currently active worker children.
  """
  @spec which_workers(Supervisor.supervisor()) :: [pid()]
  def which_workers(supervisor \\ __MODULE__) do
    supervisor
    |> DynamicSupervisor.which_children()
    |> Enum.flat_map(fn
      {_, pid, _, _} when is_pid(pid) -> [pid]
      _ -> []
    end)
  end

  @doc """
  Returns the count of active worker children.
  """
  @spec count_workers(Supervisor.supervisor()) :: non_neg_integer()
  def count_workers(supervisor \\ __MODULE__) do
    DynamicSupervisor.count_children(supervisor)[:active] || 0
  end
end
