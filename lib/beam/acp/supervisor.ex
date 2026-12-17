defmodule Beam.ACP.Supervisor do
  @moduledoc """
  `DynamicSupervisor` owning ephemeral ACP session processes (`KiroPort` or `FakePeer`).

  Every child spec produced by this supervisor unconditionally enforces
  `restart: :temporary` so OTP never auto-restarts a crashed ACP session
  (preventing silent Opus spend or uncontrolled re-execution).
  """

  use DynamicSupervisor

  alias Beam.ACP.Client
  alias Beam.ACP.Client.{Capabilities, SessionSpec}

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
  Builds a `DynamicSupervisor` child spec enforcing `restart: :temporary`.
  """
  @spec child_spec_for(module(), SessionSpec.t(), keyword()) :: Supervisor.child_spec()
  def child_spec_for(adapter, %SessionSpec{} = spec, opts \\ [])
      when is_atom(adapter) and is_list(opts) do
    sanitized_opts = Keyword.delete(opts, :restart)

    %{
      id: {adapter, spec.session_id || make_ref()},
      start: {adapter, :start_link, [spec, sanitized_opts]},
      restart: :temporary,
      shutdown: Keyword.get(opts, :shutdown, 10_000),
      type: :worker
    }
  end

  @doc """
  Starts an ACP session worker child under `supervisor` with `restart: :temporary`
  without running the capability probe yet.
  """
  @spec start_child(Supervisor.supervisor(), module(), SessionSpec.t(), keyword()) ::
          DynamicSupervisor.on_start_child()
  def start_child(supervisor \\ __MODULE__, adapter, %SessionSpec{} = spec, opts \\ []) do
    child_spec = child_spec_for(adapter, spec, opts)
    DynamicSupervisor.start_child(supervisor, child_spec)
  end

  @doc """
  Starts and probes an ACP session under `supervisor` using the configured or
  explicitly provided adapter. On probe failure, immediately stops and cleans up
  the temporary child.
  """
  @spec start_session(Supervisor.supervisor(), SessionSpec.t(), keyword()) ::
          {:ok, pid(), Capabilities.t()} | {:error, term()}
  def start_session(supervisor \\ __MODULE__, %SessionSpec{} = spec, opts \\ []) do
    adapter = Client.adapter(opts)
    timeout_ms = Keyword.get(opts, :initialize_timeout_ms, spec.initialize_timeout_ms)

    case start_child(supervisor, adapter, spec, opts) do
      {:ok, pid} ->
        case adapter.probe_capabilities(pid, timeout_ms) do
          {:ok, %Capabilities{} = caps} ->
            {:ok, pid, caps}

          {:error, reason} ->
            safe_stop(adapter, supervisor, pid, :probe_failed)
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Terminates a supervised ACP session child.
  """
  @spec terminate_session(Supervisor.supervisor(), pid()) :: :ok | {:error, :not_found}
  def terminate_session(supervisor \\ __MODULE__, pid) when is_pid(pid) do
    DynamicSupervisor.terminate_child(supervisor, pid)
  end

  @doc """
  Returns PIDs of currently active ACP session children.
  """
  @spec which_sessions(Supervisor.supervisor()) :: [pid()]
  def which_sessions(supervisor \\ __MODULE__) do
    supervisor
    |> DynamicSupervisor.which_children()
    |> Enum.flat_map(fn
      {_, pid, _, _} when is_pid(pid) -> [pid]
      _ -> []
    end)
  end

  @doc """
  Returns the count of active ACP session children.
  """
  @spec count_sessions(Supervisor.supervisor()) :: non_neg_integer()
  def count_sessions(supervisor \\ __MODULE__) do
    DynamicSupervisor.count_children(supervisor)[:active] || 0
  end

  defp safe_stop(adapter, supervisor, pid, reason) do
    try do
      adapter.stop_session(pid, reason)
    catch
      _, _ -> :ok
    end

    try do
      DynamicSupervisor.terminate_child(supervisor, pid)
    catch
      _, _ -> :ok
    end

    :ok
  end
end
