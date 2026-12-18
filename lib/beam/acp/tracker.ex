defmodule Beam.ACP.Tracker do
  @moduledoc """
  A short-lived observer per workflow launch. Monitors both owner and peer, so a
  killed caller doesn't leave a permanently active session. Only fixed activity
  labels, never prompt bytes or arbitrary exception messages, cross the boundary.
  """
  use GenServer
  import Ecto.Query, only: [from: 2, where: 3]
  alias Beam.Repo
  alias Beam.Schemas.{ACPSession, CreditLedgerEntry, Run, Validations}
  require Logger

  def launch(%{run_id: run_id, role: role} = spec, adapter, opts)
      when is_binary(run_id) and role != :preflight do
    observer = start_observer(spec, adapter, opts)
    try do
      case adapter.start_session(spec, opts) do
        {:ok, peer, caps} = result ->
          call(observer, {:bind, peer, safe_id(caps.session_id)})
          result
        {:error, _} = error ->
          call(observer, {:finish, "failed", "Launch failed"})
          error
      end
    catch
      kind, reason ->
        call(observer, {:finish, "failed", "Launch interrupted"})
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end
  def launch(spec, adapter, opts), do: adapter.start_session(spec, opts)

  defp start_observer(spec, adapter, opts) do
    db = Keyword.get(opts, :dynamic_repo) || Repo.get_dynamic_repo()
    case GenServer.start(__MODULE__, {self(), db, spec, adapter}) do
      {:ok, observer} -> observer
      _ -> nil
    end
  end

  defp lookup(peer) do
    case Registry.lookup(Beam.RunRegistry, {__MODULE__, peer}) do
      [{observer, id}] -> {observer, id}
      [] -> {nil, nil}
    end
  rescue
    ArgumentError -> {nil, nil}
  end
  def id(peer), do: elem(lookup(peer), 1)
  defp observer(peer), do: elem(lookup(peer), 0)
  defp call(nil, _), do: :ok
  defp call(pid, msg) do
    GenServer.call(pid, msg)
  catch
    :exit, _ -> :ok
  end

  def update(peer, status, activity, attrs \\ %{}), do: call(observer(peer), {:update, status, activity, attrs})
  def stop(peer, reason), do: call(observer(peer), {:stop, reason})

  def failed(peer, reason) do
    {status, message} = case reason do
      r when r in [:cancelled, :session_stopped, :session_closed] -> {"cancelled", "Cancelled"}
      r when r in [:timeout, :idle_timeout, :turn_timeout, :idle_stream_timeout, :turn_hard_timeout] -> {"timed_out", "Response timed out"}
      {:throttled, _, _} -> {"throttled", "Provider rate limit"}
      _ -> {"failed", "Prompt failed"}
    end
    update(peer, status, message)
  end

  def observe(peer, request) do
    if watcher = observer(peer) do
      callback = request.stream_callback
      # Classify in the adapter process and bound mailbox traffic even for token streams.
      clock = :atomics.new(1, signed: true)
      :atomics.put(clock, 1, System.monotonic_time(:millisecond) - 1000)
      %{request | stream_callback: fn event ->
        now = System.monotonic_time(:millisecond)
        if now - :atomics.get(clock, 1) >= 1000 do
          :atomics.put(clock, 1, now)
          send(watcher, {:activity, label(event)})
        end
        if is_function(callback, 1), do: callback.(event)
      end}
    else
      request
    end
  end

  defp label(%{"params" => %{"update" => %{"sessionUpdate" => kind} = update}})
       when kind in ["tool_call", "tool_call_update"] do
    case update["kind"] do
      "read" -> "Reading files"
      "edit" -> "Editing files"
      "search" -> "Searching workspace"
      "execute" -> "Running a command"
      "fetch" -> "Fetching information"
      _ -> "Tool activity"
    end
  end
  defp label(%{"params" => %{"update" => %{"sessionUpdate" => "plan"}}}), do: "Updating plan"
  defp label(_), do: "Receiving response"

  defp safe_id(id) when is_binary(id) do
    if byte_size(id) <= 200 and Regex.match?(~r/\A[a-zA-Z0-9_.:-]+\z/, id), do: Beam.Redactor.redact(id)
  end
  defp safe_id(_), do: nil

  @impl true
  def init({owner, db, spec, adapter}) do
    Repo.put_dynamic_repo(db)
    Process.monitor(owner)
    with {:ok, run_id} <- Ecto.UUID.cast(spec.run_id), %Run{} = run <- Repo.get(Run, run_id) do
      now = Validations.utc_now_usec()
      row = %ACPSession{id: Validations.uuid7(), run_id: run_id, launch_id: safe_id(spec.session_id),
        task_id: spec.task_id, attempt_id: spec.attempt_id, role: to_string(spec.role),
        adapter: if(adapter == Beam.ACP.KiroPort, do: "Kiro CLI", else: "Test adapter"),
        plan_revision: run.current_plan_revision, budget_reservation_id: spec.metadata[:reservation_id],
        started_at: now, updated_at: now, status: "starting", activity: "Starting session",
        timeline: [entry(now, "Starting session")]}
      Repo.transaction(fn ->
        Repo.insert!(row)
        claim_hold(row)
      end, mode: :immediate)
      notify(row)
      {:ok, row}
    else
      _ -> :ignore
    end
  rescue
    e ->
      Logger.warning("ACP tracking unavailable: #{inspect(e.__struct__)}")
      :ignore
  end

  # Workers and reserved turns have holds before their ACP process is spawned.
  defp claim_hold(row) do
    holds = from c in CreditLedgerEntry, where: c.run_id == ^row.run_id and c.entry_kind == "estimate_hold" and is_nil(c.acp_session_id) and c.metering_state != "reported_final"
    cond do
      row.budget_reservation_id -> Repo.update_all(where(holds, [c], c.budget_reservation_id == ^row.budget_reservation_id), set: [acp_session_id: row.id])
      row.attempt_id && row.role != "reviewer" -> Repo.update_all(where(holds, [c], c.attempt_id == ^row.attempt_id and is_nil(c.budget_reservation_id)), set: [acp_session_id: row.id])
      true -> :ok
    end
  end

  @impl true
  def handle_call({:bind, peer, provider}, _, row) do
    Registry.register(Beam.RunRegistry, {__MODULE__, peer}, row.id)
    Process.monitor(peer)
    {:reply, :ok, record(row, "connected", "Session connected", %{provider_id: provider})}
  end
  def handle_call({:update, status, message, attrs}, _, row), do: {:reply, :ok, record(row, status, message, attrs)}
  def handle_call({:stop, reason}, from, row) do
    {status, message} = cond do
      row.status in ["failed", "cancelled", "timed_out", "throttled", "blocked"] -> {row.status, row.activity}
      reason == :cancelled or row.status == "cancelling" -> {"cancelled", "Cancelled"}
      row.status == "returned" -> {"completed", "Completed"}
      true -> {"stopped", "Stopped without a completed turn"}
    end
    handle_call({:finish, status, message}, from, row)
  end
  def handle_call({:finish, status, message}, _, row) do
    {:stop, :normal, :ok, record(row, status, message, %{finished_at: Validations.utc_now_usec()})}
  end

  @impl true
  def handle_info({:activity, message}, %{status: "running"} = row) do
    {:noreply, record(row, "running", message, %{})}
  end
  def handle_info({:activity, _}, row), do: {:noreply, row}
  def handle_info({:DOWN, _, :process, _, _}, row) do
    # A peer may close just before its caller receives the timeout/error reply.
    Process.send_after(self(), :orphan, 200)
    {:noreply, row}
  end
  def handle_info(:orphan, row) do
    {status, label} = case row.status do
      "cancelling" -> {"cancelled", "Cancelled"}
      s when s in ["cancelled", "timed_out", "throttled", "failed"] -> {s, row.activity}
      _ -> {"crashed", "Session interrupted"}
    end
    {:stop, :normal, record(row, status, label, %{finished_at: Validations.utc_now_usec()})}
  end

  defp entry(now, label), do: %{"at" => DateTime.to_iso8601(now), "label" => label}
  defp record(row, status, label, attrs) do
    now = Validations.utc_now_usec()
    timeline = if row.activity == label, do: row.timeline, else: Enum.take([entry(now, label) | row.timeline], 48)
    changes = Map.merge(attrs, %{status: status, activity: label, updated_at: now, timeline: timeline})
    updated = Repo.update!(Ecto.Changeset.change(row, changes))
    notify(updated)
    updated
  rescue
    e ->
      Logger.warning("ACP activity persistence failed: #{inspect(e.__struct__)}")
      row
  end

  def notify(row) do
    Phoenix.PubSub.broadcast(Beam.PubSub, "acp:sessions", {:acp_updated, row.run_id})
    Phoenix.PubSub.broadcast(Beam.PubSub, "acp:#{row.run_id}", {:acp_updated, row.run_id})
  end

  def recover(repo) do
    now = Validations.utc_now_usec()
    repo.update_all(from(s in ACPSession, where: is_nil(s.finished_at)),
      set: [status: "interrupted", activity: "Interrupted by restart", updated_at: now, finished_at: now])
  end
end
