defmodule BeamWeb.DashboardLive do
  use BeamWeb, :live_view
  alias Beam.{Events, Monitoring, Runs}
  alias BeamWeb.RunComponents, as: UI

  @titles %{
    overview: "Overview",
    agents: "Agents",
    activity: "Activity",
    usage: "Usage & credits"
  }

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket), do: Phoenix.PubSub.subscribe(Beam.PubSub, "acp:sessions")
    {:ok, assign(socket, subscribed: nil, refreshing: false)}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    action = socket.assigns.live_action

    socket =
      assign(socket,
        active_nav: action,
        page_title: Map.fetch!(@titles, action),
        requested: param(params, "run"),
        selected: param(params, "session"),
        filter: param(params, "status")
      )

    {:noreply, load(socket)}
  end

  defp param(params, key) do
    case params[key] do
      value when is_binary(value) -> value
      _ -> nil
    end
  end

  defp load(socket) do
    recent = Runs.list_runs(limit: 25)

    run =
      case socket.assigns.requested do
        nil ->
          Runs.get_active_run() || List.first(recent)

        id ->
          case Ecto.UUID.cast(id) do
            {:ok, uuid} -> Runs.get_run(uuid)
            :error -> nil
          end
      end

    run_id = run && run.id

    if connected?(socket) and run_id != socket.assigns.subscribed do
      if socket.assigns.subscribed,
        do: Phoenix.PubSub.unsubscribe(Beam.PubSub, Events.run_topic(socket.assigns.subscribed))

      if run_id, do: Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run_id))
    end

    # The authoritative snapshot follows subscription, including on reconnect.
    run = run_id && Runs.get_run(run_id)
    data = Monitoring.for_run(run)
    {active, finished} = Enum.split_with(data.agents, &is_nil(&1.finished_at))

    visible =
      case socket.assigns.filter do
        "active" -> active
        "finished" -> finished
        _ -> data.agents
      end

    options =
      if run && not Enum.any?(recent, &(&1.id == run.id)), do: [run | recent], else: recent

    assign(socket,
      run: run,
      recent: options,
      data: data,
      active: active,
      visible: visible,
      inspector: Enum.find(data.agents, &(&1.id == socket.assigns.selected)),
      subscribed: run_id,
      done: Enum.count(data.tasks, &(&1.status == "completed"))
    )
  end

  @impl true
  def handle_info(:refresh, socket), do: {:noreply, load(assign(socket, refreshing: false))}

  def handle_info({:acp_updated, id}, socket) when id == socket.assigns.subscribed,
    do: refresh(socket)

  def handle_info({type, _}, socket)
      when type in [:run_event, :run_summary_updated, :approvals_updated], do: refresh(socket)

  def handle_info(_, socket), do: {:noreply, socket}

  defp refresh(%{assigns: %{refreshing: true}} = socket), do: {:noreply, socket}

  defp refresh(socket) do
    Process.send_after(self(), :refresh, 150)
    {:noreply, assign(socket, refreshing: true)}
  end

  @impl true
  def handle_event("select_run", %{"run" => id}, socket) when is_binary(id) do
    params = if id == "", do: [], else: [run: id]

    path =
      case socket.assigns.live_action do
        :overview -> ~p"/overview?#{params}"
        :agents -> ~p"/agents?#{params}"
        :activity -> ~p"/activity?#{params}"
        :usage -> ~p"/usage?#{params}"
      end

    {:noreply, push_patch(socket, to: path)}
  end

  defp label(value), do: value |> String.replace("_", " ") |> String.capitalize()
  defp model(nil), do: "Not verified"
  defp model(id), do: UI.planner_label(id)
  defp credits(nil), do: "Not reported"
  defp credits(n), do: UI.format_credits(n)

  defp status(s) do
    cond do
      s.delayed -> "Metering pending"
      is_integer(s.reported) -> credits(s.reported)
      is_integer(s.outstanding) -> credits(s.outstanding) <> " est."
      true -> "Not reported"
    end
  end
end
