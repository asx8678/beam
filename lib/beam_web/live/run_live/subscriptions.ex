defmodule BeamWeb.RunLive.Subscriptions do
  @moduledoc false
  alias BeamWeb.RunLive.RequestIds
  alias BeamWeb.RunLive.Snapshot
  alias Beam.Events
  alias Beam.Schemas.RunEvent
  alias BeamWeb.RunComponents
  use BeamWeb, :html
  import Phoenix.LiveView

  def mount(%{"id" => run_id}, _session, socket) do
    # Subscribe BEFORE reading SQLite snapshot so events emitted during the read
    # window are never missed (§2.3). NavHooks already manages approvals/runs_index topics.
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run_id))
    end

    case Snapshot.load_full_run_assigns(run_id) do
      {:ok, run_assigns} ->
        socket =
          socket
          |> assign(:page_title, "Run #{RunComponents.short_sha(run_id)}")
          |> assign(:active_nav, :current_run)
          |> assign(:view_mode, "list")
          |> assign(:selected_task_id, nil)
          |> assign(:selected_task, nil)
          |> assign(:selected_task_artifacts, [])
          |> assign(:show_snapshot_form, false)
          |> assign(:older_events, nil)
          |> assign(:show_all_events, false)
          |> assign(:events_open?, false)
          |> assign(:escalations_open?, false)
          |> assign(:correction_note, "")
          |> assign(:snapshot_form, %{"name" => "", "source_ref" => "", "notes" => ""})
          |> assign(:control_request_ids, RequestIds.fresh_control_request_ids())
          |> Snapshot.apply_run_assigns(run_assigns)

        {:ok, socket}

      {:error, :run_not_found} ->
        {:ok,
         socket
         |> put_flash(:error, "Run not found.")
         |> push_navigate(to: ~p"/runs/new")}
    end
  end

  def handle_params(params, _uri, socket) do
    view_mode = if Map.get(params, "view") == "graph", do: "graph", else: "list"
    task_param = Map.get(params, "task")

    {:noreply,
     socket
     |> assign(:view_mode, view_mode)
     |> Snapshot.select_task_by_param(task_param)}
  end

  # ---------------------------------------------------------------------------
  # PubSub Handlers & Reconnect / Missed-Event Catch-Up (§2.3)
  # ---------------------------------------------------------------------------

  def handle_info({:run_event, %RunEvent{run_id: id, seq: seq}}, socket) do
    if id == socket.assigns.run.id and seq > socket.assigns.last_applied_seq do
      # Apply committed state before a subsequent render. The snapshot advances the
      # cursor past any queued notifications already covered by this read.
      {:noreply, Snapshot.reload_full_snapshot(socket)}
    else
      {:noreply, socket}
    end
  end

  def handle_info({:approvals_updated, info}, socket) do
    run_id = socket.assigns.run.id

    cond do
      not is_map(info) or info[:run_id] != run_id ->
        {:noreply, socket}

      is_integer(info[:seq]) and info[:seq] <= socket.assigns.last_applied_seq ->
        {:noreply, socket}

      true ->
        {:noreply, Snapshot.reload_full_snapshot(socket)}
    end
  end

  def handle_info(_other, socket), do: {:noreply, socket}
end
