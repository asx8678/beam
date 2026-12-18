defmodule BeamWeb.NavHooks do
  @moduledoc """
  Shared LiveView `on_mount` hook keeping persistent top-navigation assigns live
  across all authenticated operator screens (`SetupLive`, `NewRunLive`,
  `RunLive`, `PermissionsLive`, `ReviewLive`, and `HistoryLive`).

  Managed assigns:
  - `:pending_approvals_count` — live count of non-expired pending approvals.
  - `:active_run_summary` — strictly the active non-terminal `%Run{}` (or `nil` when idle).
  - `:viewed_run_summary` — the `%Run{}` for the currently viewed `params["id"]` route (or `nil`).
  - `:nav_run_summary` — resolved navigation target (`active_run || viewed_run || latest_run`)
    so `Current Run` and `Review` remain navigable even after a run reaches a terminal status.
  - `:nav_viewed_run_id` — currently viewed run ID from route params (or `nil`).
  - `:nav_hooks_subscribed?` — `true` once subscribed to `Events.approvals_topic/0`
    and `Events.runs_index_topic/0` on the connected WebSocket.
  """

  import Ecto.Query
  import Phoenix.Component, only: [assign: 3]
  import Phoenix.LiveView, only: [attach_hook: 4, connected?: 1]

  alias Beam.{Events, Repo, Runs}
  alias Beam.Schemas.{PendingDecision, Run}

  @doc """
  Subscribes connected LiveViews to `approvals:pending` and `runs:index`,
  populates initial navigation assigns, and attaches non-blocking `:handle_info`
  and `:handle_params` hooks that return `{:cont, socket}`.
  """
  def on_mount(:load_nav_state, params, _session, socket) do
    viewed_run_id = extract_run_id(params)
    subscribed? = maybe_subscribe(socket)

    socket =
      socket
      |> assign(:nav_hooks_subscribed?, subscribed?)
      |> assign(:nav_last_approval_key, nil)
      |> assign(:nav_last_run_summary_key, nil)
      |> assign(:nav_viewed_run_id, viewed_run_id)
      |> then(fn s ->
        if connected?(s) do
          refresh_nav_assigns(s, viewed_run_id)
        else
          s
          |> assign(:pending_approvals_count, 0)
          |> assign(:active_run_summary, nil)
          |> assign(:viewed_run_summary, nil)
          |> assign(:nav_run_summary, nil)
        end
      end)
      |> attach_hook(:beam_nav_info, :handle_info, &handle_nav_info/2)
      |> attach_hook(:beam_nav_params, :handle_params, &handle_nav_params/3)

    {:cont, socket}
  end

  @doc """
  Refreshes `:pending_approvals_count`, `:active_run_summary`,
  `:viewed_run_summary`, and `:nav_run_summary` on `socket`.
  """
  @spec refresh_nav_assigns(Phoenix.LiveView.Socket.t(), String.t() | :keep | nil) ::
          Phoenix.LiveView.Socket.t()
  def refresh_nav_assigns(socket, viewed_run_id \\ :keep) do
    resolved_viewed_id =
      case viewed_run_id do
        :keep -> socket.assigns[:nav_viewed_run_id]
        id -> normalize_id(id)
      end

    socket
    |> assign(:pending_approvals_count, safe_pending_approvals_count())
    |> refresh_run_nav_assigns(resolved_viewed_id)
  end

  # ---------------------------------------------------------------------------
  # Attached Lifecycle Hooks
  # ---------------------------------------------------------------------------

  defp handle_nav_info({:approvals_updated, payload}, socket) do
    key = event_dedup_key(payload)

    if not is_nil(key) and key == socket.assigns[:nav_last_approval_key] do
      {:cont, socket}
    else
      socket =
        socket
        |> assign(:nav_last_approval_key, key)
        |> assign(:pending_approvals_count, safe_pending_approvals_count())

      {:cont, socket}
    end
  end

  defp handle_nav_info({:run_summary_updated, payload}, socket) do
    key = event_dedup_key(payload)

    if not is_nil(key) and key == socket.assigns[:nav_last_run_summary_key] do
      {:cont, socket}
    else
      socket =
        socket
        |> assign(:nav_last_run_summary_key, key)
        |> refresh_run_nav_assigns(socket.assigns[:nav_viewed_run_id])

      {:cont, socket}
    end
  end

  defp handle_nav_info(_other, socket), do: {:cont, socket}

  defp handle_nav_params(params, _uri, socket) do
    viewed_run_id = extract_run_id(params)

    if not connected?(socket) or viewed_run_id == socket.assigns[:nav_viewed_run_id] do
      {:cont, assign(socket, :nav_viewed_run_id, viewed_run_id)}
    else
      {:cont, refresh_run_nav_assigns(socket, viewed_run_id)}
    end
  end

  # ---------------------------------------------------------------------------
  # Internal Queries & Resolution
  # ---------------------------------------------------------------------------

  defp refresh_run_nav_assigns(socket, viewed_run_id) do
    active_run = safe_active_run()

    viewed_run =
      cond do
        is_nil(viewed_run_id) ->
          nil

        match?(%Run{id: ^viewed_run_id}, active_run) ->
          active_run

        true ->
          safe_get_run(viewed_run_id)
      end

    nav_run = active_run || viewed_run || safe_latest_run()

    socket
    |> assign(:nav_viewed_run_id, viewed_run_id)
    |> assign(:active_run_summary, active_run)
    |> assign(:viewed_run_summary, viewed_run)
    |> assign(:nav_run_summary, nav_run)
  end

  defp maybe_subscribe(socket) do
    if connected?(socket) and Process.whereis(Beam.PubSub) != nil do
      Phoenix.PubSub.subscribe(Beam.PubSub, Events.approvals_topic())
      Phoenix.PubSub.subscribe(Beam.PubSub, Events.runs_index_topic())
      true
    else
      false
    end
  end

  defp event_dedup_key(%{run_id: run_id, seq: seq}) when is_binary(run_id) and is_integer(seq),
    do: {run_id, seq}

  defp event_dedup_key(_), do: nil

  defp extract_run_id(%{"id" => id}), do: normalize_id(id)
  defp extract_run_id(_), do: nil

  defp normalize_id(id) when is_binary(id) do
    case String.trim(id) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp normalize_id(_), do: nil

  defp safe_pending_approvals_count do
    now = DateTime.utc_now()

    PendingDecision
    |> where([d], d.status == "pending" and (is_nil(d.expires_at) or d.expires_at > ^now))
    |> Repo.aggregate(:count)
  rescue
    _ -> 0
  catch
    :exit, _ -> 0
  end

  defp safe_active_run do
    case Runs.get_active_run() do
      %Run{status: status} = run ->
        if status in Run.active_statuses(), do: run, else: nil

      _ ->
        nil
    end
  rescue
    _ -> nil
  catch
    :exit, _ -> nil
  end

  defp safe_get_run(run_id) when is_binary(run_id) do
    Runs.get_run(run_id)
  rescue
    _ -> nil
  catch
    :exit, _ -> nil
  end

  defp safe_get_run(_), do: nil

  defp safe_latest_run do
    Runs.list_runs(limit: 1) |> List.first()
  rescue
    _ -> nil
  catch
    :exit, _ -> nil
  end
end
