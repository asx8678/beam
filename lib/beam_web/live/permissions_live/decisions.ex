defmodule BeamWeb.PermissionsLive.Decisions do
  @moduledoc false
  alias BeamWeb.PermissionsLive.Fetch
  alias BeamWeb.PermissionsLive.Inbox
  alias BeamWeb.PermissionsLive.Presentation

  import BeamWeb.RunComponents, only: [short_id: 1, format_reason: 1]
  alias Beam.Approvals
  alias Beam.Auth
  alias Beam.Runs
  alias Beam.Schemas.Validations
  alias BeamWeb.Auth, as: WebAuth
  alias BeamWeb.NavHooks
  use BeamWeb, :html
  import Phoenix.LiveView

  def mount(_params, _session, socket) do
    {:ok,
     socket
     |> assign(:page_title, "Test Permissions")
     |> assign(:active_nav, :permissions)
     |> assign(:scope, :all)
     |> assign(:run_id, nil)
     |> assign(:run, nil)
     |> assign(:project, nil)
     |> assign(:run_not_found?, false)
     |> assign(:subscribed_topics, MapSet.new())
     |> assign(:pending_decisions, [])
     |> assign(:blocked_decisions, [])
     |> assign(:history_decisions, [])
     |> assign(:runs_by_id, %{})
     |> assign(:projects_by_id, %{})
     |> assign(:tasks_by_id, %{})
     |> assign(:external_actions_by_decision_id, %{})
     |> assign(:request_ids, %{})
     |> assign(:decision_notes, %{})
     |> assign(:open_bindings, MapSet.new())
     |> assign(:last_reloaded_event_key, nil)
     |> assign(:now_utc, DateTime.utc_now())
     |> assign(:snapshot_target_run_id, nil)
     |> assign(:snapshot_target_decision_id, nil)
     |> assign(:snapshot_request_id, Validations.uuid7())
     |> assign(:snapshot_scroll_trigger, "")
     |> assign(:snapshot_form, Presentation.default_snapshot_form())}
  end

  def handle_params(params, _uri, socket) do
    {scope, run_id} =
      case {socket.assigns.live_action, params["id"]} do
        {:run, id} when is_binary(id) and id != "" -> {{:run, id}, id}
        _ -> {:all, nil}
      end

    socket =
      socket
      |> assign(:scope, scope)
      |> assign(:run_id, run_id)
      |> Inbox.ensure_subscriptions(run_id)
      |> Inbox.load_permissions_state()

    {:noreply, socket}
  end

  def handle_event("submit_decision", params, socket) do
    case params["action"] do
      "fetch_once" ->
        handle_decision_action(:fetch_once, params, socket)

      "approve_once" ->
        handle_decision_action(:approve_once, params, socket)

      "deny" ->
        handle_decision_action(:deny, params, socket)

      _ ->
        handle_event("update_decision_note", params, socket)
    end
  end

  def handle_event("fetch_once", params, socket) do
    handle_decision_action(:fetch_once, params, socket)
  end

  def handle_event("approve_once", params, socket) do
    handle_decision_action(:approve_once, params, socket)
  end

  def handle_event("deny", params, socket) do
    handle_decision_action(:deny, params, socket)
  end

  def handle_event("toggle_bindings", params, socket) do
    case Presentation.non_blank(params["decision_id"]) do
      nil ->
        {:noreply, socket}

      decision_id ->
        open_bindings =
          if MapSet.member?(socket.assigns.open_bindings, decision_id) do
            MapSet.delete(socket.assigns.open_bindings, decision_id)
          else
            MapSet.put(socket.assigns.open_bindings, decision_id)
          end

        {:noreply, assign(socket, :open_bindings, open_bindings)}
    end
  end

  def handle_event("update_decision_note", params, socket) do
    case Presentation.non_blank(params["decision_id"]) do
      nil ->
        {:noreply, socket}

      decision_id ->
        note = Map.get(params, "decision_note", "")
        notes = Map.put(socket.assigns.decision_notes, decision_id, note)
        {:noreply, assign(socket, :decision_notes, notes)}
    end
  end

  def handle_event("decision_expired", _params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      scope = if is_binary(socket.assigns.run_id), do: {:run, socket.assigns.run_id}, else: :all
      Auth.authorize!(socket.assigns.current_operator, :manage_approvals, scope)

      sweep_opts =
        if is_binary(socket.assigns.run_id), do: [run_id: socket.assigns.run_id], else: []

      last_key =
        case Approvals.expire_stale_decisions(sweep_opts) do
          {:ok, %{events: [_ | _] = evs}} ->
            last = List.last(evs)
            {last.run_id, last.seq}

          _ ->
            socket.assigns.last_reloaded_event_key
        end

      {:noreply,
       socket
       |> assign(:last_reloaded_event_key, last_key)
       |> Inbox.load_permissions_state(sweep_expired?: false)
       |> NavHooks.refresh_nav_assigns()}
    end)
  end

  def handle_event("open_snapshot_form", params, socket) do
    run_id = params["run_id"] || socket.assigns.run_id
    decision_id = params["decision_id"]
    req_id = Validations.uuid7()

    {:noreply,
     socket
     |> assign(:snapshot_target_run_id, run_id)
     |> assign(:snapshot_target_decision_id, decision_id)
     |> assign(:snapshot_request_id, req_id)
     |> assign(:snapshot_scroll_trigger, req_id)
     |> assign(:snapshot_form, Presentation.default_snapshot_form())}
  end

  def handle_event("close_snapshot_form", _params, socket) do
    {:noreply,
     socket
     |> assign(:snapshot_target_run_id, nil)
     |> assign(:snapshot_target_decision_id, nil)
     |> assign(:snapshot_scroll_trigger, "")}
  end

  def handle_event("update_snapshot_form", params, socket) do
    current = socket.assigns.snapshot_form

    updated = %{
      "name" => Map.get(params, "name", current["name"]),
      "path" => Map.get(params, "path", current["path"]),
      "sha256" => Map.get(params, "sha256", current["sha256"]),
      "notes" => Map.get(params, "notes", current["notes"])
    }

    {:noreply, assign(socket, :snapshot_form, updated)}
  end

  def handle_event("attach_snapshot", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator

      run_id =
        Presentation.non_blank(params["run_id"]) ||
          socket.assigns.snapshot_target_run_id ||
          socket.assigns.run_id

      name = String.trim(params["name"] || "")
      path = String.trim(params["path"] || "")
      sha256 = String.trim(params["sha256"] || "")
      notes = String.trim(params["notes"] || "")

      request_id =
        Presentation.non_blank(params["request_id"]) ||
          socket.assigns.snapshot_request_id ||
          Validations.uuid7()

      cond do
        is_nil(run_id) ->
          {:noreply, put_flash(socket, :error, "Cannot attach snapshot: missing run ID.")}

        name == "" or path == "" ->
          {:noreply,
           socket
           |> assign(:snapshot_form, %{
             "name" => name,
             "path" => path,
             "sha256" => sha256,
             "notes" => notes
           })
           |> put_flash(:error, "Snapshot name and local path are required.")}

        true ->
          snapshot_payload =
            %{
              "kind" => "approved_local_snapshot",
              "name" => name,
              "host_path" => path,
              "path" => path,
              "notes" => notes,
              "attached_from_decision_id" => socket.assigns.snapshot_target_decision_id,
              "request_id" => request_id
            }
            |> Presentation.maybe_put_non_blank("sha256", sha256)

          case Runs.attach_snapshot(operator, run_id, snapshot_payload) do
            {:ok, _updated_run} ->
              {:noreply,
               socket
               |> assign(:snapshot_target_run_id, nil)
               |> assign(:snapshot_target_decision_id, nil)
               |> assign(:snapshot_request_id, Validations.uuid7())
               |> assign(:snapshot_scroll_trigger, "")
               |> assign(
                 :snapshot_form,
                 Presentation.default_snapshot_form()
               )
               |> put_flash(
                 :info,
                 "Attached approved local snapshot \"#{name}\" to run #{short_id(run_id)}."
               )
               |> Inbox.load_permissions_state(sweep_expired?: false)
               |> NavHooks.refresh_nav_assigns()}

            {:error, reason} ->
              {:noreply,
               socket
               |> assign(:snapshot_form, %{
                 "name" => name,
                 "path" => path,
                 "sha256" => sha256,
                 "notes" => notes
               })
               |> put_flash(:error, "Failed to attach local snapshot: #{format_reason(reason)}")}
          end
      end
    end)
  end

  def handle_info({:approvals_updated, payload}, socket) do
    run_id = socket.assigns.run_id
    key = Inbox.pubsub_event_key(payload)

    cond do
      is_binary(run_id) and is_map(payload) and is_binary(payload[:run_id]) and
          payload[:run_id] != run_id ->
        {:noreply, socket}

      not is_nil(key) and key == socket.assigns.last_reloaded_event_key ->
        {:noreply, socket}

      true ->
        {:noreply,
         socket
         |> assign(:last_reloaded_event_key, key || socket.assigns.last_reloaded_event_key)
         |> Inbox.load_permissions_state(sweep_expired?: false)}
    end
  end

  def handle_info({:run_event, event}, socket) do
    run_id = socket.assigns.run_id
    key = Inbox.pubsub_event_key(event)

    cond do
      is_binary(run_id) and is_map(event) and event.run_id != run_id ->
        {:noreply, socket}

      is_map(event) and Map.get(event, :event_type) == "heartbeat_progress" ->
        {:noreply, socket}

      not is_nil(key) and key == socket.assigns.last_reloaded_event_key ->
        {:noreply, socket}

      true ->
        {:noreply,
         socket
         |> assign(:last_reloaded_event_key, key || socket.assigns.last_reloaded_event_key)
         |> Inbox.load_permissions_state(sweep_expired?: false)}
    end
  end

  def handle_info(_other, socket) do
    {:noreply, socket}
  end

  # ---------------------------------------------------------------------------
  # Decision Action Handling (Strictly Server-Authorized)
  # ---------------------------------------------------------------------------

  defp handle_decision_action(action, params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      do_handle_decision_action(action, params, socket)
    end)
  end

  defp do_handle_decision_action(action, params, socket) do
    operator = socket.assigns.current_operator
    decision_id = Presentation.non_blank(params["decision_id"])

    if is_nil(decision_id) do
      {:noreply, put_flash(socket, :error, "Missing decision ID.")}
    else
      request_id =
        Presentation.non_blank(params["request_id"]) ||
          Map.get(socket.assigns.request_ids, decision_id) ||
          Validations.uuid7()

      decision_note =
        Presentation.non_blank(params["decision_note"]) ||
          Presentation.non_blank(Map.get(socket.assigns.decision_notes, decision_id))

      decision_params =
        %{request_id: request_id}
        |> Presentation.maybe_put_non_blank(
          :run_id,
          socket.assigns.run_id
        )
        |> Presentation.maybe_put_non_blank(
          :expected_binding_digest,
          Presentation.non_blank(params["expected_binding_digest"])
        )
        |> Presentation.maybe_put_int(
          :expected_policy_version,
          Presentation.parse_optional_int(params["expected_policy_version"])
        )
        |> Presentation.maybe_put_non_blank(:decision_note, decision_note)

      decision_before = Approvals.get_decision(decision_id)

      with {:ok, raw_result} <- Approvals.decide(operator, decision_id, action, decision_params),
           {:ok, result} <-
             Fetch.maybe_dispatch_planned_fetch(
               action,
               decision_id,
               raw_result
             ) do
        flash_msg = Fetch.success_flash_message(action, result)

        socket =
          socket
          |> Fetch.maybe_prompt_snapshot_after_deny(
            action,
            decision_before
          )
          |> Fetch.clear_decision_note(decision_id)
          |> put_flash(:info, flash_msg)
          |> Fetch.rotate_request_id(decision_id)
          |> Inbox.load_permissions_state()
          |> NavHooks.refresh_nav_assigns()

        {:noreply, socket}
      else
        {:error, :policy_blocked_no_override} ->
          {:noreply,
           socket
           |> put_flash(
             :error,
             "Policy blocked (no override permitted). Attach a sanitized local snapshot instead."
           )
           |> Inbox.load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, {:already_decided, status}} ->
          {:noreply,
           socket
           |> Fetch.clear_decision_note(decision_id)
           |> put_flash(
             :error,
             "Request was already decided (#{status}). Zero duplicate external actions were performed."
           )
           |> Inbox.load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, :decision_expired} ->
          socket =
            socket
            |> Fetch.maybe_prompt_snapshot_for_decision(decision_before)
            |> Fetch.clear_decision_note(decision_id)
            |> put_flash(
              :error,
              "Approval request expired before decision. The check remains unverified; attach an approved local snapshot below."
            )
            |> Inbox.load_permissions_state()
            |> NavHooks.refresh_nav_assigns()

          {:noreply, socket}

        {:error, :decision_invalidated_drift} ->
          {:noreply,
           socket
           |> Fetch.clear_decision_note(decision_id)
           |> put_flash(
             :error,
             "Approval request was invalidated because the commit, inputs, task state, or project policy changed."
           )
           |> Inbox.load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, :reconcile_uncertain_fetch_first} ->
          {:noreply,
           socket
           |> put_flash(
             :error,
             "An uncertain external fetch must be reconciled before deciding this request."
           )
           |> Inbox.load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, {:fetch_failed, reason}} ->
          {:noreply,
           socket
           |> Fetch.maybe_prompt_snapshot_for_decision(decision_before)
           |> Fetch.clear_decision_note(decision_id)
           |> Fetch.rotate_request_id(decision_id)
           |> put_flash(
             :error,
             "Approval recorded, but connector fetch failed: #{format_reason(reason)}"
           )
           |> Inbox.load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, reason} ->
          {:noreply,
           socket
           |> put_flash(:error, "Unable to apply decision: #{format_reason(reason)}")
           |> Inbox.load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}
      end
    end
  end
end
