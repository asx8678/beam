defmodule BeamWeb.PermissionsLive do
  @moduledoc """
  Test Permissions LiveView (`/permissions` and `/runs/:id/permissions`).

  Implements `IMPLEMENTATION_PLAN.md` §6.3 #4 and `beam_web_plan.md` Section 6:
  - **Pending Approvals:** Server-authored verified request details (`Test`,
    `Exact operation`, `What leaves the machine`, `What the test receives`,
    `Runner`, `Validity`, client-side `CountdownTimer` expiry, and collapsible
    copyable full 40/64-char SHA/digest bindings), visually separated
    HTML-escaped untrusted agent rationale box, optional audit `decision_note`,
    and server-authorized single-use `Fetch once` / `Approve once` / `Deny`
    actions via `Beam.Approvals.decide/5`.
  - **Blocked Actions (Policy Prohibited):** Non-overridable policy blocks with
    policy rule, explanation, remediation, non-override snapshot attachment, and
    Run / Setup links — ZERO override button in HTML and ZERO override bypass
    handler.
  - **Decision History:** Immutable audit table recording `decided_by`,
    `decided_at`, approved scope, pinned SHAs, `external_actions.payload_digest`
    (fixture SHA-256), and outcome, plus *Attach approved local snapshot* on
    denied/expired requests.
  """

  use BeamWeb, :live_view

  import Ecto.Query

  import BeamWeb.RunComponents,
    only: [
      sha_badge: 1,
      short_sha: 1,
      short_id: 1,
      format_utc: 1,
      format_countdown: 1,
      format_reason: 1
    ]

  alias Beam.{Approvals, Events, Projects, Repo, Runs}
  alias Beam.Schemas.{ExternalAction, PendingDecision, Project, Run, Task, Validations}
  alias BeamWeb.NavHooks

  @impl true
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
     |> assign(:now_utc, DateTime.utc_now())
     |> assign(:snapshot_target_run_id, nil)
     |> assign(:snapshot_target_decision_id, nil)
     |> assign(:snapshot_request_id, Validations.uuid7())
     |> assign(:snapshot_scroll_trigger, "")
     |> assign(:snapshot_form, default_snapshot_form())}
  end

  @impl true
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
      |> ensure_subscriptions(run_id)
      |> load_permissions_state()

    {:noreply, socket}
  end

  @impl true
  def handle_event("fetch_once", params, socket) do
    handle_decision_action(:fetch_once, params, socket)
  end

  def handle_event("approve_once", params, socket) do
    handle_decision_action(:approve_once, params, socket)
  end

  def handle_event("deny", params, socket) do
    handle_decision_action(:deny, params, socket)
  end

  def handle_event("update_decision_note", params, socket) do
    case non_blank(params["decision_id"]) do
      nil ->
        {:noreply, socket}

      decision_id ->
        note = Map.get(params, "decision_note", "")
        notes = Map.put(socket.assigns.decision_notes, decision_id, note)
        {:noreply, assign(socket, :decision_notes, notes)}
    end
  end

  def handle_event("decision_expired", _params, socket) do
    _ = Approvals.expire_stale_decisions()

    {:noreply,
     socket
     |> load_permissions_state()
     |> NavHooks.refresh_nav_assigns()}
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
     |> assign(:snapshot_form, default_snapshot_form())}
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
    operator = socket.assigns.current_operator
    run_id = non_blank(params["run_id"]) || socket.assigns.snapshot_target_run_id || socket.assigns.run_id
    name = String.trim(params["name"] || "")
    path = String.trim(params["path"] || "")
    sha256 = String.trim(params["sha256"] || "")
    notes = String.trim(params["notes"] || "")
    request_id = non_blank(params["request_id"]) || socket.assigns.snapshot_request_id || Validations.uuid7()

    cond do
      is_nil(run_id) ->
        {:noreply, put_flash(socket, :error, "Cannot attach snapshot: missing run ID.")}

      name == "" or path == "" ->
        {:noreply,
         socket
         |> assign(:snapshot_form, %{"name" => name, "path" => path, "sha256" => sha256, "notes" => notes})
         |> put_flash(:error, "Snapshot name and local path are required.")}

      true ->
        snapshot_payload =
          %{
            "kind" => "approved_local_snapshot",
            "name" => name,
            "path" => path,
            "notes" => notes,
            "attached_from_decision_id" => socket.assigns.snapshot_target_decision_id,
            "request_id" => request_id
          }
          |> maybe_put_non_blank("sha256", sha256)

        case Runs.attach_snapshot(operator, run_id, snapshot_payload) do
          {:ok, _updated_run} ->
            {:noreply,
             socket
             |> assign(:snapshot_target_run_id, nil)
             |> assign(:snapshot_target_decision_id, nil)
             |> assign(:snapshot_request_id, Validations.uuid7())
             |> assign(:snapshot_scroll_trigger, "")
             |> assign(:snapshot_form, default_snapshot_form())
             |> put_flash(:info, "Attached approved local snapshot \"#{name}\" to run #{short_id(run_id)}.")
             |> load_permissions_state()
             |> NavHooks.refresh_nav_assigns()}

          {:error, reason} ->
            {:noreply,
             socket
             |> assign(:snapshot_form, %{"name" => name, "path" => path, "sha256" => sha256, "notes" => notes})
             |> put_flash(:error, "Failed to attach local snapshot: #{format_reason(reason)}")}
        end
    end
  end

  @impl true
  def handle_info({:approvals_updated, _payload}, socket) do
    {:noreply, load_permissions_state(socket)}
  end

  def handle_info({:run_event, _event}, socket) do
    {:noreply, load_permissions_state(socket)}
  end

  def handle_info(_other, socket) do
    {:noreply, socket}
  end

  # ---------------------------------------------------------------------------
  # Decision Action Handling (Strictly Server-Authorized)
  # ---------------------------------------------------------------------------

  defp handle_decision_action(action, params, socket) do
    operator = socket.assigns.current_operator
    decision_id = non_blank(params["decision_id"])

    if is_nil(decision_id) do
      {:noreply, put_flash(socket, :error, "Missing decision ID.")}
    else
      request_id =
        non_blank(params["request_id"]) ||
          Map.get(socket.assigns.request_ids, decision_id) ||
          Validations.uuid7()

      decision_note =
        non_blank(params["decision_note"]) ||
          non_blank(Map.get(socket.assigns.decision_notes, decision_id))

      decision_params =
        %{request_id: request_id}
        |> maybe_put_non_blank(:run_id, socket.assigns.run_id)
        |> maybe_put_non_blank(:expected_binding_digest, non_blank(params["expected_binding_digest"]))
        |> maybe_put_int(:expected_policy_version, parse_optional_int(params["expected_policy_version"]))
        |> maybe_put_non_blank(:decision_note, decision_note)

      decision_before = Approvals.get_decision(decision_id)

      with {:ok, raw_result} <- Approvals.decide(operator, decision_id, action, decision_params),
           {:ok, result} <- maybe_dispatch_planned_fetch(action, decision_id, raw_result) do
        flash_msg = success_flash_message(action, result)

        socket =
          socket
          |> maybe_prompt_snapshot_after_deny(action, decision_before)
          |> clear_decision_note(decision_id)
          |> put_flash(:info, flash_msg)
          |> rotate_request_id(decision_id)
          |> load_permissions_state()
          |> NavHooks.refresh_nav_assigns()

        {:noreply, socket}
      else
        {:error, :policy_blocked_no_override} ->
          {:noreply,
           socket
           |> put_flash(:error, "Policy blocked (no override permitted). Attach a sanitized local snapshot instead.")
           |> load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, {:already_decided, status}} ->
          {:noreply,
           socket
           |> clear_decision_note(decision_id)
           |> put_flash(
             :error,
             "Request was already decided (#{status}). Zero duplicate external actions were performed."
           )
           |> load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, :decision_expired} ->
          socket =
            socket
            |> maybe_prompt_snapshot_for_decision(decision_before)
            |> clear_decision_note(decision_id)
            |> put_flash(
              :error,
              "Approval request expired before decision. The check remains unverified; attach an approved local snapshot below."
            )
            |> load_permissions_state()
            |> NavHooks.refresh_nav_assigns()

          {:noreply, socket}

        {:error, :decision_invalidated_drift} ->
          {:noreply,
           socket
           |> clear_decision_note(decision_id)
           |> put_flash(
             :error,
             "Approval request was invalidated because the commit, inputs, task state, or project policy changed."
           )
           |> load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, :reconcile_uncertain_fetch_first} ->
          {:noreply,
           socket
           |> put_flash(
             :error,
             "An uncertain external fetch must be reconciled before deciding this request."
           )
           |> load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, {:fetch_failed, reason}} ->
          {:noreply,
           socket
           |> maybe_prompt_snapshot_for_decision(decision_before)
           |> clear_decision_note(decision_id)
           |> rotate_request_id(decision_id)
           |> put_flash(:error, "Approval recorded, but connector fetch failed: #{format_reason(reason)}")
           |> load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, reason} ->
          {:noreply,
           socket
           |> put_flash(:error, "Unable to apply decision: #{format_reason(reason)}")
           |> load_permissions_state()
           |> NavHooks.refresh_nav_assigns()}
      end
    end
  end

  defp maybe_dispatch_planned_fetch(:fetch_once, decision_id, %{external_action: %ExternalAction{status: "planned"}} = res) do
    case Approvals.execute_approved_fetch(decision_id) do
      {:ok, fetch_info} ->
        {:ok,
         res
         |> Map.put(:external_action, fetch_info.external_action)
         |> Map.put(:artifact, fetch_info[:artifact])
         |> Map.put(:fetch_result, fetch_info[:fetch_result])}

      {:error, {:fetch_failed, reason}} ->
        {:error, {:fetch_failed, reason}}

      {:error, reason} ->
        {:error, {:fetch_failed, reason}}
    end
  end

  defp maybe_dispatch_planned_fetch(:fetch_once, _decision_id, %{external_action: %ExternalAction{status: "failed", error_summary: err}}) do
    {:error, {:fetch_failed, err || :fetch_failed}}
  end

  defp maybe_dispatch_planned_fetch(_action, _decision_id, res), do: {:ok, res}

  defp success_flash_message(:fetch_once, result) do
    sha =
      cond do
        match?(%{artifact: %{sha256_digest: s}} when is_binary(s), result) ->
          result.artifact.sha256_digest

        match?(%{external_action: %{payload_digest: s}} when is_binary(s), result) ->
          result.external_action.payload_digest

        true ->
          nil
      end

    if is_binary(sha) do
      "Approved and fetched read-only fixture once (SHA-256 #{String.slice(sha, 0, 12)}…)."
    else
      "Approved and consumed single-use fetch request."
    end
  end

  defp success_flash_message(:deny, _result) do
    "Request denied. Dependent check stays unverified while independent work continues; attach an approved local snapshot below if available."
  end

  defp success_flash_message(:approve_once, _result) do
    "Single-use decision approved and recorded."
  end

  defp maybe_prompt_snapshot_after_deny(socket, :deny, %PendingDecision{} = decision) do
    maybe_prompt_snapshot_for_decision(socket, decision)
  end

  defp maybe_prompt_snapshot_after_deny(socket, _action, _decision), do: socket

  defp maybe_prompt_snapshot_for_decision(socket, %PendingDecision{} = decision) do
    req_id = Validations.uuid7()

    socket
    |> assign(:snapshot_target_run_id, decision.run_id)
    |> assign(:snapshot_target_decision_id, decision.id)
    |> assign(:snapshot_request_id, req_id)
    |> assign(:snapshot_scroll_trigger, req_id)
    |> assign(:snapshot_form, default_snapshot_form())
  end

  defp maybe_prompt_snapshot_for_decision(socket, _), do: socket

  defp clear_decision_note(socket, decision_id) do
    assign(socket, :decision_notes, Map.delete(socket.assigns.decision_notes, decision_id))
  end

  defp rotate_request_id(socket, decision_id) do
    updated = Map.put(socket.assigns.request_ids, decision_id, Validations.uuid7())
    assign(socket, :request_ids, updated)
  end

  # ---------------------------------------------------------------------------
  # Subscriptions & Authoritative SQLite State Reload
  # ---------------------------------------------------------------------------

  defp ensure_subscriptions(socket, run_id) do
    # NavHooks already subscribes connected sockets to Events.approvals_topic/0
    # and Events.runs_index_topic/0; subscribe here only to the scoped run topic.
    if connected?(socket) and is_binary(run_id) do
      topic = Events.run_topic(run_id)

      if MapSet.member?(socket.assigns.subscribed_topics, topic) do
        socket
      else
        Phoenix.PubSub.subscribe(Beam.PubSub, topic)
        assign(socket, :subscribed_topics, MapSet.put(socket.assigns.subscribed_topics, topic))
      end
    else
      socket
    end
  end

  defp load_permissions_state(socket) do
    run_id = socket.assigns.run_id
    now_utc = DateTime.utc_now()

    {run, project, run_not_found?} =
      if is_binary(run_id) do
        case Runs.get_run(run_id) do
          %Run{} = found_run ->
            {found_run, Projects.get_project(found_run.project_id), false}

          nil ->
            {nil, nil, true}
        end
      else
        {nil, nil, false}
      end

    decisions =
      if run_not_found? do
        []
      else
        Approvals.list_decisions(run_id || :all)
      end

    pending_decisions =
      decisions
      |> Enum.filter(&(&1.status == "pending"))
      |> Enum.sort_by(
        fn d ->
          {DateTime.to_unix(d.expires_at, :microsecond), DateTime.to_unix(d.inserted_at, :microsecond)}
        end,
        :asc
      )

    blocked_decisions =
      decisions
      |> Enum.filter(&(&1.status == "blocked_no_override" or &1.policy_outcome == "blocked"))

    history_decisions =
      decisions
      |> Enum.filter(&(&1.status in ["approved_consumed", "denied", "expired", "invalidated"]))
      |> Enum.sort_by(
        fn d ->
          ts = d.decided_at || d.updated_at || d.inserted_at
          DateTime.to_unix(ts, :microsecond)
        end,
        :desc
      )

    {runs_by_id, projects_by_id, tasks_by_id, external_actions_by_decision_id} =
      load_related_records(decisions)

    request_ids =
      Enum.reduce(pending_decisions, socket.assigns.request_ids, fn d, acc ->
        Map.put_new_lazy(acc, d.id, &Validations.uuid7/0)
      end)

    page_title =
      case {run, project} do
        {%Run{}, %Project{name: name}} -> "Test Permissions · #{name}"
        {%Run{}, _} -> "Test Permissions · #{short_id(run.id)}"
        _ -> "Test Permissions"
      end

    socket
    |> assign(:page_title, page_title)
    |> assign(:run, run)
    |> assign(:project, project)
    |> assign(:run_not_found?, run_not_found?)
    |> assign(:pending_decisions, pending_decisions)
    |> assign(:blocked_decisions, blocked_decisions)
    |> assign(:history_decisions, history_decisions)
    |> assign(:runs_by_id, runs_by_id)
    |> assign(:projects_by_id, projects_by_id)
    |> assign(:tasks_by_id, tasks_by_id)
    |> assign(:external_actions_by_decision_id, external_actions_by_decision_id)
    |> assign(:request_ids, request_ids)
    |> assign(:now_utc, now_utc)
  end

  defp load_related_records([]), do: {%{}, %{}, %{}, %{}}

  defp load_related_records(decisions) do
    run_ids = decisions |> Enum.map(& &1.run_id) |> Enum.reject(&is_nil/1) |> Enum.uniq()
    task_ids = decisions |> Enum.map(& &1.task_id) |> Enum.reject(&is_nil/1) |> Enum.uniq()
    decision_ids = Enum.map(decisions, & &1.id)

    runs =
      if run_ids == [] do
        []
      else
        Repo.all(from r in Run, where: r.id in ^run_ids)
      end

    runs_by_id = Map.new(runs, &{&1.id, &1})

    project_ids = runs |> Enum.map(& &1.project_id) |> Enum.reject(&is_nil/1) |> Enum.uniq()

    projects_by_id =
      if project_ids == [] do
        %{}
      else
        Repo.all(from p in Project, where: p.id in ^project_ids)
        |> Map.new(&{&1.id, &1})
      end

    tasks_by_id =
      if task_ids == [] do
        %{}
      else
        Repo.all(from t in Task, where: t.id in ^task_ids)
        |> Map.new(&{&1.id, &1})
      end

    external_actions =
      Repo.all(
        from ea in ExternalAction,
          where: ea.pending_decision_id in ^decision_ids,
          order_by: [desc: ea.inserted_at]
      )

    external_actions_by_decision_id =
      Enum.reduce(external_actions, %{}, fn ea, acc ->
        Map.put_new(acc, ea.pending_decision_id, ea)
      end)

    {runs_by_id, projects_by_id, tasks_by_id, external_actions_by_decision_id}
  end

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      Test Permissions
      <:subtitle>
        <%= if @run do %>
          Scoped to run <span class="font-mono text-slate-900">{short_id(@run.id)}</span>
          <%= if @project do %>
            · <span class="font-medium text-slate-800">{@project.name}</span>
          <% end %>
          — inspect server-verified test access requests, policy-blocked actions (no override), and audit history.
        <% else %>
          Inspect scoped one-time test access requests, policy-blocked actions (no override), and decision history.
        <% end %>
      </:subtitle>
      <:actions>
        <%= if @run do %>
          <.link
            navigate={"/runs/#{@run.id}"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            Back to Run
          </.link>
          <.link
            navigate={"/runs/#{@run.id}/review"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            Review
          </.link>
          <.link
            navigate={~p"/permissions"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            All Runs
          </.link>
        <% end %>
      </:actions>
    </.page_header>

    <%= if @run_not_found? do %>
      <.card>
        <p class="text-sm font-medium text-rose-800">
          Run <span class="font-mono">{@run_id}</span> was not found.
        </p>
        <p class="mt-2 text-sm text-slate-600">
          <.link navigate={~p"/permissions"} class="underline hover:text-slate-900">
            View all test permission requests
          </.link>
        </p>
      </.card>
    <% else %>
      <div class="space-y-8">
        <%!-- Section 1: Pending Approvals --%>
        <section id="pending-approvals-section" class="space-y-4">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 class="text-base font-semibold text-slate-950">Pending Approvals</h2>
              <p class="text-xs text-slate-600">
                Single-use, cryptographically bound exceptions. No external read occurs before approval.
              </p>
            </div>
            <.status_badge tone={if(@pending_decisions == [], do: :neutral, else: :warn)}>
              {length(@pending_decisions)} pending
            </.status_badge>
          </div>

          <%= if @pending_decisions == [] do %>
            <.card>
              <p class="text-sm text-slate-600">No pending permission requests.</p>
            </.card>
          <% else %>
            <div class="space-y-4">
              <%= for decision <- @pending_decisions do %>
                <% run = Map.get(@runs_by_id, decision.run_id) %>
                <% project = run && Map.get(@projects_by_id, run.project_id) %>
                <% task = decision.task_id && Map.get(@tasks_by_id, decision.task_id) %>
                <% req_id = Map.get(@request_ids, decision.id) || Validations.uuid7() %>
                <% remaining = remaining_seconds(decision.expires_at, @now_utc) %>
                <% expired? = remaining <= 0 %>
                <% fetch_kind? = decision.decision_kind == "test_access_fetch" %>
                <% note_val = Map.get(@decision_notes, decision.id, "") %>
                <div
                  id={"pending-decision-#{decision.id}"}
                  data-decision-id={decision.id}
                  data-decision-status={decision.status}
                >
                  <.card class={if(expired?, do: "border-rose-200", else: "border-amber-200")}>
                    <:header>
                      <div class="flex flex-wrap items-start justify-between gap-3">
                        <div class="space-y-1">
                          <div class="flex flex-wrap items-center gap-2">
                            <h3 class="text-base font-semibold text-slate-950">
                              {decision_title(decision)}
                            </h3>
                            <.status_badge tone={if(expired?, do: :danger, else: :warn)}>
                              <%= if expired? do %>
                                Expired
                              <% else %>
                                Approval needed
                              <% end %>
                            </.status_badge>
                            <.status_badge tone={:neutral}>
                              {decision.decision_kind}
                            </.status_badge>
                          </div>
                          <p class="text-xs text-slate-600">
                            Run
                            <.link
                              navigate={"/runs/#{decision.run_id}"}
                              class="font-mono text-slate-800 underline hover:text-slate-950"
                            >
                              {short_id(decision.run_id)}
                            </.link>
                            <%= if project do %>
                              · {project.name}
                            <% end %>
                          </p>
                        </div>

                        <div class="text-right text-xs">
                          <div
                            id={"countdown-#{decision.id}"}
                            phx-hook="CountdownTimer"
                            data-expires-at={iso8601_or_blank(decision.expires_at)}
                            data-decision-id={decision.id}
                            data-expired-event="decision_expired"
                            data-countdown-suffix=" remaining"
                            data-expired-label="Expired"
                            class={[
                              "font-mono font-semibold tabular-nums",
                              expired? && "text-rose-700",
                              not expired? && "text-amber-800"
                            ]}
                          >
                            <span data-countdown-text>{format_countdown(remaining)}</span>
                          </div>
                          <div class="mt-0.5 font-mono text-slate-600">
                            Expires {format_utc(decision.expires_at)}
                          </div>
                        </div>
                      </div>
                    </:header>

                    <div class="space-y-4">
                      <%!-- Server-Generated Verified Fields (Operation & Impact First, Digests Collapsible Below) --%>
                      <div class="rounded-lg border border-slate-200 bg-slate-50/70 p-4">
                        <div class="mb-3 flex items-center justify-between gap-2">
                          <span class="text-xs font-semibold uppercase tracking-wider text-slate-700">
                            Server-Generated Verified Request Fields
                          </span>
                          <span class="font-mono text-xs text-slate-600">
                            Policy v{decision.policy_version}
                          </span>
                        </div>

                        <dl class="divide-y divide-slate-200 text-sm">
                          <div class="grid gap-1 py-2.5 sm:grid-cols-4 sm:gap-4">
                            <dt class="font-medium text-slate-600">Test</dt>
                            <dd class="font-medium text-slate-900 sm:col-span-3">
                              {test_summary_line(decision, run, task)}
                            </dd>
                          </div>

                          <div class="grid gap-1 py-2.5 sm:grid-cols-4 sm:gap-4">
                            <dt class="font-medium text-slate-600">Exact operation</dt>
                            <dd class="break-words text-slate-900 sm:col-span-3">
                              {decision.exact_operation}
                            </dd>
                          </div>

                          <div
                            :if={fetch_kind?}
                            class="grid gap-1 py-2.5 sm:grid-cols-4 sm:gap-4"
                          >
                            <dt class="font-medium text-slate-600">What leaves the machine</dt>
                            <dd class="text-slate-900 sm:col-span-3">
                              {decision.what_leaves_machine}
                            </dd>
                          </div>

                          <div
                            :if={fetch_kind?}
                            class="grid gap-1 py-2.5 sm:grid-cols-4 sm:gap-4"
                          >
                            <dt class="font-medium text-slate-600">What the test receives</dt>
                            <dd class="text-slate-900 sm:col-span-3">
                              {decision.what_test_receives}
                            </dd>
                          </div>

                          <div
                            :if={fetch_kind? or non_blank(decision.runner_profile)}
                            class="grid gap-1 py-2.5 sm:grid-cols-4 sm:gap-4"
                          >
                            <dt class="font-medium text-slate-600">Runner</dt>
                            <dd class="text-slate-900 sm:col-span-3">
                              <span>{format_runner_profile(decision.runner_profile)}</span>
                              <span
                                :if={decision.runner_profile}
                                class="ml-2 font-mono text-xs text-slate-600"
                              >
                                ({decision.runner_profile})
                              </span>
                            </dd>
                          </div>

                          <div class="grid gap-1 py-2.5 sm:grid-cols-4 sm:gap-4">
                            <dt class="font-medium text-slate-600">Validity</dt>
                            <dd class="text-slate-900 sm:col-span-3">
                              {validity_statement(decision)}
                            </dd>
                          </div>
                        </dl>

                        <details
                          id={"pending-bindings-#{decision.id}"}
                          class="mt-3 rounded-md border border-slate-200 bg-white px-3 py-2 text-xs"
                        >
                          <summary class="select-none font-medium text-slate-700 hover:text-slate-950">
                            Cryptographic bindings &amp; full SHAs (Base {short_sha(decision.base_commit_sha)} · Candidate {short_sha(decision.candidate_commit_sha)} · Policy v{decision.policy_version})
                          </summary>
                          <div class="mt-2.5 space-y-2 border-t border-slate-100 pt-2.5">
                            <div class="flex flex-wrap items-center gap-2">
                              <span class="font-medium text-slate-600">Base commit:</span>
                              <.sha_badge
                                id={"pending-base-sha-#{decision.id}"}
                                sha={decision.base_commit_sha}
                                show_full={true}
                              />
                            </div>
                            <div class="flex flex-wrap items-center gap-2">
                              <span class="font-medium text-slate-600">Candidate commit:</span>
                              <.sha_badge
                                id={"pending-cand-sha-#{decision.id}"}
                                sha={decision.candidate_commit_sha}
                                show_full={true}
                              />
                            </div>
                            <div
                              :if={decision.target_revision_sha}
                              class="flex flex-wrap items-center gap-2"
                            >
                              <span class="font-medium text-slate-600">Target external revision:</span>
                              <.sha_badge
                                id={"pending-ext-sha-#{decision.id}"}
                                sha={decision.target_revision_sha}
                                show_full={true}
                              />
                            </div>
                            <div class="flex flex-wrap items-center gap-2">
                              <span class="font-medium text-slate-600">Inputs digest:</span>
                              <.sha_badge
                                id={"pending-inputs-digest-#{decision.id}"}
                                sha={decision.inputs_digest}
                                show_full={true}
                              />
                            </div>
                            <div class="flex flex-wrap items-center gap-2">
                              <span class="font-medium text-slate-600">Binding digest:</span>
                              <.sha_badge
                                id={"pending-binding-digest-#{decision.id}"}
                                sha={decision.request_binding_digest}
                                show_full={true}
                              />
                            </div>
                            <div class="flex flex-wrap items-center gap-2">
                              <span class="font-medium text-slate-600">Policy version:</span>
                              <code class="font-mono text-[11px] text-slate-800">
                                v{decision.policy_version}
                              </code>
                            </div>
                          </div>
                        </details>
                      </div>

                      <%!-- Visually Separated Untrusted Agent Rationale Box (Strictly HTML-Escaped) --%>
                      <div
                        id={"untrusted-rationale-#{decision.id}"}
                        data-untrusted-rationale="true"
                        class="rounded-lg border-2 border-dashed border-amber-300 bg-amber-50/60 p-4"
                      >
                        <div class="flex items-center justify-between gap-2">
                          <h4 class="text-xs font-semibold uppercase tracking-wide text-amber-950">
                            Why (Agent-provided rationale — unverified)
                          </h4>
                          <span class="text-[11px] font-medium text-amber-900">
                            Untrusted plain text
                          </span>
                        </div>
                        <p class="mt-1.5 whitespace-pre-wrap break-words text-sm text-amber-950">
                          <%= decision.agent_rationale %>
                        </p>
                      </div>

                      <%!-- Optional Decision Note & Irreversibility Guidance --%>
                      <div class="space-y-3 border-t border-slate-200 pt-3">
                        <form
                          id={"decision-note-form-#{decision.id}"}
                          phx-change="update_decision_note"
                          phx-submit="update_decision_note"
                          class="max-w-xl"
                        >
                          <input type="hidden" name="decision_id" value={decision.id} />
                          <label
                            for={"decision-note-#{decision.id}"}
                            class="block text-xs font-medium text-slate-700"
                          >
                            Decision note (optional — recorded in audit history)
                          </label>
                          <input
                            id={"decision-note-#{decision.id}"}
                            type="text"
                            name="decision_note"
                            value={note_val}
                            phx-debounce="200"
                            disabled={expired?}
                            placeholder="Optional context for why this request was approved or denied"
                            class="beam-field mt-1 text-xs"
                          />
                        </form>

                        <p class="text-xs text-slate-600">
                          <%= if fetch_kind? do %>
                            <strong class="font-semibold text-slate-800">Fetch once</strong>
                            immediately executes one pinned read-only external read and consumes this single-use grant.
                            <strong class="font-semibold text-slate-800">Deny</strong>
                            leaves only the dependent check unverified while independent work continues.
                          <% else %>
                            <strong class="font-semibold text-slate-800">Approve once</strong>
                            immediately records and consumes this single-use authorization.
                            <strong class="font-semibold text-slate-800">Deny</strong>
                            rejects this exception while independent work continues.
                          <% end %>
                        </p>

                        <%!-- Decision Controls --%>
                        <div class="flex flex-wrap items-center justify-between gap-3">
                          <div class="flex flex-wrap items-center gap-2">
                            <%= if fetch_kind? do %>
                              <.button
                                id={"fetch-once-#{decision.id}"}
                                variant={if(expired?, do: :secondary, else: :primary)}
                                disabled={expired?}
                                phx-click="fetch_once"
                                phx-disable-with="Fetching..."
                                phx-value-decision_id={decision.id}
                                phx-value-request_id={req_id}
                                phx-value-expected_binding_digest={decision.request_binding_digest}
                                phx-value-expected_policy_version={decision.policy_version}
                                phx-value-decision_note={note_val}
                              >
                                Fetch once
                              </.button>
                            <% else %>
                              <.button
                                id={"approve-once-#{decision.id}"}
                                variant={if(expired?, do: :secondary, else: :primary)}
                                disabled={expired?}
                                phx-click="approve_once"
                                phx-disable-with="Approving..."
                                phx-value-decision_id={decision.id}
                                phx-value-request_id={req_id}
                                phx-value-expected_binding_digest={decision.request_binding_digest}
                                phx-value-expected_policy_version={decision.policy_version}
                                phx-value-decision_note={note_val}
                              >
                                Approve once
                              </.button>
                            <% end %>

                            <.button
                              id={"deny-#{decision.id}"}
                              variant={:secondary}
                              disabled={expired?}
                              phx-click="deny"
                              phx-disable-with="Denying..."
                              phx-value-decision_id={decision.id}
                              phx-value-request_id={req_id}
                              phx-value-expected_binding_digest={decision.request_binding_digest}
                              phx-value-expected_policy_version={decision.policy_version}
                              phx-value-decision_note={note_val}
                            >
                              Deny
                            </.button>

                            <%= if expired? do %>
                              <.button
                                id={"attach-snapshot-expired-#{decision.id}"}
                                variant={:primary}
                                phx-click="open_snapshot_form"
                                phx-value-run_id={decision.run_id}
                                phx-value-decision_id={decision.id}
                              >
                                Attach approved local snapshot
                              </.button>
                            <% end %>
                          </div>

                          <span class="font-mono text-[11px] text-slate-600">
                            Decision {short_id(decision.id)}
                          </span>
                        </div>
                      </div>
                    </div>
                  </.card>
                </div>
              <% end %>
            </div>
          <% end %>
        </section>

        <%!-- Attach Approved Local Snapshot Form (shown on Deny / Expiry / Failed Fetch / Blocked remediation) --%>
        <section
          :if={@snapshot_target_run_id}
          id="attach-snapshot-panel"
          phx-hook="ScrollIntoView"
          data-scroll-trigger={@snapshot_scroll_trigger}
        >
          <.card class="border-sky-300 bg-sky-50/30">
            <:header>
              <div class="flex items-center justify-between gap-2">
                <div>
                  <h2 class="text-sm font-semibold text-slate-950">
                    Attach Approved Local Snapshot
                  </h2>
                  <p class="text-xs text-slate-600">
                    Supply a sanitized local fixture for run
                    <span class="font-mono text-slate-900">{short_id(@snapshot_target_run_id)}</span>
                    without broadening external access.
                  </p>
                </div>
                <.button
                  id="close-snapshot-panel-btn"
                  variant={:secondary}
                  phx-click="close_snapshot_form"
                  class="px-2.5 py-1 text-xs"
                >
                  Close
                </.button>
              </div>
            </:header>

            <form
              id="attach-snapshot-form"
              phx-change="update_snapshot_form"
              phx-submit="attach_snapshot"
              class="grid gap-3 sm:grid-cols-2"
            >
              <input type="hidden" name="run_id" value={@snapshot_target_run_id} />
              <input type="hidden" name="request_id" value={@snapshot_request_id} />

              <div>
                <label for="snapshot-name" class="block text-xs font-medium text-slate-700">
                  Snapshot name
                </label>
                <input
                  id="snapshot-name"
                  type="text"
                  name="name"
                  value={@snapshot_form["name"]}
                  placeholder="sanitized_order_snapshot"
                  phx-debounce="200"
                  data-autofocus
                  required
                  class="beam-field mt-1"
                />
              </div>

              <div>
                <label for="snapshot-path" class="block text-xs font-medium text-slate-700">
                  Local file path
                </label>
                <input
                  id="snapshot-path"
                  type="text"
                  name="path"
                  value={@snapshot_form["path"]}
                  placeholder="/snapshots/checkout_order.json"
                  phx-debounce="200"
                  required
                  class="beam-field beam-field-mono mt-1"
                />
              </div>

              <div>
                <label for="snapshot-sha256" class="block text-xs font-medium text-slate-700">
                  SHA-256 digest (optional)
                </label>
                <input
                  id="snapshot-sha256"
                  type="text"
                  name="sha256"
                  value={@snapshot_form["sha256"]}
                  placeholder="64-character lowercase hex"
                  phx-debounce="200"
                  class="beam-field beam-field-mono mt-1"
                />
              </div>

              <div>
                <label for="snapshot-notes" class="block text-xs font-medium text-slate-700">
                  Notes (optional)
                </label>
                <input
                  id="snapshot-notes"
                  type="text"
                  name="notes"
                  value={@snapshot_form["notes"]}
                  placeholder="Sanitized staging fixture"
                  phx-debounce="200"
                  class="beam-field mt-1"
                />
              </div>

              <div class="flex items-center gap-2 pt-1 sm:col-span-2">
                <.button
                  type="submit"
                  id="submit-attach-snapshot-btn"
                  phx-disable-with="Attaching..."
                >
                  Attach Snapshot
                </.button>
              </div>
            </form>
          </.card>
        </section>

        <%!-- Section 2: Blocked Actions (Policy Prohibited — ZERO Override Button) --%>
        <section id="blocked-actions-section" class="space-y-4">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 class="text-base font-semibold text-slate-950">
                Blocked Actions (Policy Prohibited)
              </h2>
              <p class="text-xs text-slate-600">
                Unconditionally prohibited by project or host-safety policy. No override exists.
              </p>
            </div>
            <.status_badge tone={if(@blocked_decisions == [], do: :neutral, else: :danger)}>
              {length(@blocked_decisions)} blocked
            </.status_badge>
          </div>

          <%= if @blocked_decisions == [] do %>
            <.card>
              <p class="text-sm text-slate-600">No policy-blocked actions recorded.</p>
            </.card>
          <% else %>
            <div class="space-y-3">
              <%= for decision <- @blocked_decisions do %>
                <% policy_rule = policy_rule_for(decision) %>
                <% explanation = blocked_explanation(decision) %>
                <div
                  id={"blocked-decision-#{decision.id}"}
                  data-blocked-no-override="true"
                  data-policy-rule={policy_rule}
                >
                  <.card class="border-rose-200 bg-rose-50/20">
                    <:header>
                      <div class="flex flex-wrap items-center justify-between gap-2">
                        <div class="flex flex-wrap items-center gap-2">
                          <h3 class="text-sm font-semibold text-rose-950">
                            Policy Rule: <span class="font-mono">{policy_rule}</span>
                          </h3>
                          <.status_badge tone={:danger}>Blocked · No Override</.status_badge>
                        </div>
                        <span class="font-mono text-xs text-slate-600">
                          <.link
                            navigate={"/runs/#{decision.run_id}"}
                            class="underline hover:text-slate-950"
                          >
                            Run {short_id(decision.run_id)}
                          </.link>
                          · Policy v{decision.policy_version}
                        </span>
                      </div>
                    </:header>

                    <div class="space-y-3 text-sm">
                      <div>
                        <span class="text-xs font-semibold uppercase tracking-wide text-rose-900">
                          Explanation
                        </span>
                        <p class="mt-1 break-words text-slate-900">{explanation}</p>
                      </div>

                      <div class="rounded-md border border-slate-200 bg-white p-3">
                        <span class="text-xs font-semibold uppercase tracking-wide text-slate-700">
                          Remediation
                        </span>
                        <p class="mt-1 text-slate-800">
                          {decision.blocker_remediation ||
                            "Attach a sanitized local snapshot or adjust project policy in Setup."}
                        </p>
                      </div>

                      <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-xs text-slate-600">
                        <div class="flex flex-wrap items-center gap-1.5">
                          <span class="font-medium text-slate-600">Base:</span>
                          <.sha_badge
                            id={"blocked-base-sha-#{decision.id}"}
                            sha={decision.base_commit_sha}
                            show_full={true}
                          />
                        </div>
                        <div class="flex flex-wrap items-center gap-1.5">
                          <span class="font-medium text-slate-600">Candidate:</span>
                          <.sha_badge
                            id={"blocked-cand-sha-#{decision.id}"}
                            sha={decision.candidate_commit_sha}
                            show_full={true}
                          />
                        </div>
                      </div>

                      <div
                        :if={non_blank(decision.agent_rationale)}
                        class="rounded-md border border-dashed border-slate-300 bg-slate-50 p-2.5 text-xs text-slate-700"
                      >
                        <span class="font-semibold">Agent rationale (unverified): </span>
                        <span class="whitespace-pre-wrap break-all"><%= decision.agent_rationale %></span>
                      </div>

                      <%!-- Non-Override Remediation Controls Only (ZERO Override Buttons) --%>
                      <div class="flex flex-wrap items-center gap-2 border-t border-rose-200/70 pt-3">
                        <.button
                          id={"blocked-attach-snapshot-#{decision.id}"}
                          variant={:secondary}
                          phx-click="open_snapshot_form"
                          phx-value-run_id={decision.run_id}
                          phx-value-decision_id={decision.id}
                          class="px-2.5 py-1.5 text-xs"
                        >
                          Attach approved local snapshot
                        </.button>
                        <.link
                          navigate={"/runs/#{decision.run_id}"}
                          class="inline-flex items-center rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-800 hover:bg-slate-50"
                        >
                          Inspect Run
                        </.link>
                        <.link
                          navigate={~p"/setup"}
                          class="inline-flex items-center rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-800 hover:bg-slate-50"
                        >
                          Review Policy in Setup
                        </.link>
                      </div>
                    </div>
                  </.card>
                </div>
              <% end %>
            </div>
          <% end %>
        </section>

        <%!-- Section 3: Decision History (Immutable Audit Log) --%>
        <section id="decision-history-section" class="space-y-4">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 class="text-base font-semibold text-slate-950">Decision History</h2>
              <p class="text-xs text-slate-600">
                Immutable audit log of decisions, pinned full commit SHAs, fixture SHA-256 digests, and outcomes.
              </p>
            </div>
            <.status_badge tone={:neutral}>{length(@history_decisions)} recorded</.status_badge>
          </div>

          <%= if @history_decisions == [] do %>
            <.card>
              <p class="text-sm text-slate-600">No historical decisions recorded yet.</p>
            </.card>
          <% else %>
            <.card class="overflow-hidden">
              <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                  <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                    <tr>
                      <th scope="col" class="px-3 py-2.5">Decided By / At</th>
                      <th scope="col" class="px-3 py-2.5">Approved Scope</th>
                      <th scope="col" class="px-3 py-2.5">Pinned Full SHAs</th>
                      <th scope="col" class="px-3 py-2.5">Fixture SHA-256</th>
                      <th scope="col" class="px-3 py-2.5">Outcome</th>
                    </tr>
                  </thead>
                  <tbody class="divide-y divide-slate-200 bg-white">
                    <%= for decision <- @history_decisions do %>
                      <% ext_action = Map.get(@external_actions_by_decision_id, decision.id) %>
                      <tr id={"history-decision-#{decision.id}"} class="align-top">
                        <td class="whitespace-nowrap px-3 py-3">
                          <div class="font-medium text-slate-900">
                            {decision.decided_by || "system"}
                          </div>
                          <div class="mt-0.5 font-mono text-[11px] text-slate-600">
                            {format_utc(decision.decided_at || decision.updated_at)}
                          </div>
                        </td>

                        <td class="max-w-xs px-3 py-3">
                          <div class="font-medium text-slate-900">
                            {decision.decision_kind}
                            <span :if={decision.check_name} class="font-mono text-slate-600">
                              · {decision.check_name}
                            </span>
                          </div>
                          <p class="mt-0.5 break-words text-slate-700">{decision.exact_operation}</p>
                          <div class="mt-1 text-[11px] text-slate-600">
                            Run
                            <.link navigate={"/runs/#{decision.run_id}"} class="font-mono underline hover:text-slate-950">
                              {short_id(decision.run_id)}
                            </.link>
                            · Policy v{decision.policy_version}
                          </div>
                        </td>

                        <td class="px-3 py-3 space-y-1">
                          <div>
                            <.sha_badge
                              id={"history-base-sha-#{decision.id}"}
                              label="base"
                              sha={decision.base_commit_sha}
                            />
                          </div>
                          <div>
                            <.sha_badge
                              id={"history-cand-sha-#{decision.id}"}
                              label="cand"
                              sha={decision.candidate_commit_sha}
                            />
                          </div>
                          <div :if={decision.target_revision_sha}>
                            <.sha_badge
                              id={"history-ext-sha-#{decision.id}"}
                              label="ext"
                              sha={decision.target_revision_sha}
                            />
                          </div>
                        </td>

                        <td class="max-w-xs px-3 py-3 font-mono text-[11px] text-slate-700">
                          <%= if ext_action && ext_action.payload_digest do %>
                            <.sha_badge
                              id={"history-fixture-sha-#{decision.id}"}
                              sha={ext_action.payload_digest}
                              show_full={true}
                            />
                            <div class="mt-1 text-slate-600">
                              {ext_action.status}
                              <span :if={ext_action.payload_bytes}>
                                · {ext_action.payload_bytes} bytes
                              </span>
                            </div>
                          <% else %>
                            <%= if ext_action do %>
                              <span class="text-slate-700">{ext_action.status}</span>
                              <p :if={ext_action.error_summary} class="mt-0.5 break-all text-rose-700">
                                {ext_action.error_summary}
                              </p>
                            <% else %>
                              <span class="text-slate-600">—</span>
                            <% end %>
                          <% end %>
                        </td>

                        <td class="px-3 py-3">
                          <.status_badge tone={history_status_tone(decision.status)}>
                            {decision.status}
                          </.status_badge>
                          <p :if={non_blank(decision.decision_note)} class="mt-1 break-words text-slate-700">
                            {decision.decision_note}
                          </p>
                          <div :if={decision.status in ["denied", "expired"]} class="mt-2">
                            <button
                              id={"history-attach-snapshot-#{decision.id}"}
                              type="button"
                              phx-click="open_snapshot_form"
                              phx-value-run_id={decision.run_id}
                              phx-value-decision_id={decision.id}
                              class="rounded border border-slate-300 bg-white px-2 py-1 text-[11px] font-medium text-slate-800 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                            >
                              Attach approved local snapshot
                            </button>
                          </div>
                        </td>
                      </tr>
                    <% end %>
                  </tbody>
                </table>
              </div>
            </.card>
          <% end %>
        </section>
      </div>
    <% end %>
    """
  end

  # ---------------------------------------------------------------------------
  # Formatting & View Helpers
  # ---------------------------------------------------------------------------

  defp decision_title(%PendingDecision{decision_kind: "test_access_fetch"} = decision) do
    resource = decode_json_map(decision.resource_canonical)

    case resource["connector"] do
      "azure_devops" -> "Read one Azure DevOps file?"
      nil -> "Read one external test file?"
      other -> "Read one #{other} file?"
    end
  end

  defp decision_title(%PendingDecision{decision_kind: "git_publish_pr"}),
    do: "Publish Draft Pull Request?"

  defp decision_title(%PendingDecision{decision_kind: "human_critical_review"}),
    do: "Record human Critical review?"

  defp decision_title(%PendingDecision{decision_kind: "budget_increase"}),
    do: "Increase Opus turn budget?"

  defp decision_title(%PendingDecision{decision_kind: "scope_expansion"}),
    do: "Approve scope expansion?"

  defp decision_title(%PendingDecision{decision_kind: "effort_mismatch_fallback"}),
    do: "Confirm planner effort fallback?"

  defp decision_title(%PendingDecision{decision_kind: kind}),
    do: "Approve #{kind}?"

  defp test_summary_line(decision, run, task) do
    run_label =
      cond do
        run && non_blank(run.pr_ref) -> run.pr_ref
        run && non_blank(run.pr_url) -> run.pr_url
        run -> "Run #{short_id(run.id)}"
        true -> "Run #{short_id(decision.run_id)}"
      end

    check_label = decision.check_name || (task && task.logical_key) || decision.decision_kind

    worker_label =
      case task && task.worker_profile do
        "haiku_read_only" -> "Haiku"
        "haiku_edit" -> "Haiku"
        "haiku_reviewer" -> "Haiku Reviewer"
        "haiku_max_planner" -> "Haiku Max"
        "opus_planner" -> "Opus"
        "opus_reviewer" -> "Opus Reviewer"
        "deterministic_sandbox" -> "Offline Sandbox"
        "deterministic_git" -> "Git Publisher"
        _ -> "Orchestrator / Policy"
      end

    "#{run_label} · #{check_label} · #{worker_label} · revision #{short_sha(decision.candidate_commit_sha)}"
  end

  defp format_runner_profile("ex_sandbox_bwrap_offline"),
    do: "ExSandbox · Bubblewrap on Linux · Offline"

  defp format_runner_profile(nil), do: "ExSandbox · Bubblewrap on Linux · Offline"
  defp format_runner_profile(other), do: other

  defp validity_statement(%PendingDecision{decision_kind: "test_access_fetch"} = decision) do
    "One fetch for this run and check. Expires at #{format_utc(decision.expires_at)}."
  end

  defp validity_statement(decision) do
    "Single-use grant bound to this run and revision. Expires at #{format_utc(decision.expires_at)}."
  end

  defp policy_rule_for(decision) do
    resource = decode_json_map(decision.resource_canonical)
    resource["policy_rule"] || decision.action_type || "policy_prohibited"
  end

  defp blocked_explanation(decision) do
    resource = decode_json_map(decision.resource_canonical)
    non_blank(decision.exact_operation) || non_blank(resource["reason"]) || "Blocked by policy."
  end

  defp remaining_seconds(%DateTime{} = expires_at, %DateTime{} = now_utc) do
    DateTime.diff(expires_at, now_utc, :second)
  end

  defp remaining_seconds(_, _), do: 0

  defp iso8601_or_blank(%DateTime{} = dt), do: DateTime.to_iso8601(dt)
  defp iso8601_or_blank(_), do: ""

  defp history_status_tone("approved_consumed"), do: :ok
  defp history_status_tone("denied"), do: :warn
  defp history_status_tone("expired"), do: :danger
  defp history_status_tone("invalidated"), do: :danger
  defp history_status_tone(_), do: :neutral

  defp decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp decode_json_map(map) when is_map(map), do: map
  defp decode_json_map(_), do: %{}

  defp default_snapshot_form do
    %{"name" => "", "path" => "", "sha256" => "", "notes" => ""}
  end

  defp parse_optional_int(val) when is_integer(val), do: val

  defp parse_optional_int(val) when is_binary(val) do
    case Integer.parse(String.trim(val)) do
      {n, ""} -> n
      _ -> nil
    end
  end

  defp parse_optional_int(_), do: nil

  defp non_blank(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_blank(_), do: nil

  defp maybe_put_non_blank(map, _key, nil), do: map
  defp maybe_put_non_blank(map, _key, ""), do: map
  defp maybe_put_non_blank(map, key, val), do: Map.put(map, key, val)

  defp maybe_put_int(map, _key, nil), do: map
  defp maybe_put_int(map, key, val) when is_integer(val), do: Map.put(map, key, val)
end
