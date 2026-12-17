defmodule BeamWeb.NewRunLive do
  @moduledoc """
  New Run launch LiveView (`/runs/new`, §6.3 #2).

  Features:
  - Goal or PR link entry with automatic PR URL extraction, non-hijacking
    user-overrideable execution mode switching, and deterministic project
    suggestion (`Beam.Projects.suggest_for_input/1`) requiring explicit
    user confirmation or override.
  - Data source checkboxes: required primary repo, optional companion repos,
    imported sanitized snapshots, and scoped read-only connectors **unchecked by
    default**.
  - Human-friendly spend & runtime limits (`time_limit_sec`, credit limit in
    credits converted to `credit_limit_micros`, stop threshold in `%` converted
    to `credit_stop_threshold_bps`, `effort_fallback_policy`).
  - Deterministic pre-launch preview cached by `{project_id, base_ref, pr_ref, mode}`
    (zero git subprocesses on goal keystrokes), showing exact pinned commit
    SHA(s) (short + full + copyable), explicit pending/unresolved PR head ref
    warnings, execution mode, sandbox profile / fail-closed notice, and initial
    risk classification + Opus allowance.
  - Mount-scoped `creation_request_id` calling
    `Beam.Runs.create_and_start_run/3`, redirecting to `/runs/:id` or
    surfacing a direct link to the active run on
    `{:error, :active_run_already_in_progress}`.
  """

  use BeamWeb, :live_view

  alias Beam.{Preflight, Projects, Runs}
  alias Beam.Git.Mirror
  alias Beam.Routing.RiskEngine
  alias Beam.Schemas.{Project, Run, Validations}
  alias BeamWeb.{NavHooks, RunComponents}

  @default_time_limit_sec 3_600
  @default_credit_limit_micros 10_000_000
  @default_stop_threshold_bps 9_000

  @pr_url_regex ~r{https?://[^\s"'<>]+(?:/pull/\d+|/pullrequest/\d+|/merge_requests/\d+)[^\s"'<>]*}i
  @pr_link_pattern ~r{(?:/pull/\d+|/pullrequest/\d+|/merge_requests/\d+)}i

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Beam.PubSub, Preflight.topic())
    end

    projects = safe_list_projects()
    preflight = Preflight.run(broadcast: false)

    initial_form_data = %{
      "goal" => "",
      "pr_url" => "",
      "pr_ref" => "",
      "base_ref" => "",
      "mode" => "goal",
      "project_id" => "",
      "time_limit_sec" => Integer.to_string(@default_time_limit_sec),
      "credit_limit" => format_micros_as_credits(@default_credit_limit_micros),
      "credit_limit_micros" => Integer.to_string(@default_credit_limit_micros),
      "credit_stop_threshold_pct" => format_bps_as_pct(@default_stop_threshold_bps),
      "credit_stop_threshold_bps" => Integer.to_string(@default_stop_threshold_bps),
      "effort_fallback_policy" => "block_and_ask",
      "companion_repos" => [],
      "include_snapshot" => "false",
      "snapshot_name" => "",
      "snapshot_ref" => "",
      "enabled_connectors" => []
    }

    socket =
      socket
      |> assign(:page_title, "New Run")
      |> assign(:active_nav, :new_run)
      |> assign(:projects, projects)
      |> assign(:preflight, preflight)
      |> assign(:creation_request_id, Validations.uuid7())
      |> assign(:form_data, initial_form_data)
      |> assign(:suggestion, :none)
      |> assign(:project_confirmed?, false)
      |> assign(:mode_locked_by_user?, false)
      |> assign(:mode_auto_switched_notice, nil)
      |> assign(:auto_extracted_pr_url, nil)
      |> assign(:launch_error, nil)
      |> assign(:active_run_conflict, nil)
      |> assign(:preview_commit_key, nil)
      |> assign(:preview_commits, nil)
      |> recompute_preview()

    {:ok, socket}
  end

  @impl true
  def handle_params(params, _uri, socket) do
    case Map.get(params, "project_id") do
      project_id when is_binary(project_id) and project_id != "" ->
        case Enum.find(socket.assigns.projects, &(&1.id == project_id)) do
          %Project{} = project ->
            updated =
              socket.assigns.form_data
              |> Map.put("project_id", project.id)
              |> Map.put("base_ref", project.default_branch || "main")
              |> Map.put("effort_fallback_policy", project.effort_fallback_policy || "block_and_ask")

            {:noreply,
             socket
             |> assign(:form_data, updated)
             |> assign(:project_confirmed?, true)
             |> recompute_preview()}

          nil ->
            {:noreply, socket}
        end

      _ ->
        {:noreply, socket}
    end
  end

  # ---------------------------------------------------------------------------
  # Form & Launch Events
  # ---------------------------------------------------------------------------

  @impl true
  def handle_event("update_form", %{"run" => incoming} = params, socket) do
    prev = socket.assigns.form_data
    target = Map.get(params, "_target")

    {merged, mode_locked?, auto_notice, auto_pr_url} =
      normalize_form_data(
        prev,
        incoming,
        socket.assigns.projects,
        socket.assigns.mode_locked_by_user?,
        socket.assigns.mode_auto_switched_notice,
        socket.assigns.auto_extracted_pr_url,
        target
      )

    confirmed? =
      cond do
        merged["project_id"] != "" and merged["project_id"] != prev["project_id"] -> true
        merged["project_id"] == "" -> false
        true -> socket.assigns.project_confirmed?
      end

    suggestion = compute_suggestion(merged, socket.assigns.projects)

    {:noreply,
     socket
     |> assign(:form_data, merged)
     |> assign(:project_confirmed?, confirmed?)
     |> assign(:mode_locked_by_user?, mode_locked?)
     |> assign(:mode_auto_switched_notice, auto_notice)
     |> assign(:auto_extracted_pr_url, auto_pr_url)
     |> assign(:suggestion, suggestion)
     |> assign(:launch_error, nil)
     |> recompute_preview()}
  end

  def handle_event("confirm_suggested_project", _params, socket) do
    case socket.assigns.suggestion do
      {:ok, %{project: %Project{} = project}} ->
        updated =
          socket.assigns.form_data
          |> Map.put("project_id", project.id)
          |> Map.put("base_ref", project.default_branch || "main")
          |> Map.put("effort_fallback_policy", project.effort_fallback_policy || "block_and_ask")
          |> Map.put("companion_repos", [])
          |> Map.put("enabled_connectors", [])

        {:noreply,
         socket
         |> assign(:form_data, updated)
         |> assign(:project_confirmed?, true)
         |> assign(:launch_error, nil)
         |> recompute_preview()}

      _ ->
        {:noreply, socket}
    end
  end

  def handle_event("launch_run", %{"run" => incoming}, socket) do
    {form_data, mode_locked?, auto_notice, auto_pr_url} =
      normalize_form_data(
        socket.assigns.form_data,
        incoming,
        socket.assigns.projects,
        socket.assigns.mode_locked_by_user?,
        socket.assigns.mode_auto_switched_notice,
        socket.assigns.auto_extracted_pr_url,
        nil
      )

    project_id = String.trim(form_data["project_id"] || "")
    project = Enum.find(socket.assigns.projects, &(&1.id == project_id))

    mode = if form_data["mode"] in Run.modes(), do: form_data["mode"], else: "goal"
    raw_goal = String.trim(form_data["goal"] || "")
    pr_url = blank_to_nil(form_data["pr_url"]) || extract_pr_url(raw_goal)
    pr_ref = blank_to_nil(form_data["pr_ref"])

    effective_goal =
      cond do
        raw_goal != "" -> raw_goal
        mode == "pr_review" and is_binary(pr_url) -> "Review pull request #{pr_url}"
        true -> ""
      end

    socket =
      socket
      |> assign(:form_data, Map.put(form_data, "pr_url", pr_url || ""))
      |> assign(:mode_locked_by_user?, mode_locked?)
      |> assign(:mode_auto_switched_notice, auto_notice)
      |> assign(:auto_extracted_pr_url, auto_pr_url)

    cond do
      is_nil(project) ->
        {:noreply,
         socket
         |> assign(:launch_error, "Select or confirm a registered project before launching a run.")
         |> recompute_preview()}

      effective_goal == "" ->
        {:noreply,
         socket
         |> assign(:launch_error, "Enter a goal description or PR link before launching a run.")
         |> recompute_preview()}

      true ->
        creation_request_id =
          blank_to_nil(incoming["creation_request_id"]) || socket.assigns.creation_request_id

        data_sources = build_data_sources(project, form_data)
        base_ref = blank_to_nil(form_data["base_ref"]) || project.default_branch || "main"
        credit_limit_micros = resolve_credit_limit_micros(incoming, form_data)
        stop_threshold_bps = resolve_stop_threshold_bps(incoming, form_data)

        launch_params =
          %{
            project_id: project.id,
            mode: mode,
            goal: effective_goal,
            pr_url: pr_url,
            pr_ref: pr_ref,
            base_ref: base_ref,
            read_only_mode: mode == "pr_review",
            data_sources: data_sources,
            time_limit_sec: parse_pos_int(form_data["time_limit_sec"], @default_time_limit_sec),
            credit_limit_micros: credit_limit_micros,
            credit_stop_threshold_bps: stop_threshold_bps,
            effort_fallback_policy:
              form_data["effort_fallback_policy"] || project.effort_fallback_policy || "block_and_ask",
            creation_request_id: creation_request_id,
            environment_digest: socket.assigns.preflight.environment_digest
          }

        case Runs.create_and_start_run(launch_params, socket.assigns.current_operator) do
          {:ok, %Run{} = run} ->
            {:noreply, push_navigate(socket, to: ~p"/runs/#{run.id}")}

          {:error, :active_run_already_in_progress} ->
            socket = NavHooks.refresh_nav_assigns(socket)

            {:noreply,
             socket
             |> assign(:active_run_conflict, socket.assigns.active_run_summary)
             |> assign(
               :launch_error,
               "Another active run is already in progress. Only one active run is allowed at a time."
             )
             |> recompute_preview()}

          {:error, :request_id_conflict} ->
            {:noreply,
             socket
             |> assign(
               :launch_error,
               "This form's creation_request_id was already used with different parameters. Refresh to launch a new run."
             )
             |> recompute_preview()}

          {:error, reason} ->
            {:noreply,
             socket
             |> assign(:launch_error, "Unable to start run: #{format_launch_error(reason)}")
             |> recompute_preview()}
        end
    end
  end

  # ---------------------------------------------------------------------------
  # PubSub Updates
  # ---------------------------------------------------------------------------

  @impl true
  def handle_info({:run_summary_updated, _info}, socket) do
    if is_nil(socket.assigns[:active_run_summary]) do
      {:noreply, assign(socket, :active_run_conflict, nil)}
    else
      {:noreply, socket}
    end
  end

  def handle_info({:preflight_updated, report}, socket) do
    {:noreply, assign(socket, :preflight, report)}
  end

  def handle_info(_other, socket), do: {:noreply, socket}

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      New Run
      <:subtitle>
        Submit a goal or PR link against a registered project with pinned immutable commits, offline sandbox policy, and strict spend bounds.
        Operator: <span class="font-mono text-xs text-slate-900">{@current_operator.id}</span>
      </:subtitle>
      <:actions>
        <.link
          navigate={~p"/setup"}
          class="rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-800 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
        >
          Manage Projects &rarr;
        </.link>
      </:actions>
    </.page_header>

    <% active_run_for_banner = @active_run_conflict || assigns[:active_run_summary] %>
    <div
      :if={active_run_for_banner}
      id="active-run-conflict-banner"
      role="alert"
      class={[
        "mb-6 flex flex-wrap items-center justify-between gap-3 rounded-xl border px-4 py-3.5 text-sm shadow-2xs",
        if(@active_run_conflict,
          do: "border-rose-300 bg-rose-50 text-rose-950",
          else: "border-amber-300 bg-amber-50 text-amber-950"
        )
      ]}
    >
      <div>
        <div class="font-semibold">
          <%= if @active_run_conflict do %>
            Active run already in progress — concurrent launch blocked
          <% else %>
            An active run is currently holding the single-machine run slot
          <% end %>
        </div>
        <p class="mt-0.5 text-xs opacity-90">
          Status: <span class="font-mono font-semibold">{active_run_for_banner.status}</span>
          · Goal: {active_run_for_banner.goal}
        </p>
      </div>
      <.link
        navigate={~p"/runs/#{active_run_for_banner.id}"}
        id="active-run-direct-link"
        class="inline-flex items-center gap-1 rounded-md bg-slate-950 px-3 py-1.5 text-xs font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-slate-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
      >
        Open active run &rarr;
      </.link>
    </div>

    <div
      :if={@launch_error}
      id="new-run-error"
      role="alert"
      class="mb-6 rounded-lg border border-rose-300 bg-rose-50 px-4 py-3 text-sm text-rose-950"
    >
      {@launch_error}
    </div>

    <div class="grid gap-6 lg:grid-cols-12">
      <div class="lg:col-span-7">
        <.card>
          <:header>
            <div class="flex items-center justify-between">
              <h2 class="text-sm font-semibold text-slate-950">Run Configuration</h2>
              <span
                class="font-mono text-[11px] text-slate-600"
                title={"Idempotency creation_request_id: #{@creation_request_id}"}
              >
                req {String.slice(@creation_request_id, 0, 8)}
              </span>
            </div>
          </:header>

          <%= if @projects == [] do %>
            <div class="rounded-lg border border-dashed border-slate-300 bg-slate-50 p-6 text-center">
              <p class="text-sm font-semibold text-slate-900">No projects registered</p>
              <p class="mt-1 text-xs text-slate-600">
                Register at least one repository in Setup before launching a run.
              </p>
              <div class="mt-4">
                <.link
                  navigate={~p"/setup"}
                  class="inline-flex items-center rounded-md bg-slate-950 px-3.5 py-2 text-xs font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-slate-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                >
                  Go to Setup &rarr;
                </.link>
              </div>
            </div>
          <% else %>
            <form
              id="new-run-form"
              phx-change="update_form"
              phx-submit="launch_run"
              class="space-y-5"
            >
              <input
                type="hidden"
                name="run[creation_request_id]"
                value={@creation_request_id}
              />

              <div>
                <label for="run_goal" class="block text-xs font-semibold text-slate-800">
                  Goal or PR Link *
                </label>
                <textarea
                  id="run_goal"
                  name="run[goal]"
                  rows="3"
                  phx-debounce="300"
                  placeholder="Describe the investigation, bug fix, or paste a PR URL (e.g., https://github.com/org/repo/pull/248)..."
                  class="beam-field mt-1"
                >{@form_data["goal"]}</textarea>
                <p
                  :if={@mode_auto_switched_notice}
                  id="mode-auto-switch-notice"
                  role="status"
                  class="mt-1.5 rounded-md border border-sky-200 bg-sky-50 px-2.5 py-1.5 text-xs text-sky-900"
                >
                  {@mode_auto_switched_notice}
                </p>
              </div>

              <div class="grid gap-4 sm:grid-cols-3">
                <div>
                  <label for="run_mode" class="block text-xs font-semibold text-slate-800">
                    Execution Mode
                  </label>
                  <select id="run_mode" name="run[mode]" class="beam-field mt-1">
                    <option value="goal" selected={@form_data["mode"] == "goal"}>
                      Goal / Investigation
                    </option>
                    <option value="bug_fix" selected={@form_data["mode"] == "bug_fix"}>
                      Bug Fix (Reproduce &rarr; Fix)
                    </option>
                    <option value="pr_review" selected={@form_data["mode"] == "pr_review"}>
                      Read-only PR Review
                    </option>
                  </select>
                </div>

                <div>
                  <label for="run_pr_url" class="block text-xs font-semibold text-slate-800">
                    PR URL (optional)
                  </label>
                  <input
                    id="run_pr_url"
                    type="text"
                    name="run[pr_url]"
                    value={@form_data["pr_url"]}
                    phx-debounce="300"
                    placeholder="https://.../pull/248"
                    class="beam-field beam-field-mono mt-1"
                  />
                </div>

                <div>
                  <label for="run_pr_ref" class="block text-xs font-semibold text-slate-800">
                    PR Head Ref / Branch
                  </label>
                  <input
                    id="run_pr_ref"
                    type="text"
                    name="run[pr_ref]"
                    value={@form_data["pr_ref"]}
                    phx-debounce="300"
                    placeholder="feature/checkout-fix"
                    class="beam-field beam-field-mono mt-1"
                  />
                </div>
              </div>

              <div class="space-y-2.5 rounded-lg border border-slate-200 bg-slate-50/70 p-3.5">
                <div class="flex flex-wrap items-center justify-between gap-2">
                  <span class="block text-xs font-semibold text-slate-900">
                    Target Project &amp; Base Ref *
                  </span>
                  <span
                    :if={@selected_project}
                    class="font-mono text-[11px] text-slate-600"
                  >
                    policy v{@selected_project.policy_version}
                  </span>
                </div>

                <div
                  :if={match?({:ok, _}, @suggestion)}
                  id="project-suggestion-banner"
                  class="flex flex-wrap items-center justify-between gap-2 rounded-md border border-sky-200 bg-sky-50 px-3 py-2 text-xs text-sky-950"
                >
                  <% {:ok, %{project: suggested, reason: reason}} = @suggestion %>
                  <div>
                    <span class="font-semibold">Suggested project:</span>
                    <span class="font-mono font-semibold">{suggested.name}</span>
                    <span class="text-sky-800">({format_suggestion_reason(reason)})</span>
                  </div>
                  <button
                    :if={@form_data["project_id"] != suggested.id}
                    type="button"
                    id="confirm-suggested-project-btn"
                    phx-click="confirm_suggested_project"
                    class="rounded-md bg-sky-900 px-2.5 py-1 text-xs font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-sky-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-sky-900"
                  >
                    Confirm {suggested.name}
                  </button>
                  <span
                    :if={@form_data["project_id"] == suggested.id}
                    class="font-mono text-[11px] font-semibold text-emerald-800"
                  >
                    Confirmed
                  </span>
                </div>

                <div class="grid gap-3 sm:grid-cols-3">
                  <div class="sm:col-span-2">
                    <label for="run_project_id" class="block text-xs font-semibold text-slate-800">
                      Registered Project (Explicit Confirmation / Override) *
                    </label>
                    <select id="run_project_id" name="run[project_id]" class="beam-field mt-1">
                      <option value="">Select or confirm a registered project...</option>
                      <option
                        :for={proj <- @projects}
                        value={proj.id}
                        selected={@form_data["project_id"] == proj.id}
                      >
                        {proj.name} ({proj.default_branch})
                      </option>
                    </select>
                  </div>

                  <div>
                    <label for="run_base_ref" class="block text-xs font-semibold text-slate-800">
                      Base Branch / Commit Ref
                    </label>
                    <input
                      id="run_base_ref"
                      type="text"
                      name="run[base_ref]"
                      value={@form_data["base_ref"]}
                      phx-debounce="300"
                      placeholder={(@selected_project && @selected_project.default_branch) || "main"}
                      class="beam-field beam-field-mono mt-1"
                    />
                  </div>
                </div>
              </div>

              <fieldset class="space-y-3 rounded-lg border border-slate-200 p-3.5">
                <legend class="px-1 text-xs font-semibold uppercase tracking-wide text-slate-700">
                  Data Sources &amp; Read-Only Connectors
                </legend>

                <label class="flex items-start gap-2.5 text-sm text-slate-800">
                  <input type="checkbox" checked disabled class="mt-0.5 rounded border-slate-300" />
                  <span>
                    <span class="font-medium text-slate-950">Primary repository (required)</span>
                    <span :if={@selected_project} class="block break-all font-mono text-xs text-slate-600">
                      {@selected_project.repo_url}
                    </span>
                  </span>
                </label>

                <div :if={@companion_repos != []} class="border-t border-slate-100 pt-2.5">
                  <div class="text-xs font-semibold text-slate-700">Allowed Companion Repositories</div>
                  <div class="mt-1.5 space-y-1.5">
                    <label
                      :for={comp <- @companion_repos}
                      class="flex items-center gap-2 text-xs text-slate-700"
                    >
                      <input
                        type="checkbox"
                        name="run[companion_repos][]"
                        value={comp.value}
                        checked={comp.value in (@form_data["companion_repos"] || [])}
                        class="rounded border-slate-300"
                      />
                      <span class="font-mono">{comp.label}</span>
                    </label>
                  </div>
                </div>

                <div class="border-t border-slate-100 pt-2.5">
                  <label class="flex items-center gap-2 text-xs font-semibold text-slate-700">
                    <input
                      id="run_include_snapshot"
                      type="checkbox"
                      name="run[include_snapshot]"
                      value="true"
                      checked={@form_data["include_snapshot"] == "true"}
                      class="rounded border-slate-300"
                    />
                    <span>Attach imported sanitized snapshot / fixture</span>
                  </label>
                  <div
                    :if={@form_data["include_snapshot"] == "true"}
                    class="mt-2.5 grid gap-3 sm:grid-cols-2"
                  >
                    <div>
                      <label for="run_snapshot_name" class="block text-[11px] font-semibold text-slate-700">
                        Snapshot Name
                      </label>
                      <input
                        id="run_snapshot_name"
                        type="text"
                        name="run[snapshot_name]"
                        value={@form_data["snapshot_name"]}
                        phx-debounce="300"
                        placeholder="dns-export-sanitized.json"
                        class="beam-field beam-field-mono mt-1"
                      />
                    </div>
                    <div>
                      <label for="run_snapshot_ref" class="block text-[11px] font-semibold text-slate-700">
                        Snapshot Reference / Path
                      </label>
                      <input
                        id="run_snapshot_ref"
                        type="text"
                        name="run[snapshot_ref]"
                        value={@form_data["snapshot_ref"]}
                        phx-debounce="300"
                        placeholder="snapshot://local/dns-2026-12-17"
                        class="beam-field beam-field-mono mt-1"
                      />
                    </div>
                  </div>
                </div>

                <div class="border-t border-slate-100 pt-2.5">
                  <div class="flex flex-wrap items-center justify-between gap-1">
                    <span class="text-xs font-semibold text-slate-700">
                      Scoped Read-Only Connectors
                    </span>
                    <span class="font-mono text-[11px] text-slate-600">
                      Unchecked by default
                    </span>
                  </div>
                  <%= if @project_connectors == [] do %>
                    <p class="mt-1 text-xs text-slate-600">
                      No read-only connectors configured for this project.
                    </p>
                  <% else %>
                    <div class="mt-1.5 space-y-1.5">
                      <label
                        :for={conn <- @project_connectors}
                        class="flex items-center gap-2 text-xs text-slate-700"
                      >
                        <input
                          type="checkbox"
                          id={"connector-opt-#{conn.index}"}
                          name="run[enabled_connectors][]"
                          value={conn.value}
                          checked={conn.value in (@form_data["enabled_connectors"] || [])}
                          class="rounded border-slate-300"
                        />
                        <span class="font-mono font-medium text-slate-900">{conn.connector}</span>
                        <span class="text-slate-600">({conn.scope})</span>
                      </label>
                    </div>
                  <% end %>
                </div>
              </fieldset>

              <fieldset class="space-y-3 rounded-lg border border-slate-200 p-3.5">
                <legend class="px-1 text-xs font-semibold uppercase tracking-wide text-slate-700">
                  Runtime, Credit &amp; Effort Bounds
                </legend>

                <div class="grid gap-3 sm:grid-cols-2">
                  <div>
                    <label for="run_time_limit_sec" class="block text-xs font-semibold text-slate-800">
                      Time Limit (seconds)
                    </label>
                    <input
                      id="run_time_limit_sec"
                      type="number"
                      min="60"
                      max="86400"
                      name="run[time_limit_sec]"
                      value={@form_data["time_limit_sec"]}
                      phx-debounce="300"
                      class="beam-field beam-field-mono mt-1"
                    />
                  </div>

                  <div>
                    <label for="run_credit_limit" class="block text-xs font-semibold text-slate-800">
                      Credit Limit (credits)
                    </label>
                    <input
                      id="run_credit_limit"
                      type="number"
                      min="0"
                      step="0.1"
                      name="run[credit_limit]"
                      value={@form_data["credit_limit"]}
                      phx-debounce="300"
                      class="beam-field beam-field-mono mt-1"
                    />
                    <p class="mt-0.5 font-mono text-[11px] text-slate-600">
                      Target: {RunComponents.format_credits(parse_credits_to_micros(@form_data["credit_limit"], default_credit_limit_micros()))}
                    </p>
                  </div>

                  <div>
                    <label for="run_credit_stop_threshold_pct" class="block text-xs font-semibold text-slate-800">
                      Delayed-Metering Stop Threshold (%)
                    </label>
                    <input
                      id="run_credit_stop_threshold_pct"
                      type="number"
                      min="10"
                      max="100"
                      step="1"
                      name="run[credit_stop_threshold_pct]"
                      value={@form_data["credit_stop_threshold_pct"]}
                      phx-debounce="300"
                      class="beam-field beam-field-mono mt-1"
                    />
                    <p class="mt-0.5 font-mono text-[11px] text-slate-600">
                      Halt paid dispatch at {RunComponents.format_bps_pct(parse_pct_to_bps(@form_data["credit_stop_threshold_pct"], default_stop_threshold_bps()))} when metering lags
                    </p>
                  </div>

                  <div>
                    <label for="run_effort_fallback_policy" class="block text-xs font-semibold text-slate-800">
                      Effort Fallback Policy
                    </label>
                    <select
                      id="run_effort_fallback_policy"
                      name="run[effort_fallback_policy]"
                      class="beam-field mt-1"
                    >
                      <option
                        value="block_and_ask"
                        selected={@form_data["effort_fallback_policy"] == "block_and_ask"}
                      >
                        block_and_ask (default · 0 silent Opus)
                      </option>
                      <option
                        value="downgrade_to_haiku_standard"
                        selected={@form_data["effort_fallback_policy"] == "downgrade_to_haiku_standard"}
                      >
                        downgrade_to_haiku_standard (Haiku Max only)
                      </option>
                    </select>
                  </div>
                </div>
              </fieldset>

              <div class="flex flex-wrap items-center justify-between gap-3 border-t border-slate-100 pt-4">
                <p
                  :if={assigns[:active_run_summary] != nil}
                  class="text-xs font-medium text-amber-900"
                >
                  Start Run is disabled while an active run holds the single-machine slot.
                </p>
                <div class="ml-auto">
                  <.button
                    type="submit"
                    variant={:primary}
                    id="start-run-submit"
                    disabled={assigns[:active_run_summary] != nil}
                    phx-disable-with="Starting run..."
                  >
                    Start Run
                  </.button>
                </div>
              </div>
            </form>
          <% end %>
        </.card>
      </div>

      <div class="lg:col-span-5">
        <.card class="lg:sticky lg:top-20">
          <:header>
            <div class="flex items-center justify-between gap-2">
              <h2 class="text-sm font-semibold text-slate-950">Deterministic Pre-Launch Preview</h2>
              <span class="font-mono text-[11px] text-slate-600">zero model calls</span>
            </div>
          </:header>

          <dl id="pre-launch-preview" class="space-y-4 text-sm">
            <div>
              <dt class="text-xs font-semibold uppercase tracking-wide text-slate-600">
                Execution Mode
              </dt>
              <dd class="mt-1 flex flex-wrap items-center gap-2">
                <%= if @form_data["mode"] == "pr_review" do %>
                  <RunComponents.status_badge status="read_only" label="Read-only PR Review" />
                  <span class="text-xs text-slate-600">0 writable paths · publish disabled</span>
                <% else %>
                  <RunComponents.status_badge status="ready" label="Ready · Goal / Bug Fix" />
                  <span class="text-xs text-slate-600">
                    Isolated detached worktrees for edit tasks
                  </span>
                <% end %>
              </dd>
            </div>

            <div class="border-t border-slate-100 pt-3">
              <dt class="text-xs font-semibold uppercase tracking-wide text-slate-600">
                Pinned Commit(s)
              </dt>
              <dd class="mt-1.5 space-y-2">
                <%= if @preview.base_commit_sha do %>
                  <div class="space-y-1">
                    <RunComponents.sha_badge
                      id="preview-base-sha"
                      sha={@preview.base_commit_sha}
                      label="base"
                      show_full={true}
                    />
                  </div>
                  <div :if={@preview.head_commit_sha} class="space-y-1">
                    <RunComponents.sha_badge
                      id="preview-head-sha"
                      sha={@preview.head_commit_sha}
                      label="head"
                      show_full={true}
                    />
                  </div>
                  <div
                    :if={@preview.head_ref_warning}
                    id="preview-pr-head-warning"
                    role="status"
                    class="rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-xs text-amber-950"
                  >
                    <%= case @preview.head_ref_warning do %>
                      <% :missing_pr_ref -> %>
                        <span class="font-semibold">PR head ref pending</span> — enter a PR Head Ref / Branch to preview and pin the head commit (not duplicating base SHA).
                      <% {:unresolved_pr_ref, ref} -> %>
                        <span class="font-semibold">PR head ref unresolved locally:</span>
                        <code class="rounded bg-amber-100 px-1 py-0.5 font-mono text-[11px] text-amber-950">{ref}</code>
                        is not in the local mirror yet and will be resolved at launch (not substituting base SHA).
                    <% end %>
                  </div>
                <% else %>
                  <p class="text-xs text-slate-600">
                    <%= case @preview.commit_note do %>
                      <% {:remote_fetch, ref} -> %>
                        Commit SHA for <code class="rounded bg-slate-100 px-1 py-0.5 font-mono text-[11px] text-slate-900">{ref}</code> will be fetched and pinned from origin at launch.
                      <% {:ref_not_local, ref} -> %>
                        Ref <code class="rounded bg-slate-100 px-1 py-0.5 font-mono text-[11px] text-slate-900">{ref}</code> not yet in local mirror; will resolve and pin at launch.
                      <% :select_project -> %>
                        Select or confirm a project to preview exact pinned commit SHAs.
                      <% _ -> %>
                        Commit SHA will be pinned from origin at launch.
                    <% end %>
                  </p>
                <% end %>
              </dd>
            </div>

            <div class="border-t border-slate-100 pt-3">
              <dt class="text-xs font-semibold uppercase tracking-wide text-slate-600">
                Sandbox Profile
              </dt>
              <dd class="mt-1">
                <%= if @preflight.sandbox.status == :blocked_fail_closed do %>
                  <div class="rounded-md border border-rose-300 bg-rose-50 px-3 py-2 text-xs text-rose-950">
                    <span class="font-semibold">Blocked — Fail-Closed (No Linux Worker)</span>
                    <p class="mt-0.5 text-rose-900">
                      Offline tests will remain fail-closed until a Linux ExSandbox + Bubblewrap worker is connected.
                    </p>
                  </div>
                <% else %>
                  <div class="flex flex-wrap items-center gap-2">
                    <span class="font-mono text-xs font-semibold text-slate-900">
                      ExSandbox · Bubblewrap on Linux · Offline
                    </span>
                    <span class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-700">
                      {@preflight.sandbox.profile}
                    </span>
                  </div>
                <% end %>
              </dd>
            </div>

            <div class="border-t border-slate-100 pt-3">
              <dt class="text-xs font-semibold uppercase tracking-wide text-slate-600">
                Initial Risk &amp; Opus Allowance
              </dt>
              <dd class="mt-1.5 space-y-1.5">
                <div class="flex flex-wrap items-center gap-2">
                  <RunComponents.risk_badge
                    risk={@preview.risk.risk_category}
                    reason={clean_backticks(@preview.risk.reason_summary)}
                  />
                  <span class="font-mono text-xs text-slate-800 tabular-nums">
                    Opus allowance: {@preview.risk.opus_turn_allowance} {if @preview.risk.opus_turn_allowance == 1, do: "turn", else: "turns"}
                  </span>
                </div>
                <p class="text-xs text-slate-600">{clean_backticks(@preview.risk.reason_summary)}</p>
                <p
                  :if={@preview.risk.opus_final_review_required}
                  class="text-xs font-medium text-rose-800"
                >
                  Mandatory Critical final review (1 Opus turn strictly preserved for exact candidate commit).
                </p>
              </dd>
            </div>
          </dl>
        </.card>
      </div>
    </div>
    """
  end

  # ---------------------------------------------------------------------------
  # Deterministic Preview & Form Normalization Helpers
  # ---------------------------------------------------------------------------

  defp recompute_preview(socket) do
    form_data = socket.assigns.form_data
    project = Enum.find(socket.assigns.projects, &(&1.id == form_data["project_id"]))

    companion_repos = decode_companion_options(project)
    project_connectors = decode_connector_options(project)

    risk =
      RiskEngine.classify(project, %{
        goal: form_data["goal"] || ""
      })

    base_ref = blank_to_nil(form_data["base_ref"]) || (project && project.default_branch) || "main"
    pr_ref = blank_to_nil(form_data["pr_ref"])
    mode = form_data["mode"] || "goal"
    commit_key = {project && project.id, base_ref, pr_ref, mode}

    commits =
      if commit_key == socket.assigns[:preview_commit_key] and socket.assigns[:preview_commits] != nil do
        socket.assigns.preview_commits
      else
        resolve_preview_commits(project, base_ref, pr_ref, mode)
      end

    {base_sha, head_sha, commit_note, head_ref_warning} = commits

    preview = %{
      base_commit_sha: base_sha,
      head_commit_sha: head_sha,
      commit_note: commit_note,
      head_ref_warning: head_ref_warning,
      risk: risk
    }

    socket
    |> assign(:selected_project, project)
    |> assign(:companion_repos, companion_repos)
    |> assign(:project_connectors, project_connectors)
    |> assign(:preview_commit_key, commit_key)
    |> assign(:preview_commits, commits)
    |> assign(:preview, preview)
  end

  defp resolve_preview_commits(nil, _base_ref, _pr_ref, _mode) do
    {nil, nil, :select_project, nil}
  end

  defp resolve_preview_commits(%Project{} = project, base_ref, pr_ref, mode) do
    repo_path =
      cond do
        is_binary(project.local_mirror_path) and File.exists?(Path.join(project.local_mirror_path, "HEAD")) ->
          project.local_mirror_path

        is_binary(project.repo_url) and File.dir?(project.repo_url) ->
          project.repo_url

        true ->
          nil
      end

    case repo_path do
      nil ->
        {nil, nil, {:remote_fetch, base_ref}, nil}

      local_path ->
        case Mirror.pin_commit(local_path, base_ref) do
          {:ok, base_sha} ->
            {head_sha, head_warning} =
              cond do
                mode != "pr_review" ->
                  {nil, nil}

                is_nil(pr_ref) ->
                  {nil, :missing_pr_ref}

                true ->
                  case Mirror.pin_commit(local_path, pr_ref) do
                    {:ok, sha} -> {sha, nil}
                    {:error, _} -> {nil, {:unresolved_pr_ref, pr_ref}}
                  end
              end

            {base_sha, head_sha, nil, head_warning}

          {:error, _} ->
            {nil, nil, {:ref_not_local, base_ref}, nil}
        end
    end
  rescue
    _ -> {nil, nil, :fallback, nil}
  end

  defp normalize_form_data(
         prev,
         incoming,
         projects,
         prev_mode_locked?,
         prev_auto_notice,
         prev_auto_pr_url,
         target
       ) do
    project_id = Map.get(incoming, "project_id", prev["project_id"]) || ""
    project = Enum.find(projects, &(&1.id == project_id))
    project_changed? = project_id != prev["project_id"]

    goal = Map.get(incoming, "goal", prev["goal"]) || ""
    incoming_pr_url = Map.get(incoming, "pr_url", prev["pr_url"]) || ""
    extracted_from_goal = extract_pr_url(goal)
    user_editing_pr_url? = target == ["run", "pr_url"]

    {resolved_pr_url, next_auto_pr_url} =
      cond do
        user_editing_pr_url? ->
          {incoming_pr_url, nil}

        is_binary(extracted_from_goal) and
            (String.trim(incoming_pr_url) == "" or
               (is_binary(prev_auto_pr_url) and incoming_pr_url == prev_auto_pr_url)) ->
          {extracted_from_goal, extracted_from_goal}

        true ->
          {incoming_pr_url, prev_auto_pr_url}
      end

    incoming_mode = Map.get(incoming, "mode")
    requested_mode = incoming_mode || prev["mode"] || "goal"

    user_changed_mode? =
      (is_binary(incoming_mode) and incoming_mode != prev["mode"]) or target == ["run", "mode"]

    mode_locked? = prev_mode_locked? or user_changed_mode?

    {resolved_mode, next_auto_notice} =
      cond do
        user_changed_mode? ->
          {requested_mode, nil}

        not mode_locked? and prev["mode"] == "goal" and requested_mode == "goal" and
            looks_like_pr_link?(goal, resolved_pr_url) ->
          {"pr_review",
           "Switched to Read-only PR Review because a PR link was detected. Switch Execution Mode back to Goal or Bug Fix anytime."}

        true ->
          {requested_mode, prev_auto_notice}
      end

    default_base_ref =
      cond do
        project_changed? and project != nil -> project.default_branch || "main"
        true -> Map.get(incoming, "base_ref", prev["base_ref"]) || ""
      end

    default_effort_policy =
      cond do
        project_changed? and project != nil ->
          project.effort_fallback_policy || "block_and_ask"

        true ->
          Map.get(incoming, "effort_fallback_policy", prev["effort_fallback_policy"]) ||
            "block_and_ask"
      end

    {credit_limit_str, credit_limit_micros_str} =
      normalize_credit_fields(prev, incoming)

    {stop_pct_str, stop_bps_str} =
      normalize_threshold_fields(prev, incoming)

    companions =
      if project_changed? do
        []
      else
        incoming |> Map.get("companion_repos", []) |> List.wrap() |> Enum.filter(&is_binary/1)
      end

    connectors =
      if project_changed? do
        []
      else
        incoming |> Map.get("enabled_connectors", []) |> List.wrap() |> Enum.filter(&is_binary/1)
      end

    merged = %{
      "goal" => goal,
      "pr_url" => resolved_pr_url,
      "pr_ref" => Map.get(incoming, "pr_ref", prev["pr_ref"]) || "",
      "base_ref" => default_base_ref,
      "mode" => resolved_mode,
      "project_id" => project_id,
      "time_limit_sec" =>
        Map.get(incoming, "time_limit_sec", prev["time_limit_sec"]) ||
          Integer.to_string(@default_time_limit_sec),
      "credit_limit" => credit_limit_str,
      "credit_limit_micros" => credit_limit_micros_str,
      "credit_stop_threshold_pct" => stop_pct_str,
      "credit_stop_threshold_bps" => stop_bps_str,
      "effort_fallback_policy" => default_effort_policy,
      "companion_repos" => companions,
      "include_snapshot" =>
        if(Map.get(incoming, "include_snapshot") == "true", do: "true", else: "false"),
      "snapshot_name" => Map.get(incoming, "snapshot_name", prev["snapshot_name"]) || "",
      "snapshot_ref" => Map.get(incoming, "snapshot_ref", prev["snapshot_ref"]) || "",
      "enabled_connectors" => connectors
    }

    {merged, mode_locked?, next_auto_notice, next_auto_pr_url}
  end

  defp normalize_credit_fields(prev, incoming) do
    cond do
      Map.has_key?(incoming, "credit_limit") ->
        raw = to_string(incoming["credit_limit"] || "")
        micros = parse_credits_to_micros(raw, @default_credit_limit_micros)
        {raw, Integer.to_string(micros)}

      Map.has_key?(incoming, "credit_limit_micros") ->
        raw_micros = to_string(incoming["credit_limit_micros"] || "")
        micros = parse_non_neg_int(raw_micros, @default_credit_limit_micros)
        {format_micros_as_credits(micros), Integer.to_string(micros)}

      true ->
        {
          prev["credit_limit"] || format_micros_as_credits(@default_credit_limit_micros),
          prev["credit_limit_micros"] || Integer.to_string(@default_credit_limit_micros)
        }
    end
  end

  defp normalize_threshold_fields(prev, incoming) do
    cond do
      Map.has_key?(incoming, "credit_stop_threshold_pct") ->
        raw = to_string(incoming["credit_stop_threshold_pct"] || "")
        bps = parse_pct_to_bps(raw, @default_stop_threshold_bps)
        {raw, Integer.to_string(bps)}

      Map.has_key?(incoming, "credit_stop_threshold_bps") ->
        raw_bps = to_string(incoming["credit_stop_threshold_bps"] || "")
        bps = parse_int_clamped(raw_bps, @default_stop_threshold_bps, 1_000, 10_000)
        {format_bps_as_pct(bps), Integer.to_string(bps)}

      true ->
        {
          prev["credit_stop_threshold_pct"] || format_bps_as_pct(@default_stop_threshold_bps),
          prev["credit_stop_threshold_bps"] || Integer.to_string(@default_stop_threshold_bps)
        }
    end
  end

  defp resolve_credit_limit_micros(incoming, form_data) do
    cond do
      Map.has_key?(incoming, "credit_limit") ->
        parse_credits_to_micros(incoming["credit_limit"], @default_credit_limit_micros)

      Map.has_key?(incoming, "credit_limit_micros") ->
        parse_non_neg_int(incoming["credit_limit_micros"], @default_credit_limit_micros)

      true ->
        parse_non_neg_int(form_data["credit_limit_micros"], @default_credit_limit_micros)
    end
  end

  defp resolve_stop_threshold_bps(incoming, form_data) do
    cond do
      Map.has_key?(incoming, "credit_stop_threshold_pct") ->
        parse_pct_to_bps(incoming["credit_stop_threshold_pct"], @default_stop_threshold_bps)

      Map.has_key?(incoming, "credit_stop_threshold_bps") ->
        parse_int_clamped(
          incoming["credit_stop_threshold_bps"],
          @default_stop_threshold_bps,
          1_000,
          10_000
        )

      true ->
        parse_int_clamped(
          form_data["credit_stop_threshold_bps"],
          @default_stop_threshold_bps,
          1_000,
          10_000
        )
    end
  end

  defp compute_suggestion(form_data, projects) do
    combined =
      [form_data["pr_url"], form_data["goal"]]
      |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))
      |> Enum.join(" ")

    Projects.suggest_for_input(combined, projects: projects)
  end

  defp build_data_sources(%Project{} = project, form_data) do
    primary = [
      %{
        "kind" => "primary_repo",
        "repo_url" => project.repo_url,
        "branch" => blank_to_nil(form_data["base_ref"]) || project.default_branch
      }
    ]

    companions =
      Enum.map(form_data["companion_repos"] || [], fn repo_url ->
        %{"kind" => "companion_repo", "repo_url" => repo_url}
      end)

    snapshots =
      if form_data["include_snapshot"] == "true" do
        name = blank_to_nil(form_data["snapshot_name"]) || "sanitized-snapshot"
        ref = blank_to_nil(form_data["snapshot_ref"]) || "snapshot://local/#{name}"
        [%{"kind" => "imported_snapshot", "name" => name, "source_ref" => ref}]
      else
        []
      end

    connectors =
      Enum.map(form_data["enabled_connectors"] || [], fn conn_val ->
        %{"kind" => "read_only_connector", "connector" => conn_val}
      end)

    primary ++ companions ++ snapshots ++ connectors
  end

  defp decode_companion_options(nil), do: []

  defp decode_companion_options(%Project{allowed_companion_repos_json: json}) do
    case Jason.decode(json || "[]") do
      {:ok, list} when is_list(list) ->
        Enum.flat_map(list, fn
          url when is_binary(url) ->
            [%{value: url, label: url}]

          %{} = map ->
            url = map["repo_url"] || map["url"]

            if is_binary(url) and url != "" do
              label =
                if is_binary(map["name"]) and map["name"] != "",
                  do: "#{map["name"]} (#{url})",
                  else: url

              [%{value: url, label: label}]
            else
              []
            end

          _ ->
            []
        end)

      _ ->
        []
    end
  end

  defp decode_connector_options(nil), do: []

  defp decode_connector_options(%Project{permitted_connectors_json: json}) do
    case Jason.decode(json || "[]") do
      {:ok, list} when is_list(list) ->
        list
        |> Enum.filter(&is_map/1)
        |> Enum.with_index()
        |> Enum.map(fn {c, idx} ->
          connector = c["connector"] || "connector_#{idx}"

          scope_parts =
            [c["organization"], c["project"], c["repository"], c["scope"]]
            |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))

          scope = if scope_parts == [], do: "read_only", else: Enum.join(scope_parts, "/")
          %{index: idx, value: "#{connector}:#{scope}", connector: connector, scope: scope}
        end)

      _ ->
        []
    end
  end

  defp extract_pr_url(text) when is_binary(text) do
    case Regex.run(@pr_url_regex, text) do
      [url | _] -> String.trim_trailing(url, ".,);]!")
      _ -> nil
    end
  end

  defp extract_pr_url(_), do: nil

  defp looks_like_pr_link?(goal, pr_url) do
    text = "#{goal} #{pr_url}"
    Regex.match?(@pr_link_pattern, text)
  end

  defp clean_backticks(str) when is_binary(str), do: String.replace(str, "`", "")
  defp clean_backticks(other), do: other

  defp format_suggestion_reason(:repo_url_match), do: "repo URL match"
  defp format_suggestion_reason(:companion_repo_match), do: "companion repo match"
  defp format_suggestion_reason(:name_match), do: "project name match"
  defp format_suggestion_reason(:repo_slug_match), do: "repo slug match"
  defp format_suggestion_reason(:companion_slug_match), do: "companion slug match"
  defp format_suggestion_reason(other), do: RunComponents.format_blocker_atom(other)

  defp format_launch_error(:project_not_found), do: "Selected project no longer exists."
  defp format_launch_error(:missing_goal), do: "Goal cannot be empty."
  defp format_launch_error({:ref_not_found, ref}), do: "Git ref #{ref} was not found in the repository."
  defp format_launch_error(other), do: RunComponents.format_reason(other)

  defp blank_to_nil(nil), do: nil

  defp blank_to_nil(str) when is_binary(str) do
    trimmed = String.trim(str)
    if trimmed == "", do: nil, else: trimmed
  end

  defp blank_to_nil(_), do: nil

  defp default_credit_limit_micros, do: @default_credit_limit_micros
  defp default_stop_threshold_bps, do: @default_stop_threshold_bps

  defp parse_credits_to_micros(val, default) when is_binary(val) do
    case parse_scaled_decimal(val, 6) do
      {:ok, micros} when micros >= 0 -> micros
      _ -> default
    end
  end

  defp parse_credits_to_micros(n, _default) when is_integer(n) and n >= 0, do: n * 1_000_000

  defp parse_credits_to_micros(n, default) when is_float(n) and n >= 0 do
    parse_credits_to_micros(:erlang.float_to_binary(n, decimals: 6), default)
  end

  defp parse_credits_to_micros(_, default), do: default

  defp parse_pct_to_bps(val, default) when is_binary(val) do
    case parse_scaled_decimal(val, 2) do
      {:ok, bps} -> bps |> max(1_000) |> min(10_000)
      _ -> default
    end
  end

  defp parse_pct_to_bps(n, _default) when is_integer(n), do: (n * 100) |> max(1_000) |> min(10_000)

  defp parse_pct_to_bps(n, default) when is_float(n) do
    parse_pct_to_bps(:erlang.float_to_binary(n, decimals: 2), default)
  end

  defp parse_pct_to_bps(_, default), do: default

  defp parse_scaled_decimal(str, scale) when is_binary(str) and is_integer(scale) and scale > 0 do
    trimmed = String.trim(str)

    if trimmed == "" or String.starts_with?(trimmed, "-") do
      :error
    else
      factor = Integer.pow(10, scale)

      case String.split(trimmed, ".") do
        [whole_s] ->
          with {whole, ""} <- Integer.parse(whole_s),
               true <- whole >= 0 do
            {:ok, whole * factor}
          else
            _ -> :error
          end

        [whole_s, frac_s] ->
          if whole_s == "" and frac_s == "" do
            :error
          else
            whole_part = if whole_s == "", do: "0", else: whole_s
            frac_norm = frac_s |> String.slice(0, scale) |> String.pad_trailing(scale, "0")

            if digits_only?(whole_part) and digits_only?(frac_s) do
              {whole, ""} = Integer.parse(whole_part)
              {frac, ""} = Integer.parse(frac_norm)
              {:ok, whole * factor + frac}
            else
              :error
            end
          end

        _ ->
          :error
      end
    end
  end

  defp digits_only?(""), do: true
  defp digits_only?(str), do: Regex.match?(~r/\A\d+\z/, str)

  defp format_micros_as_credits(micros) when is_integer(micros) and micros >= 0 do
    whole = div(micros, 1_000_000)
    frac = rem(micros, 1_000_000)

    if frac == 0 do
      "#{whole}.0"
    else
      trimmed_frac =
        frac
        |> Integer.to_string()
        |> String.pad_leading(6, "0")
        |> String.trim_trailing("0")

      "#{whole}.#{trimmed_frac}"
    end
  end

  defp format_micros_as_credits(_), do: "10.0"

  defp format_bps_as_pct(bps) when is_integer(bps) do
    whole = div(bps, 100)
    frac = rem(bps, 100)

    if frac == 0 do
      Integer.to_string(whole)
    else
      trimmed_frac =
        frac
        |> Integer.to_string()
        |> String.pad_leading(2, "0")
        |> String.trim_trailing("0")

      "#{whole}.#{trimmed_frac}"
    end
  end

  defp format_bps_as_pct(_), do: "90"

  defp parse_pos_int(str, default) when is_binary(str) do
    case Integer.parse(String.trim(str)) do
      {n, ""} when n > 0 -> n
      _ -> default
    end
  end

  defp parse_pos_int(n, _default) when is_integer(n) and n > 0, do: n
  defp parse_pos_int(_, default), do: default

  defp parse_non_neg_int(str, default) when is_binary(str) do
    case Integer.parse(String.trim(str)) do
      {n, ""} when n >= 0 -> n
      _ -> default
    end
  end

  defp parse_non_neg_int(n, _default) when is_integer(n) and n >= 0, do: n
  defp parse_non_neg_int(_, default), do: default

  defp parse_int_clamped(val, default, lo, hi) do
    parsed = parse_non_neg_int(val, default)
    parsed |> max(lo) |> min(hi)
  end

  defp safe_list_projects do
    Projects.list_projects()
  rescue
    _ -> []
  end
end
