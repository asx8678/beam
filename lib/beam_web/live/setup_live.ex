defmodule BeamWeb.SetupLive do
  @moduledoc """
  Setup, Environment Preflight & Project Registry LiveView (`/setup`, §6.3 #1).

  Provides:
  - Server-authorized Project Registry CRUD via `Beam.Projects` covering all
    policy fields (`name`, `repo_url`, `default_branch`,
    `allowed_companion_repos_json`, `named_checks_json`, `sandbox_profile_json`,
    `risk_rules_json`, `effort_fallback_policy`, `pr_automation_reaches_prod`,
    `safe_publish_branch_prefix`, `production_branch_patterns_json`,
    `permitted_connectors_json`) and live `policy_version` tracking.
  - First-run onboarding ergonomics: collapses Preflight into a compact top
    status bar when zero projects are registered so Project Registration sits
    above the fold, with debounced validation, schema hints, and 1-click JSON
    policy templates.
  - Live Preflight diagnostics subscribed to `"system:preflight"` with
    fail-closed Linux sandbox reporting (zero host-fallback toggle) and
    secret-free Kiro ACP / Git / check / connector summaries.
  """

  use BeamWeb, :live_view

  import Ecto.Query

  alias Beam.{Auth, Preflight, Projects, Redactor, Repo}
  alias Beam.Schemas.{PendingDecision, Project, Run}
  alias BeamWeb.{NavHooks, RunComponents}

  @project_form_fields [
    :name,
    :repo_url,
    :default_branch,
    :effort_fallback_policy,
    :pr_automation_reaches_prod,
    :safe_publish_branch_prefix,
    :allowed_companion_repos_json,
    :production_branch_patterns_json,
    :named_checks_json,
    :sandbox_profile_json,
    :risk_rules_json,
    :permitted_connectors_json
  ]

  @json_policy_templates %{
    "allowed_companion_repos_json" =>
      Jason.encode!(["https://github.com/org/companion-repo.git"], pretty: true),
    "production_branch_patterns_json" =>
      Jason.encode!(["main", "master", "prod/*", "release/*"], pretty: true),
    "named_checks_json" =>
      Jason.encode!(
        [
          %{
            "name" => "unit_tests",
            "command" => "mix test",
            "runner_profile" => "ex_sandbox_bwrap_offline",
            "preapproved_offline" => true,
            "timeout_sec" => 120
          }
        ],
        pretty: true
      ),
    "sandbox_profile_json" =>
      Jason.encode!(
        %{
          "profile" => "ex_sandbox_bwrap_offline",
          "timeout_sec" => 180,
          "max_memory_mb" => 2048,
          "max_pids" => 256
        },
        pretty: true
      ),
    "risk_rules_json" =>
      Jason.encode!(
        %{
          "critical_paths" => ["infra/*alb*", "terraform/*prod*"],
          "complex_paths" => ["priv/repo/migrations/*"],
          "critical_keywords" => ["production routing", "iam policy"]
        },
        pretty: true
      ),
    "permitted_connectors_json" =>
      Jason.encode!(
        [
          %{
            "connector" => "azure_devops",
            "organization" => "my-org",
            "project" => "my-project",
            "repository" => "fixtures",
            "scope" => "read_only",
            "allowed_paths" => ["/fixtures/"]
          }
        ],
        pretty: true
      )
  }

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Beam.PubSub, Preflight.topic())
    end

    projects = safe_list_projects()
    report = Preflight.run(broadcast: false)
    blank_project = %Project{}

    {:ok,
     socket
     |> assign(:page_title, "Setup & Preflight")
     |> assign(:active_nav, :setup)
     |> assign(:preflight, report)
     |> assign(:preflight_expanded?, projects != [])
     |> assign(:projects, projects)
     |> assign(:editing_project, nil)
     |> assign(:editing_project_pending_approvals_count, 0)
     |> assign(:form_scroll_trigger, "")
     |> assign(:form, to_form(Projects.change_project(blank_project), as: :project))
     |> assign(:preapproved_checks, collect_preapproved_checks(report, projects))
     |> assign(:permitted_connectors, collect_permitted_connectors(report, projects))}
  end

  # ---------------------------------------------------------------------------
  # LiveView Events (Server-Authorized)
  # ---------------------------------------------------------------------------

  @impl true
  def handle_event("rerun_preflight", _params, socket) do
    Auth.authorize!(socket.assigns.current_operator, :run_preflight, :system)
    report = Preflight.run(broadcast: true)
    projects = socket.assigns.projects

    {:noreply,
     socket
     |> assign(:preflight, report)
     |> assign(:preapproved_checks, collect_preapproved_checks(report, projects))
     |> assign(:permitted_connectors, collect_permitted_connectors(report, projects))}
  end

  def handle_event("new_project", _params, socket) do
    blank = %Project{}

    {:noreply,
     socket
     |> assign(:editing_project, nil)
     |> assign(:editing_project_pending_approvals_count, 0)
     |> assign(:form_scroll_trigger, "")
     |> assign(:form, to_form(Projects.change_project(blank), as: :project))}
  end

  def handle_event("edit_project", %{"id" => project_id}, socket) do
    case Projects.get_project(project_id) do
      %Project{} = project ->
        pending_count = count_project_pending_approvals(project.id, project.policy_version)
        trigger = "edit-#{project.id}-#{System.unique_integer([:positive, :monotonic])}"

        {:noreply,
         socket
         |> assign(:editing_project, project)
         |> assign(:editing_project_pending_approvals_count, pending_count)
         |> assign(:form_scroll_trigger, trigger)
         |> assign(:form, to_form(Projects.change_project(project), as: :project))}

      nil ->
        {:noreply, put_flash(socket, :error, "Project not found.")}
    end
  end

  def handle_event("insert_policy_template", %{"field" => field}, socket) do
    case Map.fetch(@json_policy_templates, field) do
      {:ok, template_json} ->
        target = socket.assigns.editing_project || %Project{}
        current_params = extract_current_form_params(socket.assigns.form.source)
        updated_params = Map.put(current_params, field, template_json)

        changeset =
          target
          |> Projects.change_project(updated_params)
          |> then(fn cs ->
            if socket.assigns.form.source.action do
              Map.put(cs, :action, :validate)
            else
              cs
            end
          end)

        {:noreply, assign(socket, :form, to_form(changeset, as: :project))}

      :error ->
        {:noreply, socket}
    end
  end

  def handle_event("validate_project", %{"project" => project_params}, socket) do
    target = socket.assigns.editing_project || %Project{}

    changeset =
      target
      |> Projects.change_project(project_params)
      |> Map.put(:action, :validate)

    {:noreply, assign(socket, :form, to_form(changeset, as: :project))}
  end

  def handle_event("save_project", %{"project" => project_params}, socket) do
    operator = socket.assigns.current_operator

    case socket.assigns.editing_project do
      nil ->
        case Projects.create_project(project_params, operator) do
          {:ok, %Project{} = created} ->
            {:noreply,
             socket
             |> refresh_projects_and_nav()
             |> assign(:editing_project, nil)
             |> assign(:editing_project_pending_approvals_count, 0)
             |> assign(:form_scroll_trigger, "")
             |> assign(:form, to_form(Projects.change_project(%Project{}), as: :project))
             |> put_flash(:info, "Registered project #{created.name} (policy v#{created.policy_version}).")}

          {:error, %Ecto.Changeset{} = changeset} ->
            {:noreply, assign(socket, :form, to_form(changeset, as: :project))}
        end

      %Project{} = existing ->
        prev_version = existing.policy_version

        case Projects.update_project(existing, project_params, operator) do
          {:ok, %Project{} = updated} ->
            version_note =
              if updated.policy_version > prev_version do
                " Policy version bumped to v#{updated.policy_version} (stale pending approvals invalidated)."
              else
                " (policy v#{updated.policy_version})."
              end

            {:noreply,
             socket
             |> refresh_projects_and_nav()
             |> assign(:editing_project, nil)
             |> assign(:editing_project_pending_approvals_count, 0)
             |> assign(:form_scroll_trigger, "")
             |> assign(:form, to_form(Projects.change_project(%Project{}), as: :project))
             |> put_flash(:info, "Updated project #{updated.name}.#{version_note}")}

          {:error, %Ecto.Changeset{} = changeset} ->
            {:noreply, assign(socket, :form, to_form(changeset, as: :project))}
        end
    end
  end

  def handle_event("delete_project", %{"id" => project_id}, socket) do
    operator = socket.assigns.current_operator

    case Projects.get_project(project_id) do
      nil ->
        {:noreply, put_flash(socket, :error, "Project not found.")}

      %Project{} = project ->
        case Projects.delete_project(project, operator) do
          {:ok, _deleted} ->
            cleared_editing? =
              socket.assigns.editing_project != nil and
                socket.assigns.editing_project.id == project.id

            editing =
              if cleared_editing?, do: nil, else: socket.assigns.editing_project

            pending_count =
              if editing do
                count_project_pending_approvals(editing.id, editing.policy_version)
              else
                0
              end

            socket =
              socket
              |> refresh_projects_and_nav()
              |> assign(:editing_project, editing)
              |> assign(:editing_project_pending_approvals_count, pending_count)
              |> assign(:form_scroll_trigger, if(cleared_editing?, do: "", else: socket.assigns.form_scroll_trigger))
              |> maybe_reset_form(cleared_editing?)
              |> put_flash(:info, "Deleted project #{project.name}.")

            {:noreply, socket}

          {:error, :project_has_runs} ->
            {:noreply,
             put_flash(
               socket,
               :error,
               "Cannot delete project #{project.name}: existing runs still reference it."
             )}

          {:error, reason} ->
            {:noreply,
             put_flash(
               socket,
               :error,
               "Failed to delete project #{project.name}: #{RunComponents.format_reason(reason)}"
             )}
        end
    end
  end

  # ---------------------------------------------------------------------------
  # PubSub Updates
  # ---------------------------------------------------------------------------

  @impl true
  def handle_info({:preflight_updated, report}, socket) do
    projects = socket.assigns.projects

    {:noreply,
     socket
     |> assign(:preflight, report)
     |> assign(:preapproved_checks, collect_preapproved_checks(report, projects))
     |> assign(:permitted_connectors, collect_permitted_connectors(report, projects))}
  end

  def handle_info({:approvals_updated, _info}, socket) do
    case socket.assigns.editing_project do
      %Project{} = project ->
        count = count_project_pending_approvals(project.id, project.policy_version)
        {:noreply, assign(socket, :editing_project_pending_approvals_count, count)}

      nil ->
        {:noreply, socket}
    end
  end

  def handle_info(_other, socket), do: {:noreply, socket}

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      Setup &amp; Environment Preflight
      <:subtitle>
        Register repositories and policies, verify Git and Kiro ACP readiness, and confirm fail-closed Linux sandbox containment.
      </:subtitle>
      <:actions>
        <.button
          phx-click="rerun_preflight"
          phx-disable-with="Running preflight..."
          variant={:secondary}
        >
          Re-run Preflight
        </.button>
      </:actions>
    </.page_header>

    <section aria-label="Environment preflight diagnostics" class="mb-6">
      <details
        id="preflight-diagnostics-details"
        open={@preflight_expanded?}
        class="rounded-xl border border-slate-200 bg-white shadow-xs"
      >
        <summary
          id="preflight-status-bar"
          class="flex flex-wrap items-center justify-between gap-3 px-4 py-3 text-xs focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
        >
          <div class="flex flex-wrap items-center gap-2">
            <span class="font-semibold text-slate-950">Environment Preflight</span>
            <.status_badge tone={status_tone(@preflight.git.status)}>
              Git: {git_status_label(@preflight.git.status)}
            </.status_badge>
            <.status_badge tone={status_tone(@preflight.kiro.status)}>
              Kiro ACP: {kiro_status_label(@preflight.kiro.status)}
            </.status_badge>
            <.status_badge tone={status_tone(@preflight.sandbox.status)}>
              Sandbox: {sandbox_status_label(@preflight.sandbox.status)}
            </.status_badge>
            <span class="hidden font-mono text-[11px] text-slate-600 sm:inline tabular-nums">
              {length(@preapproved_checks)} checks · {length(@permitted_connectors)} connectors
            </span>
          </div>
          <span class="font-medium text-slate-600">
            {if @projects == [], do: "Expand diagnostics", else: "Toggle diagnostics"}
          </span>
        </summary>

        <div class="border-t border-slate-200 bg-slate-50/50 p-4">
          <div class="grid gap-4 md:grid-cols-2">
            <.card>
              <:header>
                <div class="flex items-center justify-between gap-2">
                  <h2 class="text-sm font-semibold text-slate-900">Git &amp; Worktrees</h2>
                  <.status_badge tone={status_tone(@preflight.git.status)}>
                    {git_status_label(@preflight.git.status)}
                  </.status_badge>
                </div>
              </:header>
              <p class="text-sm text-slate-700">{@preflight.git.message}</p>
              <p :if={@preflight.git.executable} class="mt-2 break-all font-mono text-xs text-slate-600">
                {@preflight.git.executable}
              </p>
            </.card>

            <.card>
              <:header>
                <div class="flex items-center justify-between gap-2">
                  <h2 class="text-sm font-semibold text-slate-900">Kiro ACP Runtime</h2>
                  <.status_badge tone={status_tone(@preflight.kiro.status)}>
                    {kiro_status_label(@preflight.kiro.status)}
                  </.status_badge>
                </div>
              </:header>
              <p class="text-sm text-slate-700">{@preflight.kiro.message}</p>
              <dl class="mt-3 grid grid-cols-2 gap-2 border-t border-slate-100 pt-2.5 text-xs">
                <div>
                  <dt class="font-medium text-slate-600">Version / Auth</dt>
                  <dd class="mt-0.5 font-mono text-slate-900">
                    {@preflight.kiro.version || "n/a"} · {@preflight.kiro.auth_status}
                  </dd>
                </div>
                <div>
                  <dt class="font-medium text-slate-600">Advertised Models / Efforts</dt>
                  <dd class="mt-0.5 font-mono text-slate-900">
                    <%= if @preflight.kiro.models != [] do %>
                      {Enum.join(@preflight.kiro.models, ", ")}
                    <% else %>
                      Probed on session init
                    <% end %>
                  </dd>
                </div>
              </dl>
              <p class="mt-2 font-mono text-[11px] text-slate-600">
                Adapter: {RunComponents.format_adapter_name(@preflight.kiro.adapter)} · Zero secrets stored or printed
              </p>
            </.card>

            <.card class="md:col-span-2">
              <:header>
                <div class="flex flex-wrap items-center justify-between gap-2">
                  <h2 class="text-sm font-semibold text-slate-900">Linux Sandbox Worker</h2>
                  <.status_badge tone={status_tone(@preflight.sandbox.status)}>
                    {sandbox_status_label(@preflight.sandbox.status)}
                  </.status_badge>
                </div>
              </:header>

              <div
                :if={@preflight.sandbox.status == :blocked_fail_closed}
                id="sandbox-fail-closed-notice"
                class="mb-3 rounded-lg border border-rose-300 bg-rose-50 px-3.5 py-2.5 text-sm text-rose-950"
              >
                <div class="font-semibold">Blocked — Fail-Closed (No Linux Worker)</div>
                <p class="mt-0.5 text-xs text-rose-900">
                  Offline project tests require a verified Linux ExSandbox + Bubblewrap + cgroup v2 worker. Direct host execution on macOS is structurally prohibited with zero override toggle.
                </p>
              </div>

              <p class="text-sm text-slate-700">{@preflight.sandbox.message}</p>

              <dl class="mt-3 grid grid-cols-1 gap-3 border-t border-slate-100 pt-3 text-xs sm:grid-cols-4">
                <div>
                  <dt class="font-medium text-slate-600">Default Profile</dt>
                  <dd class="mt-0.5 font-mono text-slate-900">{@preflight.sandbox.profile}</dd>
                </div>
                <div>
                  <dt class="font-medium text-slate-600">Host Fallback</dt>
                  <dd class="mt-0.5 font-mono font-semibold text-rose-800">Prohibited (fail-closed)</dd>
                </div>
                <div>
                  <dt class="font-medium text-slate-600">Host OS / ExSandbox</dt>
                  <dd class="mt-0.5 font-mono text-slate-900">
                    {@preflight.host_os} · v{@preflight.sandbox.ex_sandbox_version || "n/a"}
                  </dd>
                </div>
                <div>
                  <dt class="font-medium text-slate-600">Environment Digest</dt>
                  <dd class="mt-1">
                    <RunComponents.sha_badge
                      id="preflight-env-digest-sha"
                      sha={@preflight.environment_digest}
                    />
                  </dd>
                </div>
              </dl>
            </.card>

            <.card>
              <:header>
                <div class="flex items-center justify-between">
                  <h2 class="text-sm font-semibold text-slate-900">Preapproved Offline Checks</h2>
                  <span class="font-mono text-xs text-slate-600 tabular-nums">
                    {length(@preapproved_checks)}
                  </span>
                </div>
              </:header>
              <%= if @preapproved_checks == [] do %>
                <p class="text-sm text-slate-600">No preapproved offline checks registered yet.</p>
              <% else %>
                <ul class="space-y-2 text-sm text-slate-700">
                  <li
                    :for={check <- @preapproved_checks}
                    class="flex items-center justify-between gap-2 rounded-md border border-slate-100 bg-slate-50 px-2.5 py-1.5"
                  >
                    <div class="min-w-0">
                      <span class="font-mono text-xs font-semibold text-slate-900">{check.name}</span>
                      <span :if={check[:project]} class="ml-1.5 text-xs text-slate-600">
                        ({check.project})
                      </span>
                    </div>
                    <.status_badge tone={:neutral}>{check.runner_profile}</.status_badge>
                  </li>
                </ul>
              <% end %>
            </.card>

            <.card>
              <:header>
                <div class="flex items-center justify-between">
                  <h2 class="text-sm font-semibold text-slate-900">Permitted Read-Only Connectors</h2>
                  <span class="font-mono text-xs text-slate-600 tabular-nums">
                    {length(@permitted_connectors)}
                  </span>
                </div>
              </:header>
              <%= if @permitted_connectors == [] do %>
                <p class="text-sm text-slate-600">
                  No read-only connectors enabled (safe default — unchecked on New Run).
                </p>
              <% else %>
                <ul class="space-y-2 text-sm text-slate-700">
                  <li
                    :for={conn <- @permitted_connectors}
                    class="flex items-center justify-between gap-2 rounded-md border border-slate-100 bg-slate-50 px-2.5 py-1.5"
                  >
                    <div class="min-w-0">
                      <span class="font-mono text-xs font-semibold text-slate-900">{conn.connector}</span>
                      <span :if={conn[:project]} class="ml-1.5 text-xs text-slate-600">
                        ({conn.project})
                      </span>
                    </div>
                    <.status_badge tone={:info}>{conn.scope}</.status_badge>
                  </li>
                </ul>
              <% end %>
            </.card>
          </div>
        </div>
      </details>
    </section>

    <section aria-label="Project registry" class="grid gap-6 lg:grid-cols-12">
      <div class={[
        "lg:col-span-5 space-y-4",
        @projects == [] && "order-2 lg:order-1"
      ]}>
        <.card>
          <:header>
            <div class="flex items-center justify-between gap-2">
              <div>
                <h2 class="text-sm font-semibold text-slate-950">Registered Projects</h2>
                <p class="text-xs text-slate-600">
                  Policy edits bump <code class="font-mono">policy_version</code> and invalidate stale pending approvals.
                </p>
              </div>
              <span class="rounded-full bg-slate-100 px-2 py-0.5 font-mono text-xs font-semibold text-slate-700 tabular-nums">
                {length(@projects)}
              </span>
            </div>
          </:header>

          <%= if @projects == [] do %>
            <div class="rounded-lg border border-dashed border-slate-300 bg-slate-50/70 p-6 text-center">
              <p class="text-sm font-medium text-slate-800">No projects registered yet.</p>
              <p class="mt-1 text-xs text-slate-600">
                Use the registration form to add a Git repository or local bare fixture.
              </p>
            </div>
          <% else %>
            <ul id="registered-projects-list" class="divide-y divide-slate-100">
              <li
                :for={project <- @projects}
                id={"project-row-#{project.id}"}
                aria-current={editing_project?(@editing_project, project) && "true"}
                class={[
                  "py-3.5 first:pt-0 last:pb-0 transition-colors duration-150",
                  editing_project?(@editing_project, project) &&
                    "my-1 rounded-lg bg-sky-50/90 px-3 py-3 ring-1 ring-sky-300"
                ]}
              >
                <div class="flex items-start justify-between gap-3">
                  <div class="min-w-0 flex-1">
                    <div class="flex flex-wrap items-center gap-2">
                      <span class="text-sm font-semibold text-slate-950">{project.name}</span>
                      <span
                        :if={editing_project?(@editing_project, project)}
                        class="rounded-full border border-sky-300 bg-sky-100 px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-sky-900"
                      >
                        Editing
                      </span>
                      <span class="rounded border border-slate-300 bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] font-semibold text-slate-800 tabular-nums">
                        policy v{project.policy_version}
                      </span>
                      <span class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-700">
                        {project.default_branch}
                      </span>
                    </div>
                    <p class="mt-1 truncate font-mono text-xs text-slate-600" title={project.repo_url}>
                      {project.repo_url}
                    </p>
                    <div class="mt-1.5 flex flex-wrap gap-2 text-[11px] text-slate-600">
                      <span>
                        effort fallback:
                        <code class="font-mono text-slate-800">{project.effort_fallback_policy}</code>
                      </span>
                      <span aria-hidden="true">·</span>
                      <span>
                        PR prod reach:
                        <code class="font-mono text-slate-800">{project.pr_automation_reaches_prod}</code>
                      </span>
                      <span aria-hidden="true">·</span>
                      <span>
                        prefix:
                        <code class="font-mono text-slate-800">{project.safe_publish_branch_prefix}</code>
                      </span>
                    </div>
                  </div>
                </div>

                <div class="mt-2.5 flex flex-wrap items-center gap-2">
                  <.link
                    navigate={~p"/runs/new?project_id=#{project.id}"}
                    class="rounded-md bg-slate-900 px-2.5 py-1 text-xs font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-slate-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                  >
                    New Run &rarr;
                  </.link>
                  <button
                    type="button"
                    phx-click="edit_project"
                    phx-value-id={project.id}
                    class={[
                      "rounded-md border px-2.5 py-1 text-xs font-medium transition-[background-color,border-color,transform] duration-150 ease-out active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900",
                      editing_project?(@editing_project, project) &&
                        "border-sky-400 bg-sky-100 text-sky-950",
                      not editing_project?(@editing_project, project) &&
                        "border-slate-300 bg-white text-slate-700 hover:bg-slate-50"
                    ]}
                  >
                    {if editing_project?(@editing_project, project), do: "Editing", else: "Edit"}
                  </button>
                  <button
                    type="button"
                    phx-click="delete_project"
                    phx-value-id={project.id}
                    phx-disable-with="Deleting..."
                    data-confirm={"Delete project \"#{project.name}\" and its policy configuration? This cannot be undone."}
                    class="rounded-md border border-rose-200 bg-white px-2.5 py-1 text-xs font-medium text-rose-700 transition-[background-color,border-color,transform] duration-150 ease-out hover:bg-rose-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-rose-700"
                  >
                    Delete
                  </button>
                </div>
              </li>
            </ul>
          <% end %>
        </.card>
      </div>

      <div
        id="project-form-panel"
        phx-hook="ScrollIntoView"
        data-scroll-trigger={@form_scroll_trigger}
        class={[
          "lg:col-span-7",
          @projects == [] && "order-1 lg:order-2"
        ]}
      >
        <.card>
          <:header>
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h2 class="text-sm font-semibold text-slate-950">
                  <%= if @editing_project do %>
                    Edit Project: {@editing_project.name}
                    <span class="ml-1.5 font-mono text-xs text-slate-600">
                      (policy v{@editing_project.policy_version})
                    </span>
                  <% else %>
                    Register Project &amp; Policy
                  <% end %>
                </h2>
                <p class="text-xs text-slate-600">
                  All sandbox, check, risk, and publish safety bounds are validated server-side. Never store credentials in policy JSON.
                </p>
              </div>
              <button
                :if={@editing_project}
                type="button"
                phx-click="new_project"
                class="rounded-md border border-slate-300 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
              >
                Cancel edit
              </button>
            </div>
          </:header>

          <div
            :if={@editing_project}
            id="policy-invalidation-notice"
            role={if @editing_project_pending_approvals_count > 0, do: "alert", else: "status"}
            class={[
              "mb-4 rounded-lg border px-3.5 py-2.5 text-xs",
              @editing_project_pending_approvals_count > 0 &&
                "border-amber-300 bg-amber-50 text-amber-950",
              @editing_project_pending_approvals_count == 0 &&
                "border-slate-200 bg-slate-50 text-slate-700"
            ]}
          >
            <%= if @editing_project_pending_approvals_count > 0 do %>
              <span class="font-semibold">Pending approval impact:</span>
              Saving policy changes will bump <code class="font-mono">policy_version</code> to
              <code class="font-mono font-semibold">v{@editing_project.policy_version + 1}</code>
              and invalidate
              <span class="font-mono font-semibold">{@editing_project_pending_approvals_count}</span>
              pending {if @editing_project_pending_approvals_count == 1, do: "approval", else: "approvals"} bound to older policy versions for this project.
            <% else %>
              Saving policy changes will bump <code class="font-mono">policy_version</code> to
              <code class="font-mono font-semibold">v{@editing_project.policy_version + 1}</code>
              (<span class="font-mono font-semibold">0</span> pending approvals affected).
            <% end %>
          </div>

          <.form
            for={@form}
            id="project-form"
            phx-change="validate_project"
            phx-submit="save_project"
            class="space-y-4"
          >
            <div class="grid gap-4 sm:grid-cols-2">
              <div>
                <label for="project_name" class="block text-xs font-semibold text-slate-800">
                  Project Name *
                </label>
                <input
                  id="project_name"
                  type="text"
                  name="project[name]"
                  value={@form[:name].value}
                  placeholder="shop-checkout"
                  required
                  data-autofocus
                  phx-debounce="400"
                  aria-invalid={field_invalid?(@form[:name]) && "true"}
                  aria-describedby={field_describedby("project_name", @form[:name])}
                  class="beam-field mt-1"
                />
                <.field_errors id="project_name-error" field={@form[:name]} />
              </div>

              <div>
                <label for="project_default_branch" class="block text-xs font-semibold text-slate-800">
                  Default Branch *
                </label>
                <input
                  id="project_default_branch"
                  type="text"
                  name="project[default_branch]"
                  value={@form[:default_branch].value}
                  placeholder="main"
                  required
                  phx-debounce="400"
                  aria-invalid={field_invalid?(@form[:default_branch]) && "true"}
                  aria-describedby={field_describedby("project_default_branch", @form[:default_branch])}
                  class="beam-field beam-field-mono mt-1"
                />
                <.field_errors id="project_default_branch-error" field={@form[:default_branch]} />
              </div>
            </div>

            <div>
              <label for="project_repo_url" class="block text-xs font-semibold text-slate-800">
                Primary Repository URL or Local Bare Path *
              </label>
              <input
                id="project_repo_url"
                type="text"
                name="project[repo_url]"
                value={@form[:repo_url].value}
                placeholder="https://github.com/org/repo.git or /path/to/origin.git"
                required
                phx-debounce="400"
                aria-invalid={field_invalid?(@form[:repo_url]) && "true"}
                aria-describedby={field_describedby("project_repo_url", @form[:repo_url])}
                class="beam-field beam-field-mono mt-1"
              />
              <.field_errors id="project_repo_url-error" field={@form[:repo_url]} />
            </div>

            <div class="grid gap-4 sm:grid-cols-3">
              <div>
                <label for="project_effort_fallback_policy" class="block text-xs font-semibold text-slate-800">
                  Effort Fallback Policy
                </label>
                <select
                  id="project_effort_fallback_policy"
                  name="project[effort_fallback_policy]"
                  aria-invalid={field_invalid?(@form[:effort_fallback_policy]) && "true"}
                  aria-describedby={field_describedby("project_effort_fallback_policy", @form[:effort_fallback_policy])}
                  class="beam-field mt-1"
                >
                  <option
                    value="block_and_ask"
                    selected={@form[:effort_fallback_policy].value == "block_and_ask"}
                  >
                    block_and_ask (default)
                  </option>
                  <option
                    value="downgrade_to_haiku_standard"
                    selected={@form[:effort_fallback_policy].value == "downgrade_to_haiku_standard"}
                  >
                    downgrade_to_haiku_standard
                  </option>
                </select>
                <.field_errors id="project_effort_fallback_policy-error" field={@form[:effort_fallback_policy]} />
              </div>

              <div>
                <label for="project_pr_automation_reaches_prod" class="block text-xs font-semibold text-slate-800">
                  PR Automation Reaches Prod
                </label>
                <select
                  id="project_pr_automation_reaches_prod"
                  name="project[pr_automation_reaches_prod]"
                  aria-invalid={field_invalid?(@form[:pr_automation_reaches_prod]) && "true"}
                  aria-describedby={field_describedby("project_pr_automation_reaches_prod", @form[:pr_automation_reaches_prod])}
                  class="beam-field mt-1"
                >
                  <option
                    value="unknown"
                    selected={@form[:pr_automation_reaches_prod].value == "unknown"}
                  >
                    unknown (local branch only)
                  </option>
                  <option value="no" selected={@form[:pr_automation_reaches_prod].value == "no"}>
                    no (draft PR allowed)
                  </option>
                  <option value="yes" selected={@form[:pr_automation_reaches_prod].value == "yes"}>
                    yes (push blocked)
                  </option>
                </select>
                <.field_errors id="project_pr_automation_reaches_prod-error" field={@form[:pr_automation_reaches_prod]} />
              </div>

              <div>
                <label for="project_safe_publish_branch_prefix" class="block text-xs font-semibold text-slate-800">
                  Safe Publish Branch Prefix
                </label>
                <input
                  id="project_safe_publish_branch_prefix"
                  type="text"
                  name="project[safe_publish_branch_prefix]"
                  value={@form[:safe_publish_branch_prefix].value}
                  placeholder="beam/"
                  phx-debounce="400"
                  aria-invalid={field_invalid?(@form[:safe_publish_branch_prefix]) && "true"}
                  aria-describedby={field_describedby("project_safe_publish_branch_prefix", @form[:safe_publish_branch_prefix])}
                  class="beam-field beam-field-mono mt-1"
                />
                <.field_errors id="project_safe_publish_branch_prefix-error" field={@form[:safe_publish_branch_prefix]} />
              </div>
            </div>

            <div class="grid gap-4 sm:grid-cols-2">
              <div>
                <div class="flex items-center justify-between gap-2">
                  <label for="project_allowed_companion_repos_json" class="block text-xs font-semibold text-slate-800">
                    Allowed Companion Repos (JSON Array)
                  </label>
                  <button
                    id="insert-template-allowed_companion_repos_json"
                    type="button"
                    phx-click="insert_policy_template"
                    phx-value-field="allowed_companion_repos_json"
                    class="rounded border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
                  >
                    Insert template
                  </button>
                </div>
                <textarea
                  id="project_allowed_companion_repos_json"
                  name="project[allowed_companion_repos_json]"
                  rows="3"
                  phx-debounce="400"
                  placeholder={~s(["https://github.com/org/companion-repo.git"])}
                  aria-invalid={field_invalid?(@form[:allowed_companion_repos_json]) && "true"}
                  aria-describedby={field_describedby("project_allowed_companion_repos_json", @form[:allowed_companion_repos_json], true)}
                  class="beam-field beam-field-mono mt-1"
                >{@form[:allowed_companion_repos_json].value}</textarea>
                <p id="project_allowed_companion_repos_json-hint" class="mt-1 text-[11px] text-slate-600">
                  Array of repo URLs/paths or objects with <code class="font-mono">"repo_url"</code>.
                </p>
                <.field_errors id="project_allowed_companion_repos_json-error" field={@form[:allowed_companion_repos_json]} />
              </div>

              <div>
                <div class="flex items-center justify-between gap-2">
                  <label for="project_production_branch_patterns_json" class="block text-xs font-semibold text-slate-800">
                    Production Branch Patterns (JSON Array)
                  </label>
                  <button
                    id="insert-template-production_branch_patterns_json"
                    type="button"
                    phx-click="insert_policy_template"
                    phx-value-field="production_branch_patterns_json"
                    class="rounded border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
                  >
                    Insert template
                  </button>
                </div>
                <textarea
                  id="project_production_branch_patterns_json"
                  name="project[production_branch_patterns_json]"
                  rows="3"
                  phx-debounce="400"
                  placeholder={~s(["main","master","prod/*","release/*"])}
                  aria-invalid={field_invalid?(@form[:production_branch_patterns_json]) && "true"}
                  aria-describedby={field_describedby("project_production_branch_patterns_json", @form[:production_branch_patterns_json], true)}
                  class="beam-field beam-field-mono mt-1"
                >{@form[:production_branch_patterns_json].value}</textarea>
                <p id="project_production_branch_patterns_json-hint" class="mt-1 text-[11px] text-slate-600">
                  Protected branch globs blocked from automated push (fail-closed).
                </p>
                <.field_errors id="project_production_branch_patterns_json-error" field={@form[:production_branch_patterns_json]} />
              </div>
            </div>

            <div>
              <div class="flex items-center justify-between gap-2">
                <label for="project_named_checks_json" class="block text-xs font-semibold text-slate-800">
                  Named Offline Checks (JSON Array · default <code class="font-mono">ex_sandbox_bwrap_offline</code>)
                </label>
                <button
                  id="insert-template-named_checks_json"
                  type="button"
                  phx-click="insert_policy_template"
                  phx-value-field="named_checks_json"
                  class="rounded border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
                >
                  Insert template
                </button>
              </div>
              <textarea
                id="project_named_checks_json"
                name="project[named_checks_json]"
                rows="4"
                phx-debounce="400"
                placeholder={~s([{"name":"unit_tests","command":"mix test","runner_profile":"ex_sandbox_bwrap_offline","preapproved_offline":true}])}
                aria-invalid={field_invalid?(@form[:named_checks_json]) && "true"}
                aria-describedby={field_describedby("project_named_checks_json", @form[:named_checks_json], true)}
                class="beam-field beam-field-mono mt-1"
              >{@form[:named_checks_json].value}</textarea>
              <p id="project_named_checks_json-hint" class="mt-1 text-[11px] text-slate-600">
                Array of check objects: <code class="font-mono">name</code>, <code class="font-mono">command</code> (string or argv), optional <code class="font-mono">runner_profile</code>, <code class="font-mono">preapproved_offline</code> (boolean), <code class="font-mono">timeout_sec</code>.
              </p>
              <.field_errors id="project_named_checks_json-error" field={@form[:named_checks_json]} />
            </div>

            <div class="grid gap-4 sm:grid-cols-2">
              <div>
                <div class="flex items-center justify-between gap-2">
                  <label for="project_sandbox_profile_json" class="block text-xs font-semibold text-slate-800">
                    Sandbox Profile &amp; Limits (JSON Object)
                  </label>
                  <button
                    id="insert-template-sandbox_profile_json"
                    type="button"
                    phx-click="insert_policy_template"
                    phx-value-field="sandbox_profile_json"
                    class="rounded border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
                  >
                    Insert template
                  </button>
                </div>
                <textarea
                  id="project_sandbox_profile_json"
                  name="project[sandbox_profile_json]"
                  rows="3"
                  phx-debounce="400"
                  placeholder={~s({"profile":"ex_sandbox_bwrap_offline","timeout_sec":180,"max_memory_mb":2048})}
                  aria-invalid={field_invalid?(@form[:sandbox_profile_json]) && "true"}
                  aria-describedby={field_describedby("project_sandbox_profile_json", @form[:sandbox_profile_json], true)}
                  class="beam-field beam-field-mono mt-1"
                >{@form[:sandbox_profile_json].value}</textarea>
                <p id="project_sandbox_profile_json-hint" class="mt-1 text-[11px] text-slate-600">
                  Object with <code class="font-mono">profile</code> (no host/docker) and positive integer limits (<code class="font-mono">timeout_sec</code>, <code class="font-mono">max_memory_mb</code>, <code class="font-mono">max_pids</code>).
                </p>
                <.field_errors id="project_sandbox_profile_json-error" field={@form[:sandbox_profile_json]} />
              </div>

              <div>
                <div class="flex items-center justify-between gap-2">
                  <label for="project_risk_rules_json" class="block text-xs font-semibold text-slate-800">
                    Deterministic Risk Rules (JSON Object)
                  </label>
                  <button
                    id="insert-template-risk_rules_json"
                    type="button"
                    phx-click="insert_policy_template"
                    phx-value-field="risk_rules_json"
                    class="rounded border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
                  >
                    Insert template
                  </button>
                </div>
                <textarea
                  id="project_risk_rules_json"
                  name="project[risk_rules_json]"
                  rows="3"
                  phx-debounce="400"
                  placeholder={~s({"critical_paths":["infra/*alb*"],"complex_paths":["priv/repo/migrations/*"]})}
                  aria-invalid={field_invalid?(@form[:risk_rules_json]) && "true"}
                  aria-describedby={field_describedby("project_risk_rules_json", @form[:risk_rules_json], true)}
                  class="beam-field beam-field-mono mt-1"
                >{@form[:risk_rules_json].value}</textarea>
                <p id="project_risk_rules_json-hint" class="mt-1 text-[11px] text-slate-600">
                  Arrays of strings for <code class="font-mono">critical_paths</code>, <code class="font-mono">complex_paths</code>, <code class="font-mono">critical_keywords</code>, or <code class="font-mono">production_routing</code>.
                </p>
                <.field_errors id="project_risk_rules_json-error" field={@form[:risk_rules_json]} />
              </div>
            </div>

            <div>
              <div class="flex items-center justify-between gap-2">
                <label for="project_permitted_connectors_json" class="block text-xs font-semibold text-slate-800">
                  Permitted Read-Only Connectors (JSON Array · allowlists only, zero secrets)
                </label>
                <button
                  id="insert-template-permitted_connectors_json"
                  type="button"
                  phx-click="insert_policy_template"
                  phx-value-field="permitted_connectors_json"
                  class="rounded border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900"
                >
                  Insert template
                </button>
              </div>
              <textarea
                id="project_permitted_connectors_json"
                name="project[permitted_connectors_json]"
                rows="3"
                phx-debounce="400"
                placeholder={~s([{"connector":"azure_devops","organization":"my-org","project":"my-project","repository":"fixtures","scope":"read_only"}])}
                aria-invalid={field_invalid?(@form[:permitted_connectors_json]) && "true"}
                aria-describedby={field_describedby("project_permitted_connectors_json", @form[:permitted_connectors_json], true)}
                class="beam-field beam-field-mono mt-1"
              >{@form[:permitted_connectors_json].value}</textarea>
              <p id="project_permitted_connectors_json-hint" class="mt-1 text-[11px] text-slate-600">
                Array of objects with <code class="font-mono">connector</code> and scope allowlists (<code class="font-mono">organization</code>, <code class="font-mono">project</code>, <code class="font-mono">repository</code>, <code class="font-mono">allowed_paths</code>). Never store tokens or secrets.
              </p>
              <.field_errors id="project_permitted_connectors_json-error" field={@form[:permitted_connectors_json]} />
            </div>

            <div class="flex items-center justify-end gap-2 border-t border-slate-100 pt-4">
              <.button
                type="submit"
                variant={:primary}
                phx-disable-with={if @editing_project, do: "Saving policy...", else: "Registering..."}
              >
                {if @editing_project, do: "Save Policy Changes", else: "Register Project"}
              </.button>
            </div>
          </.form>
        </.card>
      </div>
    </section>
    """
  end

  attr :id, :string, required: true
  attr :field, Phoenix.HTML.FormField, required: true

  defp field_errors(assigns) do
    ~H"""
    <div :if={@field.errors != []} id={@id} role="alert" class="mt-1 space-y-0.5">
      <p
        :for={err <- @field.errors}
        class="text-xs font-medium text-rose-700"
      >
        {RunComponents.translate_error(err)}
      </p>
    </div>
    """
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp refresh_projects_and_nav(socket) do
    projects = safe_list_projects()
    report = socket.assigns.preflight

    socket
    |> assign(:projects, projects)
    |> assign(:preapproved_checks, collect_preapproved_checks(report, projects))
    |> assign(:permitted_connectors, collect_permitted_connectors(report, projects))
    |> NavHooks.refresh_nav_assigns()
  end

  defp maybe_reset_form(socket, true) do
    assign(socket, :form, to_form(Projects.change_project(%Project{}), as: :project))
  end

  defp maybe_reset_form(socket, false), do: socket

  defp extract_current_form_params(%Ecto.Changeset{} = cs) do
    raw_params = cs.params || %{}

    Map.new(@project_form_fields, fn field ->
      key = Atom.to_string(field)

      value =
        case Map.fetch(raw_params, key) do
          {:ok, v} -> v
          :error -> Ecto.Changeset.get_field(cs, field)
        end

      {key, if(is_nil(value), do: "", else: to_string(value))}
    end)
  end

  defp editing_project?(%Project{id: editing_id}, %Project{id: row_id}), do: editing_id == row_id
  defp editing_project?(_, _), do: false

  defp field_invalid?(%Phoenix.HTML.FormField{errors: errors}), do: errors != []

  defp field_describedby(field_id, field, has_hint? \\ false) do
    ids =
      []
      |> then(fn acc -> if has_hint?, do: ["#{field_id}-hint" | acc], else: acc end)
      |> then(fn acc -> if field_invalid?(field), do: ["#{field_id}-error" | acc], else: acc end)
      |> Enum.reverse()

    case ids do
      [] -> nil
      list -> Enum.join(list, " ")
    end
  end

  defp count_project_pending_approvals(project_id, policy_version)
       when is_binary(project_id) and is_integer(policy_version) do
    PendingDecision
    |> join(:inner, [d], r in Run, on: r.id == d.run_id)
    |> where(
      [d, r],
      r.project_id == ^project_id and d.status == "pending" and d.policy_version <= ^policy_version
    )
    |> Repo.aggregate(:count)
  rescue
    _ -> 0
  end

  defp count_project_pending_approvals(_, _), do: 0

  defp collect_preapproved_checks(report, projects) do
    from_projects =
      Enum.flat_map(projects, fn project ->
        case Jason.decode(project.named_checks_json || "[]") do
          {:ok, checks} when is_list(checks) ->
            checks
            |> Enum.filter(&(is_map(&1) and Map.get(&1, "preapproved_offline") == true))
            |> Enum.map(fn c ->
              %{
                name: c["name"] || "unnamed",
                project: project.name,
                runner_profile: c["runner_profile"] || "ex_sandbox_bwrap_offline"
              }
            end)

          _ ->
            []
        end
      end)

    (report.preapproved_checks || []) ++ from_projects
  end

  defp collect_permitted_connectors(report, projects) do
    from_projects =
      Enum.flat_map(projects, fn project ->
        case Jason.decode(project.permitted_connectors_json || "[]") do
          {:ok, connectors} when is_list(connectors) ->
            connectors
            |> Enum.filter(&is_map/1)
            |> Enum.map(fn c ->
              scope_parts =
                [c["organization"], c["project"], c["repository"], c["scope"]]
                |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))

              %{
                connector: c["connector"] || "read_only_connector",
                project: project.name,
                scope:
                  case scope_parts do
                    [] -> "read_only"
                    parts -> parts |> Enum.join("/") |> Redactor.redact()
                  end
              }
            end)

          _ ->
            []
        end
      end)

    (report.permitted_connectors || []) ++ from_projects
  end

  defp git_status_label(:ok), do: "Ready"
  defp git_status_label(:not_installed), do: "Not installed"
  defp git_status_label(:error), do: "Error"
  defp git_status_label(other), do: RunComponents.format_blocker_atom(other)

  defp kiro_status_label(:fake_peer), do: "FakePeer (test)"
  defp kiro_status_label(:ok), do: "Ready"
  defp kiro_status_label(:not_installed), do: "Not installed"
  defp kiro_status_label(:degraded), do: "Degraded"
  defp kiro_status_label(:error), do: "Error"
  defp kiro_status_label(other), do: RunComponents.format_blocker_atom(other)

  defp sandbox_status_label(:blocked_fail_closed), do: "Blocked — Fail-Closed (No Linux Worker)"
  defp sandbox_status_label(:fake_runner), do: "FakeRunner (test)"
  defp sandbox_status_label(:ok), do: "ExSandbox + Bubblewrap Verified"
  defp sandbox_status_label(other), do: RunComponents.format_blocker_atom(other)

  defp status_tone(:ok), do: :ok
  defp status_tone(:fake_peer), do: :info
  defp status_tone(:fake_runner), do: :info
  defp status_tone(:not_installed), do: :warn
  defp status_tone(:degraded), do: :warn
  defp status_tone(:blocked_fail_closed), do: :danger
  defp status_tone(:error), do: :danger
  defp status_tone(_), do: :neutral

  defp safe_list_projects do
    Projects.list_projects()
  rescue
    _ -> []
  end
end
