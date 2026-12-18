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

  alias BeamWeb.RunComponents

  import BeamWeb.SetupLive.ProjectForm,
    only: [
      editing_project?: 2,
      field_invalid?: 1,
      field_describedby: 2,
      field_describedby: 3,
      git_status_label: 1,
      kiro_status_label: 1,
      sandbox_status_label: 1,
      status_tone: 1,
      format_auth_status: 1,
      format_protocol_version: 2
    ]

  embed_templates "setup_live/*"

  @impl true
  defdelegate mount(params, session, socket), to: BeamWeb.SetupLive.Actions

  @impl true
  defdelegate handle_async(name, result, socket), to: BeamWeb.SetupLive.Actions

  @impl true
  defdelegate handle_event(event, params, socket), to: BeamWeb.SetupLive.Actions

  @impl true
  defdelegate handle_info(message, socket), to: BeamWeb.SetupLive.Actions

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      {if @live_action == :settings, do: "Settings", else: "Projects"}
      <:subtitle>
        <%= if @live_action == :settings do %>
          Check the local runtime, sandbox and connectors. Manage repository policies in <.link
            navigate={~p"/setup"}
            class="underline"
          >Projects</.link>.
        <% else %>
          Connect repositories and set the rules for each run.
        <% end %>
      </:subtitle>
      <:actions>
        <.button phx-click="rerun_preflight" phx-disable-with="Checking…" variant={:secondary}>
          <.icon name={:activity} /> {if @preflight_probing?,
            do: "Checking environment…",
            else: "Check environment"}
        </.button>
      </:actions>
    </.page_header>

    {diagnostics(assigns)}

    <section
      :if={@live_action != :settings}
      aria-label="Project registry"
      class={["project-editor", @projects == [] && "first-registration"]}
    >
      <%= if @projects != [] do %>
        {registry(assigns)}
      <% end %>

      {project_form(assigns)}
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
end
