defmodule BeamWeb.HistoryLive do
  @moduledoc """
  Run History & Scoped Check Rerun LiveView (`/history` and `/history/:id`).

  Implements `IMPLEMENTATION_PLAN.md` §6.3 #6 and M7:
  - `:index` (`/history`): URL-synced, debounced, paginated archive of past runs
    (filter by project, goal/PR query, risk category, and status) displaying
    copyable commit SHAs, Opus turns spent/allowance, 4-decimal reported credits,
    and unified UTC timestamps.
  - `:show` (`/history/:id`): read-only historical inspection of changed files,
    attempts, cited findings, approvals, and delivery records; live **Evidence
    Applicability Indicator** clearly separating immutable stored archive status
    from current project-policy applicability; and **Rerun Selected Checks
    Against Named Inputs** form with a separate **Hypothetical Rerun Compatibility
    Preview** and active-slot warning calling `Beam.Runs.rerun_checks/4` with
    `request_id` dedup without mutating historical records.
  """
  use BeamWeb, :live_view

  import BeamWeb.RunComponents,
    only: [
      sha_badge: 1,
      short_sha: 1,
      short_id: 1,
      format_credits: 1,
      format_utc: 1,
      format_blocker_atom: 1
    ]

  import BeamWeb.HistoryLive.Filters,
    only: [
      history_index_path: 2,
      filters_active?: 1,
      run_status_tone: 1,
      risk_tone: 1,
      decision_tone: 1,
      non_blank: 1
    ]

  embed_templates "history_live/*"

  @impl true
  defdelegate mount(params, session, socket), to: BeamWeb.HistoryLive.Archive

  @impl true
  defdelegate handle_params(params, uri, socket), to: BeamWeb.HistoryLive.Archive

  @impl true
  defdelegate handle_event(event, params, socket), to: BeamWeb.HistoryLive.Archive

  @impl true
  defdelegate handle_info(message, socket), to: BeamWeb.HistoryLive.Archive

  @impl true
  def render(%{mode: :show} = assigns) do
    ~H"""
    <.page_header>
      Run history
      <:subtitle>
        <%= if @run && @project do %>
          {@project.name} · {short_id(@run.id)} · Read-only archive
        <% else %>
          Inspect a past run or rerun selected checks.
        <% end %>
      </:subtitle>
      <:actions>
        <.link navigate={~p"/history"} class="btn btn-secondary">All history</.link>
        <%= if @run do %>
          <.link navigate={~p"/runs/#{@run.id}/review"} class="btn btn-secondary"><.icon name={
            :review
          } />Review</.link>
          <.link navigate={~p"/runs/#{@run.id}"} class="btn btn-secondary"><.icon name={:play} />Open run</.link>
        <% end %>
      </:actions>
    </.page_header>

    <%= if @run_not_found? or is_nil(@run) do %>
      <.card>
        <p class="text-sm font-medium text-rose-800">
          Historical run <span class="font-mono">{@run_id}</span> was not found.
        </p>
        <p class="mt-2 text-sm text-slate-600">
          <.link navigate={~p"/history"} class="underline hover:text-slate-900">
            Return to Run History
          </.link>
        </p>
      </.card>
    <% else %>
      <div class="record-page archive-page">
        <nav
          id="history-sections"
          class="section-links"
          aria-label="Archive sections"
          phx-hook="SectionLinks"
        >
          <a href="#historical-run-summary">Summary</a>
          <a href="#evidence-applicability-section">Evidence</a>
          <a href="#rerun-checks-section">Rerun checks</a>
          <a href="#history-attempts-section">Attempts</a>
          <a href="#history-approvals-section">Approvals</a>
        </nav>
        {archive_summary(assigns)}
        {rerun_checks(assigns)}
        {activity(assigns)}
      </div>
    <% end %>
    """
  end

  def render(assigns) do
    ~H"""
    {archive_index(assigns)}
    """
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------
end
