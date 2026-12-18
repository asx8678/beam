defmodule BeamWeb.ReviewLive do
  @moduledoc """
  Run Review & Delivery LiveView (`/runs/:id/review`).

  Implements `IMPLEMENTATION_PLAN.md` §6.3 #5, M7, and M8:
  - Surfaces candidate drift and unmet/expired Critical review alerts immediately
    below the page header (`role="alert"`), and flags any Draft PR or local
    branch delivered for an older commit as outdated.
  - Compares immutable baseline vs. candidate full & short commit SHAs (with
    1-click copy via `RunComponents.sha_badge/1`), shows the run branch
    (`refs/beam/runs/<run_id>`), and displays an explicit
    **`Read-only PR Review — Publish disabled`** banner when `read_only_mode` is
    enabled.
  - Shows changed files summary, accurate per-file write-path compliance
    (handling renames via `raw_paths` and warning when zero write paths are
    reserved), and a bounded redacted diff viewer.
  - Displays the Checks & Evidence Applicability Matrix (highlighting frozen
    reproducer baseline FAIL -> candidate PASS) with live **`Valid`** vs
    **`Invalidated`** badges computed via `Beam.Verification.Runner.evidence_applicability/3`.
  - Surfaces unresolved risks (severity-ordered citations, open
    `accepted_unknown` items, denied/unverified checks) and mandatory
    publication gates from `Beam.Publishing.publish_gates/2`, including
    server-authorized *Record human review* (`Beam.Budget.record_human_critical_review/4`)
    and *Increase Opus budget (+1 turn)* (`Beam.Budget.increase_opus_budget/4`).
  - Offers *Deliver Local Branch* (`Beam.Publishing.deliver_local_branch/4`)
    aligned with the displayed local branch ref and separately authorized
    *Publish Draft PR* (`Beam.Publishing.publish_draft_pr/4`) via a
    focus-trapped confirmation modal (`FocusModal`) bound to `(run_id,
    candidate_commit_sha, composite_binding_digest, target_branch, title,
    request_id)`.
  """
  use BeamWeb, :live_view

  import BeamWeb.RunComponents,
    only: [
      sha_badge: 1,
      short_sha: 1,
      short_id: 1,
      format_blocker_atom: 1
    ]

  import BeamWeb.ReviewLive.Presentation,
    only: [risk_tone: 1, severity_tone: 1, compliance_tone: 1, non_blank: 1, safe_http_url?: 1]

  embed_templates "review_live/*"

  @impl true
  defdelegate mount(params, session, socket), to: BeamWeb.ReviewLive.Actions

  @impl true
  defdelegate handle_params(params, uri, socket), to: BeamWeb.ReviewLive.Actions

  @impl true
  defdelegate handle_event(event, params, socket), to: BeamWeb.ReviewLive.Actions

  @impl true
  defdelegate handle_info(message, socket), to: BeamWeb.ReviewLive.Actions

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      Review &amp; delivery
      <:subtitle>
        <%= if @run && @project do %>
          {@project.name} · {short_id(@run.id)} · {@run.goal}
        <% else %>
          Compare revisions and verify evidence before delivery.
        <% end %>
      </:subtitle>
      <:actions>
        <%= if @run do %>
          <.link navigate={~p"/runs/#{@run.id}"} class="btn btn-secondary"><.icon name={:play} />Run</.link>
          <.link navigate={~p"/runs/#{@run.id}/permissions"} class="btn btn-secondary"><.icon name={
            :permissions
          } />Approvals</.link>
          <.link navigate={~p"/history/#{@run.id}"} class="btn btn-secondary"><.icon name={:history} />History</.link>
        <% end %>
      </:actions>
    </.page_header>

    <%= if @run_not_found? or is_nil(@run) do %>
      <.card>
        <p class="text-sm font-medium text-rose-800">
          Run <span class="font-mono">{@run_id}</span> was not found.
        </p>
        <p class="mt-2 text-sm text-slate-600">
          <.link navigate={~p"/history"} class="underline hover:text-slate-900">
            Browse Run History
          </.link>
        </p>
      </.card>
    <% else %>
      <div class="record-page review-page">
        {delivery_status(assigns)}
        <nav
          id="review-sections"
          class="section-links"
          aria-label="Review sections"
          phx-hook="SectionLinks"
        >
          <a href="#commit-comparison-card">Commits</a>
          <a href="#checks-matrix-section">Checks</a>
          <a href="#diff-section">Changes</a>
          <a href="#unresolved-risks-section">Findings</a>
          <a href="#publish-gates-section">Requirements</a>
          <a href="#delivery-actions-section">Delivery</a>
        </nav>
        {evidence(assigns)}
        {review_gates(assigns)}
        {delivery(assigns)}
        {publish_dialog(assigns)}
      </div>
    <% end %>
    """
  end

  # ---------------------------------------------------------------------------
  # Formatting Helpers
  # ---------------------------------------------------------------------------
end
