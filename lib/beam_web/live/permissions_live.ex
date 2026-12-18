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

  import BeamWeb.RunComponents,
    only: [
      sha_badge: 1,
      short_sha: 1,
      short_id: 1,
      format_utc: 1,
      format_countdown: 1
    ]

  alias Beam.Schemas.Validations

  import BeamWeb.PermissionsLive.Presentation,
    only: [
      decision_title: 1,
      test_summary_line: 3,
      format_runner_profile: 1,
      validity_statement: 1,
      policy_rule_for: 1,
      blocked_explanation: 1,
      remaining_seconds: 2,
      iso8601_or_blank: 1,
      history_status_tone: 1,
      non_blank: 1
    ]

  embed_templates "permissions_live/*"

  @impl true
  defdelegate mount(params, session, socket), to: BeamWeb.PermissionsLive.Decisions

  @impl true
  defdelegate handle_params(params, uri, socket), to: BeamWeb.PermissionsLive.Decisions

  @impl true
  defdelegate handle_event(event, params, socket), to: BeamWeb.PermissionsLive.Decisions

  @impl true
  defdelegate handle_info(message, socket), to: BeamWeb.PermissionsLive.Decisions

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      Approvals
      <:subtitle>
        <%= if @run do %>
          Run {short_id(@run.id)} <span :if={@project}>· {@project.name}</span> · {@run.goal}
        <% else %>
          Review one-time requests across all runs. Blocked actions cannot be approved.
        <% end %>
      </:subtitle>
      <:actions>
        <%= if @run do %>
          <.link navigate={~p"/runs/#{@run.id}"} class="btn btn-secondary">Back to run</.link>
          <.link navigate={~p"/runs/#{@run.id}/review"} class="btn btn-secondary">Review</.link>
          <.link navigate={~p"/permissions"} class="btn btn-secondary">All runs</.link>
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
      <div class="record-page inbox">
        <nav
          id="permissions-sections"
          class="section-links"
          aria-label="Approval sections"
          phx-hook="SectionLinks"
        >
          <a href="#pending-approvals-section">Pending <span>{length(@pending_decisions)}</span></a>
          <a href="#blocked-actions-section">Blocked <span>{length(@blocked_decisions)}</span></a>
          <a href="#decision-history-section">History <span>{length(@history_decisions)}</span></a>
        </nav>
        {pending(assigns)}
        {snapshot(assigns)}
        {blocked(assigns)}
        {audit_trail(assigns)}
      </div>
    <% end %>
    """
  end

  # ---------------------------------------------------------------------------
  # Formatting & View Helpers
  # ---------------------------------------------------------------------------
end
