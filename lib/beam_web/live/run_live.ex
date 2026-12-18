defmodule BeamWeb.RunLive do
  @moduledoc """
  Current Run LiveView (`/runs/:id`, §6.3 #3).

  Implements:
  - Subscribe-first PubSub mount (`"run:\#{run_id}"`, `"approvals:pending"`,
    `"runs:index"`) with monotonic `last_applied_seq` tracking and missed-event
    catch-up using authoritative snapshots and a paged audit trail.
  - Pinned Blocker & Next-Action Banner fixed above BOTH `?view=list` and
    `?view=graph` views with concrete blockers, direct actions, and
    Independent Checks Continuing While Waiting.
  - Live Telemetry & Budget Strip (active planner, requested vs. active effort,
    Effort Mismatch Alert with zero silent Opus spend, worker pool / scaling /
    backpressure, risk & Opus turn budget with escalation reasons, reported
    credits by model + outstanding estimates + Delayed-Metering Uncertainty).
  - Task List (`?view=list`) with dedicated `Dependencies` column + additive
    topological DAG Graph toggle (`?view=graph`).
  - Task Inspector Drawer (`?task=:task_id`) displaying objective, deliverable,
    `input_refs`, write reservations or `read-only · 0 writable paths`,
    attempts (`superseded` tag), structured evidence citations, and bounded
    redacted artifacts.
  - Server-authorized, `(run_id, request_id)`-deduplicated run controls.
  """
  use BeamWeb, :live_view

  alias BeamWeb.RunComponents

  import BeamWeb.RunLive.Presentation,
    only: [
      view_patch_path: 3,
      format_input_ref: 1,
      default_events_limit: 0,
      visible_events: 2,
      format_duration_sec: 1,
      clean_backticks: 1,
      safe_http_url?: 1
    ]

  embed_templates "run_live/*"

  @impl true
  defdelegate mount(params, session, socket), to: BeamWeb.RunLive.Subscriptions

  @impl true
  defdelegate handle_params(params, uri, socket), to: BeamWeb.RunLive.Subscriptions

  @impl true
  defdelegate handle_info(message, socket), to: BeamWeb.RunLive.Subscriptions

  @impl true
  defdelegate handle_event(event, params, socket), to: BeamWeb.RunLive.Controls

  @impl true
  def render(assigns) do
    ~H"""
    <div id="run-live-root" data-run-id={@run.id} data-last-applied-seq={@last_applied_seq}>
      <header class="run-heading">
        <div class="run-identity">
          <.icon name={:setup} /> {@project.name}
          <RunComponents.status_badge status={@run.status} kind={:run} />
          <RunComponents.risk_badge
            risk={@run.risk_category}
            reason={clean_backticks(@run.risk_reason)}
            reclassified={@risk_reclassified?}
          />
          <span :if={@run.read_only_mode} class="text-sky-900">Read-only PR Review</span>
        </div>
        <h1>{@run.goal}</h1>
        <div class="run-refs">
          <span class="mt-1.5 flex flex-wrap items-center gap-2 text-xs text-slate-600">
            <RunComponents.sha_badge id="run-header-base-sha" sha={@run.base_commit_sha} label="base" />
            <RunComponents.sha_badge id="run-header-head-sha" sha={@run.head_commit_sha} label="head" />
            <RunComponents.sha_badge
              :if={@run.candidate_commit_sha}
              id="run-header-candidate-sha"
              sha={@run.candidate_commit_sha}
              label="candidate"
            />
            <span class="font-mono text-[11px] text-slate-600 tabular-nums">
              rev r{@run.current_plan_revision} · seq #{@last_applied_seq}
            </span>
            <span
              :if={is_integer(@run.time_limit_sec) or not is_nil(@run.deadline_at)}
              id="run-deadline-meta"
              class="font-mono text-[11px] text-slate-600 tabular-nums"
            >
              Limit: {format_duration_sec(@run.time_limit_sec)}
              <span :if={@run.deadline_at}>
                · Deadline: {RunComponents.format_utc(@run.deadline_at)}
              </span>
            </span>
          </span>
          <span
            :if={
              (is_binary(@run.pr_url) and @run.pr_url != "") or
                (is_binary(@run.pr_ref) and @run.pr_ref != "")
            }
            id="run-pr-meta"
            class="mt-1.5 flex flex-wrap items-center gap-2 text-xs text-slate-600"
          >
            <span
              :if={is_binary(@run.pr_url) and @run.pr_url != ""}
              class="inline-flex flex-wrap items-center gap-1"
            >
              <span class="font-semibold text-slate-700">PR:</span>
              <%= if safe_http_url?(@run.pr_url) do %>
                <a
                  href={@run.pr_url}
                  target="_blank"
                  rel="noopener noreferrer"
                  class="break-all font-mono text-[11px] text-sky-900 underline decoration-sky-300 underline-offset-2 hover:text-sky-950"
                >
                  {@run.pr_url}
                </a>
              <% else %>
                <code class="break-all rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-800">
                  {@run.pr_url}
                </code>
              <% end %>
            </span>
            <span
              :if={is_binary(@run.pr_ref) and @run.pr_ref != ""}
              class="inline-flex items-center gap-1"
            >
              <span class="font-semibold text-slate-700">PR ref:</span>
              <code class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-800">
                {@run.pr_ref}
              </code>
            </span>
          </span>
        </div>
        <div class="page-actions">
          <.link navigate={~p"/runs/#{@run.id}/permissions"} class="btn btn-secondary"><.icon name={
            :permissions
          } />Approvals ({@run_pending_decisions_count})</.link>
          <.link navigate={~p"/runs/#{@run.id}/review"} class="btn btn-primary">Review &amp; Deliver
          <.icon name={:arrow} /></.link>
        </div>
      </header>

      <RunComponents.blocker_banner
        id="pinned-blocker-banner"
        blockers={@blockers}
        continuing_tasks={@continuing_tasks}
        run_id={@run.id}
        view_mode={@view_mode}
        run_terminal?={@run_terminal?}
        has_permission_blockers?={@has_permission_blockers?}
        class="mb-5"
      />

      {telemetry(assigns)}

      {controls(assigns)}

      <div class="task-toolbar">
        <h2>Tasks <span>{length(@tasks)}</span></h2>
        <nav aria-label="Task view mode" class="segment">
          <.link
            id="view-toggle-list"
            patch={view_patch_path(@run.id, "list", @selected_task_id)}
            aria-current={@view_mode == "list" && "page"}
          >
            <.icon name={:list} /> List
          </.link>
          <.link
            id="view-toggle-graph"
            patch={view_patch_path(@run.id, "graph", @selected_task_id)}
            aria-current={@view_mode == "graph" && "page"}
          >
            <.icon name={:graph} /> Graph
          </.link>
        </nav>
        <div class="workflow-links">
          <.link class="text-link" navigate={~p"/agents?run=#{@run.id}"}><.icon name={:agents} />Agents</.link>
          <.link class="text-link" navigate={~p"/activity?run=#{@run.id}"}><.icon name={:activity} />Activity</.link>
        </div>
      </div>
      {workspace(assigns)}

      {audit_trail(assigns)}
    </div>
    """
  end

  # ---------------------------------------------------------------------------
  # State Loading & Catch-Up Helpers
  # ---------------------------------------------------------------------------
end
