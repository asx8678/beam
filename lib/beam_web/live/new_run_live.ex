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

  alias BeamWeb.RunComponents

  import BeamWeb.NewRunLive.Input,
    only: [
      clean_backticks: 1,
      format_suggestion_reason: 1,
      default_credit_limit_micros: 0,
      default_stop_threshold_bps: 0,
      parse_credits_to_micros: 2,
      parse_pct_to_bps: 2
    ]

  embed_templates "new_run_live/*"

  @impl true
  defdelegate mount(params, session, socket), to: BeamWeb.NewRunLive.Launch

  @impl true
  defdelegate handle_params(params, uri, socket), to: BeamWeb.NewRunLive.Launch

  @impl true
  defdelegate handle_event(event, params, socket), to: BeamWeb.NewRunLive.Launch

  @impl true
  defdelegate handle_info(message, socket), to: BeamWeb.NewRunLive.Launch

  @impl true
  def render(assigns) do
    ~H"""
    <div class="launch-page">
      <.page_header :if={@projects != []}>
        New run
        <:actions>
          <.link navigate={~p"/setup"} class="text-link"><.icon name={:setup} /> Manage projects</.link>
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
              Finish the active run before starting another.
            <% end %>
          </div>
          <p class="mt-0.5 text-xs opacity-90">
            <span class="font-medium">{active_run_for_banner.status}</span>
            · {active_run_for_banner.goal}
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

      <%= if @projects == [] do %>
        <section class="first-project">
          <div class="project-path" aria-hidden="true">
            <span><.icon name={:setup} /></span><span><.beam_mark /></span><span><.icon name={:check} /></span>
          </div>
          <h1>Connect your first project</h1>
          <p>
            Give Beam a Git repository to work in. Then describe a task or paste a pull request to start your first run.
          </p>
          <.link navigate={~p"/setup"} class="btn btn-primary"><.icon name={:plus} /> Add project</.link>
        </section>
      <% else %>
        {configuration(assigns)}
        {preview(assigns)}
      <% end %>
    </div>
    """
  end

  defp duration_label(value) do
    case Integer.parse(to_string(value)) do
      {n, ""} when n > 0 and rem(n, 3600) == 0 -> "#{div(n, 3600)}h"
      {n, ""} when n > 0 and rem(n, 60) == 0 -> "#{div(n, 60)}m"
      {n, ""} when n > 0 -> "#{n}s"
      _ -> "Check time limit"
    end
  end
end
