defmodule BeamWeb.RunComponents do
  @moduledoc """
  Reusable pure Phoenix function components and canonical formatting helpers
  for run telemetry, copyable commit SHA badges, risk/status pills, pinned
  blocker banners, and accessible topological DAG lane graphs (`?view=graph`).
  """

  use Phoenix.Component
  use BeamWeb, :verified_routes

  alias BeamWeb.CoreComponents

  # ---------------------------------------------------------------------------
  # Commit SHA Badge (with accessible 1-click CopyToClipboard hook)
  # ---------------------------------------------------------------------------

  @doc """
  Renders a 7-character short commit SHA pill carrying the full 40/64-character
  immutable SHA in `title` and `data-full-sha`, paired with an accessible
  1-click `Copy` button (`phx-hook="CopyToClipboard"`).
  """
  attr :id, :string, default: nil
  attr :sha, :string, default: nil
  attr :label, :string, default: nil
  attr :show_full, :boolean, default: false
  attr :copyable, :boolean, default: true
  attr :class, :string, default: ""

  def sha_badge(assigns) do
    short = short_sha(assigns.sha)

    copy_btn_id =
      if is_binary(assigns.id) and assigns.id != "" do
        "#{assigns.id}-copy"
      else
        "copy-sha-#{short}-#{System.unique_integer([:positive, :monotonic])}"
      end

    assigns =
      assigns
      |> assign(:short, short)
      |> assign(:copy_btn_id, copy_btn_id)

    ~H"""
    <span
      :if={is_binary(@sha) and @sha != ""}
      id={@id}
      class={["inline-flex flex-wrap items-center gap-1.5", @class]}
    >
      <span
        class="inline-flex items-center gap-1 rounded border border-slate-300 bg-slate-100 px-1.5 py-0.5 font-mono text-xs font-medium text-slate-900 tabular-nums"
        title={@sha}
        data-full-sha={@sha}
      >
        <span
          :if={@label}
          class="font-sans text-[10px] font-semibold uppercase tracking-wide text-slate-700"
        >
          {@label}
        </span>
        <span>{@short}</span>
      </span>
      <button
        :if={@copyable}
        id={@copy_btn_id}
        type="button"
        phx-hook="CopyToClipboard"
        data-copy-text={@sha}
        data-copied-label="Copied"
        data-copied-announcement={"Copied #{@label || "SHA"} #{@short} to clipboard"}
        aria-label={"Copy full SHA #{@sha}"}
        title={"Copy full SHA #{@sha}"}
        class="inline-flex items-center rounded border border-slate-300 bg-white px-1.5 py-0.5 font-sans text-[10px] font-medium text-slate-700 transition-[background-color,border-color,color,transform] duration-150 ease-out hover:border-slate-400 hover:bg-slate-50 hover:text-slate-950 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-slate-900 data-[copied=true]:border-emerald-300 data-[copied=true]:bg-emerald-50 data-[copied=true]:text-emerald-900"
      >
        <span data-copy-label>Copy</span>
      </button>
      <code
        :if={@show_full}
        class="select-all break-all rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-700"
      >
        {@sha}
      </code>
    </span>
    <span
      :if={not is_binary(@sha) or @sha == ""}
      id={@id}
      class={[
        "inline-flex items-center rounded border border-slate-200 bg-slate-50 px-1.5 py-0.5 font-mono text-xs text-slate-600",
        @class
      ]}
    >
      <span :if={@label} class="mr-1 font-sans text-[10px] font-semibold uppercase tracking-wide text-slate-700">
        {@label}
      </span>
      —
    </span>
    """
  end

  # ---------------------------------------------------------------------------
  # Risk Category Badge
  # ---------------------------------------------------------------------------

  @doc """
  Renders a semantic risk tier pill (`routine`, `complex`, `critical`) with
  optional reclassification marker and rule reason tooltip.
  """
  attr :risk, :string, required: true
  attr :reason, :string, default: nil
  attr :reclassified, :boolean, default: false
  attr :class, :string, default: ""

  def risk_badge(assigns) do
    normalized = normalize_string(assigns.risk, "routine")
    assigns = assign(assigns, :normalized, normalized)

    ~H"""
    <span
      class={[
        "inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-semibold tracking-tight",
        @normalized == "routine" && "border-slate-300 bg-slate-100 text-slate-800",
        @normalized == "complex" && "border-amber-300 bg-amber-50 text-amber-950",
        @normalized == "critical" && "border-rose-300 bg-rose-50 text-rose-950",
        @class
      ]}
      title={@reason}
      data-risk-category={@normalized}
    >
      <span
        class={[
          "h-1.5 w-1.5 rounded-full",
          @normalized == "routine" && "bg-slate-600",
          @normalized == "complex" && "bg-amber-600",
          @normalized == "critical" && "bg-rose-600"
        ]}
        aria-hidden="true"
      />
      <span>{risk_label(@normalized)}</span>
      <span
        :if={@reclassified}
        class="rounded bg-white/90 px-1 py-0.5 font-mono text-[10px] font-medium uppercase text-slate-700"
      >
        elevated
      </span>
    </span>
    """
  end

  # ---------------------------------------------------------------------------
  # Semantic Status Badge (unified with CoreComponents.status_badge/1)
  # ---------------------------------------------------------------------------

  @doc """
  Renders a semantic status pill for run, task, process, outcome, finding,
  dependency, or decision states. Delegates directly to
  `BeamWeb.CoreComponents.status_badge/1` to eliminate component drift.
  """
  attr :status, :string, default: nil
  attr :tone, :atom, default: nil, values: [nil, :neutral, :ok, :warn, :danger, :info]
  attr :kind, :atom, default: :generic
  attr :label, :string, default: nil
  attr :class, :string, default: ""
  slot :inner_block

  def status_badge(assigns) do
    CoreComponents.status_badge(assigns)
  end

  # ---------------------------------------------------------------------------
  # Pinned Blocker & Next-Action Banner
  # ---------------------------------------------------------------------------

  @doc """
  Renders the Pinned Blocker & Next-Action Banner fixed above BOTH `?view=list`
  and `?view=graph` views, listing concrete blockers, direct actions, and
  independent checks continuing while waiting.

  Preserves `?view={@view_mode}` on Continuing Checks links, disables mutating
  actions when `@run_terminal? == true`, conditionally displays the permissions
  shortcut only when `@has_permission_blockers? == true`, and routes Critical
  review sign-off CTAs cleanly to `/runs/:id/review#publish-gates-section`.
  """
  attr :id, :string, default: "pinned-blocker-banner"
  attr :blockers, :list, default: []
  attr :continuing_tasks, :list, default: []
  attr :run_id, :string, required: true
  attr :view_mode, :string, default: "list"
  attr :run_terminal?, :boolean, default: false
  attr :has_permission_blockers?, :boolean, default: true
  attr :class, :string, default: ""

  def blocker_banner(assigns) do
    has_danger? = Enum.any?(assigns.blockers, &(&1[:severity] == :danger))
    view_mode = if assigns.view_mode == "graph", do: "graph", else: "list"

    assigns =
      assigns
      |> assign(:has_danger?, has_danger?)
      |> assign(:normalized_view_mode, view_mode)

    ~H"""
    <section
      :if={@blockers != []}
      id={@id}
      role="region"
      aria-label="Pinned blockers and next actions"
      class={[
        "rounded-xl border p-4 shadow-xs",
        @has_danger? && "border-rose-300 bg-rose-50/85",
        not @has_danger? && "border-amber-300 bg-amber-50/90",
        @class
      ]}
    >
      <div class="flex flex-wrap items-start justify-between gap-3">
        <div>
          <div class="flex items-center gap-2">
            <span
              class={[
                "inline-flex h-2 w-2 rounded-full",
                @has_danger? && "bg-rose-600",
                not @has_danger? && "bg-amber-600"
              ]}
              aria-hidden="true"
            />
            <h2 class={[
              "text-sm font-semibold tracking-tight",
              @has_danger? && "text-rose-950",
              not @has_danger? && "text-amber-950"
            ]}>
              Pinned Blocker &amp; Next Actions ({length(@blockers)})
            </h2>
          </div>
          <p class="mt-0.5 text-xs text-slate-700">
            Actionable items pinned above both List and Graph views. Unrelated independent checks continue uninterrupted.
          </p>
        </div>

        <.link
          :if={@has_permission_blockers?}
          navigate={~p"/runs/#{@run_id}/permissions"}
          class="inline-flex items-center gap-1 rounded-md border border-slate-300 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-800 shadow-2xs transition-[background-color,border-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
        >
          Inspect permission requests &rarr;
        </.link>
      </div>

      <ul class="mt-3 space-y-2.5">
        <li
          :for={blocker <- @blockers}
          class="rounded-lg border border-slate-200/90 bg-white p-3 shadow-2xs"
        >
          <div class="flex flex-wrap items-start justify-between gap-3">
            <div class="min-w-0 flex-1">
              <div class="flex flex-wrap items-center gap-2">
                <.status_badge
                  status={blocker[:badge] || to_string(blocker[:kind] || "blocked")}
                  kind={:decision}
                />
                <span class="text-sm font-semibold text-slate-950">{blocker.title}</span>
              </div>
              <p class="mt-1 text-sm leading-relaxed text-slate-800">{blocker.summary}</p>
              <p
                :if={is_binary(blocker[:remediation]) and blocker[:remediation] != ""}
                class="mt-1 text-xs text-slate-600"
              >
                <span class="font-semibold text-slate-700">Next step:</span>
                {blocker.remediation}
              </p>
            </div>

            <div class="flex flex-wrap items-center gap-2">
              <%= for action <- blocker[:actions] || [] do %>
                <%= cond do %>
                  <% action[:event] == "record_human_critical_review" -> %>
                    <.link
                      navigate={~p"/runs/#{@run_id}/review#publish-gates-section"}
                      class="inline-flex items-center gap-1 rounded-md bg-slate-900 px-3 py-1.5 text-xs font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-slate-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                    >
                      Review &amp; sign off &rarr;
                    </.link>

                  <% is_binary(action[:href]) -> %>
                    <.link
                      navigate={action.href}
                      class={[
                        "inline-flex items-center gap-1 rounded-md px-3 py-1.5 text-xs font-medium transition-[background-color,border-color,transform] duration-150 ease-out active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900",
                        action[:variant] == :secondary &&
                          "border border-slate-300 bg-white text-slate-800 hover:bg-slate-50",
                        action[:variant] != :secondary && "bg-slate-900 text-white hover:bg-slate-800"
                      ]}
                    >
                      {action.label}
                    </.link>

                  <% is_binary(action[:event]) -> %>
                    <button
                      type="button"
                      phx-click={action.event}
                      phx-value-id={action[:value_id]}
                      phx-value-kind={action[:value_kind]}
                      phx-disable-with={action[:disable_with]}
                      data-confirm={action[:confirm]}
                      disabled={@run_terminal? or action[:disabled] == true}
                      title={@run_terminal? && "Run is terminal — mutating actions are disabled"}
                      class={[
                        "inline-flex items-center gap-1 rounded-md px-3 py-1.5 text-xs font-medium transition-[background-color,border-color,transform] duration-150 ease-out active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900 disabled:cursor-not-allowed disabled:opacity-50 disabled:active:scale-100",
                        action[:variant] == :primary &&
                          "bg-slate-900 text-white hover:bg-slate-800 disabled:hover:bg-slate-900",
                        action[:variant] != :primary &&
                          "border border-slate-300 bg-white text-slate-800 hover:bg-slate-50 disabled:hover:bg-white"
                      ]}
                    >
                      {action.label}
                    </button>

                  <% true -> %>
                <% end %>
              <% end %>
            </div>
          </div>
        </li>
      </ul>

      <div
        id="continuing-independent-checks"
        class="mt-3 rounded-lg border border-slate-200/80 bg-white/85 px-3 py-2.5"
      >
        <div class="flex flex-wrap items-center justify-between gap-2">
          <h3 class="text-xs font-semibold uppercase tracking-wide text-slate-700">
            Independent Checks Continuing While Waiting
          </h3>
          <span class="font-mono text-xs text-slate-600 tabular-nums">
            {length(@continuing_tasks)} active / ready
          </span>
        </div>

        <%= if @continuing_tasks == [] do %>
          <p class="mt-1 text-xs text-slate-600">
            No other independent checks are currently running or queued.
          </p>
        <% else %>
          <ul class="mt-2 flex flex-wrap gap-2">
            <li :for={task <- @continuing_tasks}>
              <.link
                patch={~p"/runs/#{@run_id}?view=#{@normalized_view_mode}&task=#{task.id}"}
                class="inline-flex items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs text-slate-800 transition-[border-color,background-color] duration-150 hover:border-slate-400 hover:bg-slate-50 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
              >
                <span class="font-mono font-semibold text-slate-950">{task.logical_key}</span>
                <span class="text-slate-600" aria-hidden="true">&middot;</span>
                <span class="font-mono text-[11px] text-slate-600">{task.kind}</span>
                <.status_badge status={task.status} kind={:task} />
              </.link>
            </li>
          </ul>
        <% end %>
      </div>
    </section>
    """
  end

  # ---------------------------------------------------------------------------
  # Additive Topological DAG Graph (?view=graph)
  # ---------------------------------------------------------------------------

  @node_w 248
  @node_h 112
  @col_gap 84
  @row_gap 24
  @pad_x 24
  @pad_y 46

  @doc """
  Renders a deterministic SVG + HTML topological lane graph for `?view=graph`.
  Clicking any task node patches `?view=graph&task=:id` to open the inspector
  drawer without losing graph context.

  Skip-lane edges route cleanly through vertical lane gutters and a dedicated
  bottom channel so lines never cross behind intermediate cards, and every node
  link embeds an `sr-only` upstream/downstream dependency summary for screen
  readers.
  """
  attr :run_id, :string, required: true
  attr :tasks, :list, required: true
  attr :dependencies, :list, required: true
  attr :dep_states, :map, default: %{}
  attr :selected_task_id, :string, default: nil

  def dag_graph(assigns) do
    layout = compute_dag_layout(assigns.tasks, assigns.dependencies, assigns.dep_states)
    assigns = assign(assigns, :layout, layout)

    ~H"""
    <div id="run-dag-graph" class="rounded-xl border border-slate-200 bg-white shadow-xs">
      <div class="flex flex-wrap items-center justify-between gap-2 border-b border-slate-200 px-4 py-3">
        <div>
          <h3 class="text-sm font-semibold text-slate-950">Task Dependency Graph (Topological Lanes)</h3>
          <p class="text-xs text-slate-600">
            Parallel independent tasks align vertically per lane. Click any node to inspect citations, attempts, and write bounds.
          </p>
        </div>
        <div
          class="flex flex-wrap items-center gap-3 font-mono text-[11px] text-slate-700"
          aria-label="Dependency edge legend"
        >
          <span class="inline-flex items-center gap-1.5">
            <svg width="24" height="10" viewBox="0 0 24 10" aria-hidden="true">
              <line x1="1" y1="5" x2="17" y2="5" stroke="#10b981" stroke-width="2" />
              <path d="M16,2 L23,5 L16,8 z" fill="#10b981" />
            </svg>
            met
          </span>
          <span class="inline-flex items-center gap-1.5">
            <svg width="24" height="10" viewBox="0 0 24 10" aria-hidden="true">
              <line x1="1" y1="5" x2="17" y2="5" stroke="#94a3b8" stroke-width="2" stroke-dasharray="4,3" />
              <path d="M16,2 L23,5 L16,8 z" fill="#94a3b8" />
            </svg>
            waiting
          </span>
          <span class="inline-flex items-center gap-1.5">
            <svg width="24" height="10" viewBox="0 0 24 10" aria-hidden="true">
              <line x1="1" y1="5" x2="17" y2="5" stroke="#f59e0b" stroke-width="2" stroke-dasharray="5,4" />
              <path d="M16,2 L23,5 L16,8 z" fill="#f59e0b" />
            </svg>
            blocked: unknown
          </span>
          <span class="inline-flex items-center gap-1.5">
            <svg width="24" height="10" viewBox="0 0 24 10" aria-hidden="true">
              <line x1="1" y1="5" x2="17" y2="5" stroke="#e11d48" stroke-width="2" stroke-dasharray="5,4" />
              <path d="M16,2 L23,5 L16,8 z" fill="#e11d48" />
            </svg>
            blocked: approval
          </span>
        </div>
      </div>

      <%= if @layout.nodes == [] do %>
        <div class="p-8 text-center text-sm text-slate-600">
          No tasks planned for this run yet.
        </div>
      <% else %>
        <div class="dag-canvas max-h-[68vh] overflow-auto p-3">
          <div
            class="relative"
            style={"width: #{@layout.width}px; height: #{@layout.height}px;"}
          >
            <div
              :for={lane <- @layout.lanes}
              class="absolute top-2 font-mono text-[11px] font-semibold uppercase tracking-wide text-slate-600"
              style={"left: #{lane.x}px; width: #{lane.w}px;"}
            >
              Lane {lane.index} · {lane.count} {if lane.count == 1, do: "task", else: "tasks"}
            </div>

            <svg
              class="pointer-events-none absolute inset-0"
              width={@layout.width}
              height={@layout.height}
              viewBox={"0 0 #{@layout.width} #{@layout.height}"}
              aria-hidden="true"
            >
              <defs>
                <marker id="arrow-met" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
                  <path d="M0,1 L7,4 L0,7 z" fill="#10b981" />
                </marker>
                <marker id="arrow-waiting" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
                  <path d="M0,1 L7,4 L0,7 z" fill="#94a3b8" />
                </marker>
                <marker id="arrow-unknown" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
                  <path d="M0,1 L7,4 L0,7 z" fill="#f59e0b" />
                </marker>
                <marker id="arrow-approval" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
                  <path d="M0,1 L7,4 L0,7 z" fill="#e11d48" />
                </marker>
              </defs>

              <path
                :for={edge <- @layout.edges}
                d={edge.path}
                fill="none"
                stroke={edge.stroke}
                stroke-width="2"
                stroke-dasharray={edge.dasharray}
                marker-end={edge.marker}
              />
            </svg>

            <.link
              :for={node <- @layout.nodes}
              id={"dag-node-#{node.task.id}"}
              patch={~p"/runs/#{@run_id}?view=graph&task=#{node.task.id}"}
              data-task-node={node.task.logical_key}
              aria-current={@selected_task_id == node.task.id && "true"}
              class={[
                "absolute flex flex-col justify-between overflow-hidden rounded-lg border bg-white p-2.5 text-left shadow-2xs transition-[border-color,box-shadow] duration-150 ease-out hover:shadow-sm focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900",
                @selected_task_id == node.task.id && "border-slate-950 ring-2 ring-slate-950/20",
                @selected_task_id != node.task.id && node_border_class(node.task.status),
                node.task.status in ["superseded", "cancelled"] && "border-dashed opacity-75"
              ]}
              style={"left: #{node.x}px; top: #{node.y}px; width: #{node.w}px; height: #{node.h}px;"}
            >
              <div class="flex min-w-0 items-start justify-between gap-2">
                <div class="min-w-0 flex-1">
                  <div class="truncate font-mono text-xs font-semibold text-slate-950">
                    {node.task.logical_key}
                  </div>
                  <div
                    class="mt-0.5 line-clamp-2 text-[11px] leading-snug text-slate-600"
                    title={node.task.objective}
                  >
                    {node.task.objective}
                  </div>
                </div>
                <span class="shrink-0 rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[10px] font-medium text-slate-700">
                  {node.task.kind}
                </span>
              </div>

              <div class="flex min-w-0 items-center justify-between gap-1.5 pt-1">
                <div class="flex min-w-0 items-center gap-1 overflow-hidden">
                  <.status_badge
                    status={node.task.status}
                    kind={:task}
                    class="max-w-[92px] truncate px-1.5 py-0.5 text-[10px]"
                  />
                  <.status_badge
                    :if={node.task.finding_status != "none"}
                    status={node.task.finding_status}
                    kind={:finding}
                    class="max-w-[84px] truncate px-1.5 py-0.5 text-[10px]"
                  />
                </div>
                <span class="shrink-0 font-mono text-[10px] text-slate-600 tabular-nums">
                  att {node.task.attempt_count}/{node.task.max_attempts}
                </span>
              </div>

              <span class="sr-only">{node.sr_dependency_summary}</span>
            </.link>
          </div>
        </div>
      <% end %>
    </div>
    """
  end

  # ---------------------------------------------------------------------------
  # Canonical Pure Formatting Helpers (shared across all 6 LiveViews)
  # ---------------------------------------------------------------------------

  @doc "Returns the 7-character short display prefix for a commit SHA or digest."
  @spec short_sha(String.t() | nil) :: String.t()
  def short_sha(sha) when is_binary(sha) and byte_size(sha) >= 7, do: String.slice(sha, 0, 7)
  def short_sha(sha) when is_binary(sha), do: sha
  def short_sha(_), do: "—"

  @doc "Returns the 8-character short display prefix for a UUID."
  @spec short_id(String.t() | nil) :: String.t()
  def short_id(id) when is_binary(id) and byte_size(id) >= 8, do: String.slice(id, 0, 8)
  def short_id(id) when is_binary(id), do: id
  def short_id(_), do: "—"

  @doc """
  Formats integer micro-credits (`1_000_000 = 1.0` credit) consistently to 4
  decimal places without float drift, preserving negative signs on sub-1.0
  balances (e.g., `-500_000 -> "-0.5000 cr"`).
  """
  @spec format_credits(integer() | nil) :: String.t()
  def format_credits(micros) when is_integer(micros) do
    sign = if micros < 0, do: "-", else: ""
    abs_m = abs(micros)
    whole = div(abs_m, 1_000_000)
    frac = abs_m |> rem(1_000_000) |> div(100)
    frac_str = frac |> Integer.to_string() |> String.pad_leading(4, "0")
    "#{sign}#{whole}.#{frac_str} cr"
  end

  def format_credits(_), do: "0.0000 cr"

  @doc "Formats basis points (e.g., `9000` -> `\"90%\"`, `9250` -> `\"92.5%\"`)."
  @spec format_bps_pct(integer() | nil) :: String.t()
  def format_bps_pct(bps) when is_integer(bps) do
    whole = div(bps, 100)
    tenth = div(rem(bps, 100), 10)
    if tenth == 0, do: "#{whole}%", else: "#{whole}.#{tenth}%"
  end

  def format_bps_pct(_), do: "90%"

  @doc "Returns the operator-facing planner label."
  @spec planner_label(String.t() | nil) :: String.t()
  def planner_label("haiku_5_5"), do: "Haiku 5.5"
  def planner_label("haiku_max"), do: "Haiku Max"
  def planner_label("opus_5_5"), do: "Opus 5.5"
  def planner_label(other) when is_binary(other) and other != "", do: other
  def planner_label(_), do: "Haiku 5.5"

  @doc """
  Formats a `%DateTime{}`, `%NaiveDateTime{}`, or ISO-8601 string uniformly as
  `YYYY-MM-DD HH:MM:SS UTC`.
  """
  @spec format_utc(DateTime.t() | NaiveDateTime.t() | String.t() | nil) :: String.t()
  def format_utc(%DateTime{} = dt) do
    dt
    |> DateTime.truncate(:second)
    |> DateTime.to_iso8601()
    |> String.replace("T", " ")
    |> String.replace("Z", " UTC")
  end

  def format_utc(%NaiveDateTime{} = ndt) do
    ndt
    |> NaiveDateTime.truncate(:second)
    |> NaiveDateTime.to_iso8601()
    |> String.replace("T", " ")
    |> Kernel.<>(" UTC")
  end

  def format_utc(str) when is_binary(str) and str != "" do
    case DateTime.from_iso8601(str) do
      {:ok, dt, _offset} -> format_utc(dt)
      _ -> str
    end
  end

  def format_utc(_), do: "—"

  @doc """
  Formats remaining countdown seconds for time-limited approval windows
  (matching the client-side `CountdownTimer` JS hook output).
  """
  @spec format_countdown(integer() | nil) :: String.t()
  def format_countdown(sec) when is_integer(sec) and sec <= 0, do: "Expired"

  def format_countdown(sec) when is_integer(sec) do
    mins = div(sec, 60)
    rem_sec = rem(sec, 60)

    if mins > 0 do
      "#{mins}m #{String.pad_leading(Integer.to_string(rem_sec), 2, "0")}s remaining"
    else
      "#{rem_sec}s remaining"
    end
  end

  def format_countdown(_), do: "Expired"

  @doc """
  Returns a human-readable English label for publish gate atoms, safety blocker
  codes, and decision status codes — never leaking raw snake_case Elixir atoms.
  """
  @spec format_blocker_atom(atom() | String.t() | nil) :: String.t()
  def format_blocker_atom(code) when is_atom(code) and not is_nil(code) do
    code |> Atom.to_string() |> format_blocker_atom()
  end

  def format_blocker_atom("read_only_mode"),
    do: "Read-only PR review mode (publishing disabled)"

  def format_blocker_atom("read_only_review_run"),
    do: "Read-only PR review mode (publishing disabled)"

  def format_blocker_atom("no_candidate_commit"),
    do: "No candidate commit produced yet"

  def format_blocker_atom("candidate_commit_mismatch"),
    do: "Candidate commit changed since review loaded"

  def format_blocker_atom("missing_valid_verification_checks"),
    do: "No passing verification checks on current candidate commit"

  def format_blocker_atom("required_verify_tasks_incomplete"),
    do: "Required verification tasks are incomplete"

  def format_blocker_atom("frozen_reproducer_not_verified_on_candidate"),
    do: "Frozen reproducer check has not passed on current candidate"

  def format_blocker_atom("verification_checks_not_valid"),
    do: "Verification checks are missing or invalidated"

  def format_blocker_atom("critical_review_required"),
    do: "Critical final review is required for current candidate commit"

  def format_blocker_atom("draft_pr_required"),
    do: "Only Draft pull requests are permitted"

  def format_blocker_atom("production_automation_reaches_prod"),
    do: "Remote push blocked: PR automation can reach production"

  def format_blocker_atom("production_reachability_uncertain"),
    do: "Remote push blocked: production reachability is unknown (local branch fallback active)"

  def format_blocker_atom("invalid_safe_branch_prefix"),
    do: "Project safe publish branch prefix is missing or invalid"

  def format_blocker_atom("invalid_target_branch"),
    do: "Target branch name is empty or contains invalid Git ref characters"

  def format_blocker_atom("unsafe_branch_prefix"),
    do: "Target branch must start with the configured safe publish prefix"

  def format_blocker_atom("invalid_production_branch_patterns"),
    do: "Project production branch patterns are invalid (fail-closed)"

  def format_blocker_atom("protected_branch_pattern"),
    do: "Target branch matches a protected production branch pattern"

  def format_blocker_atom("safety_blocked"),
    do: "Blocked by production-reachability safety policy"

  def format_blocker_atom("production_access_prohibited"),
    do: "Production access is prohibited by policy"

  def format_blocker_atom("approved_consumed"), do: "Approved and consumed"
  def format_blocker_atom("blocked_no_override"), do: "Blocked (no override permitted)"
  def format_blocker_atom("denied"), do: "Denied"
  def format_blocker_atom("expired"), do: "Expired"
  def format_blocker_atom("invalidated"), do: "Invalidated"
  def format_blocker_atom("invalidated_commit_changed"), do: "Invalidated: commit changed"
  def format_blocker_atom("invalidated_inputs_changed"), do: "Invalidated: inputs changed"
  def format_blocker_atom("invalidated_check_changed"), do: "Invalidated: check definition changed"
  def format_blocker_atom("invalidated_env_changed"), do: "Invalidated: environment changed"
  def format_blocker_atom("invalidated_superseded"), do: "Invalidated: superseded"
  def format_blocker_atom("policy_version_changed"), do: "Project policy version changed"
  def format_blocker_atom("check_definition_changed"), do: "Check definition changed"

  def format_blocker_atom(code) when is_binary(code) and code != "" do
    code
    |> String.replace("_", " ")
    |> String.trim()
    |> String.capitalize()
  end

  def format_blocker_atom(_), do: "Blocked by policy gate"

  @doc """
  Formats domain error atoms, tuples, maps, and `%Ecto.Changeset{}` structs
  into clear operator-facing English strings with zero raw Elixir `inspect/1`
  leaks.
  """
  @spec format_reason(term()) :: String.t()
  def format_reason(nil), do: "Operation could not be completed."

  def format_reason(msg) when is_binary(msg) do
    trimmed = String.trim(msg)
    if trimmed == "", do: "Operation could not be completed.", else: trimmed
  end

  def format_reason(%Ecto.Changeset{} = changeset) do
    changeset
    |> Ecto.Changeset.traverse_errors(&translate_error/1)
    |> Enum.flat_map(fn {field, msgs} ->
      label = field |> Atom.to_string() |> String.replace("_", " ")
      Enum.map(msgs, &"#{label} #{&1}")
    end)
    |> Enum.join("; ")
    |> case do
      "" -> "Validation failed."
      text -> text
    end
  end

  def format_reason(:run_not_found), do: "Run was not found."
  def format_reason(:project_not_found), do: "Project was not found."
  def format_reason(:attempt_not_found), do: "Task attempt was not found."
  def format_reason(:reservation_not_found), do: "Budget reservation was not found."

  def format_reason(:project_has_runs),
    do: "Project cannot be deleted while existing runs reference it."

  def format_reason(:active_run_already_in_progress),
    do: "An active run is already in progress. Finish, pause, or cancel it first."

  def format_reason(:request_id_conflict),
    do: "Duplicate request ID was submitted with a different payload."

  def format_reason(:policy_blocked_no_override),
    do: "Policy blocked (no override permitted)."

  def format_reason(:decision_expired),
    do: "Approval request expired before it was decided."

  def format_reason(:decision_invalidated_drift),
    do: "Approval request was invalidated because the run state or policy changed."

  def format_reason(:reconcile_uncertain_fetch_first),
    do: "Reconcile the uncertain external fetch before issuing a new request."

  def format_reason(:reconciliation_required),
    do: "Pending Opus delivery reconciliation must finish before continuing."

  def format_reason(:credit_threshold_reached),
    do: "Run reached its configured credit stop threshold."

  def format_reason(:opus_allowance_exhausted),
    do: "Opus turn allowance is exhausted; approve +1 turn or record human review."

  def format_reason(:reserved_for_final_review),
    do: "Remaining Opus turn is reserved for Critical final review."

  def format_reason(:not_paused), do: "Run is not currently paused."
  def format_reason(:already_paused), do: "Run is already paused."
  def format_reason(:run_terminal), do: "Run has already reached a terminal state."
  def format_reason(:not_a_publish_task), do: "Selected task is not a publish task."
  def format_reason(:attempt_superseded), do: "This attempt has already been superseded."
  def format_reason(:invalid_purpose), do: "Invalid budget reservation purpose."
  def format_reason(:invalid_status_transition), do: "Invalid run status transition."
  def format_reason(:invalid_patterns), do: "Invalid branch pattern configuration."
  def format_reason(:unauthorized), do: "Operator session is no longer authorized."

  def format_reason(atom) when is_atom(atom), do: format_blocker_atom(atom)

  def format_reason({:already_decided, status}),
    do: "Request was already decided (#{format_blocker_atom(status)})."

  def format_reason({:stale_plan_revision, %{current: current, expected: expected}}),
    do: "Plan revision changed (expected rev #{expected}, current rev #{current}). Refresh and retry."

  def format_reason({:stale_plan_revision, _}),
    do: "Plan revision changed while submitting. Refresh and retry."

  def format_reason({:local_branch_only, %{message: msg}}) when is_binary(msg), do: msg

  def format_reason({:local_branch_only, _}),
    do: "Remote push is blocked by project safety policy; use local branch delivery instead."

  def format_reason({:fetch_failed, inner}),
    do: "External fixture fetch failed: #{format_reason(inner)}"

  def format_reason({:local_ref_update_failed, inner}),
    do: "Could not update local Git branch ref: #{format_reason(inner)}"

  def format_reason({:invalid_reservation_transition, from, to}),
    do: "Budget reservation cannot transition from #{from} to #{to}."

  def format_reason({:git_error, detail}) when is_binary(detail),
    do: "Git operation failed: #{detail}"

  def format_reason({tag, detail}) when is_atom(tag) and is_binary(detail) do
    "#{format_blocker_atom(tag)}: #{detail}"
  end

  def format_reason({tag, detail}) when is_atom(tag) do
    "#{format_blocker_atom(tag)}: #{format_reason(detail)}"
  end

  def format_reason(%{message: msg}) when is_binary(msg) and msg != "", do: msg
  def format_reason(%{"message" => msg}) when is_binary(msg) and msg != "", do: msg

  def format_reason(_other),
    do: "Unexpected operation error (check server logs for details)."

  @doc """
  Formats an internal Elixir adapter module name cleanly for operator UI display
  without leaking raw `Elixir.Beam...` module prefixes.
  """
  @spec format_adapter_name(module() | String.t() | nil) :: String.t()
  def format_adapter_name(Beam.ACP.FakePeer), do: "FakePeer (Test Stub)"
  def format_adapter_name(Beam.ACP.KiroPort), do: "Kiro CLI (ACP Port)"
  def format_adapter_name(Beam.Sandbox.Runners.FakeRunner), do: "FakeRunner (Test Stub)"
  def format_adapter_name(Beam.Sandbox.Runners.BlockedLocal), do: "BlockedLocal (Fail-Closed)"
  def format_adapter_name(Beam.Sandbox.Runners.LinuxBwrap), do: "ExSandbox · Linux Bubblewrap"

  def format_adapter_name(mod) when is_atom(mod) and not is_nil(mod) do
    mod
    |> Atom.to_string()
    |> String.replace_prefix("Elixir.", "")
    |> String.split(".")
    |> List.last()
  end

  def format_adapter_name(name) when is_binary(name) and name != "" do
    name
    |> String.replace_prefix("Elixir.", "")
    |> String.split(".")
    |> List.last()
  end

  def format_adapter_name(_), do: "Unconfigured"

  @doc "Translates an Ecto changeset `{message, opts}` error tuple to a string."
  @spec translate_error({String.t(), keyword()}) :: String.t()
  def translate_error({msg, opts}) do
    Enum.reduce(opts, msg, fn {key, value}, acc ->
      String.replace(acc, "%{#{key}}", fn _ -> format_error_opt(value) end)
    end)
  end

  defp format_error_opt(value) when is_list(value), do: Enum.map_join(value, ", ", &to_string/1)
  defp format_error_opt(value), do: to_string(value)

  # ---------------------------------------------------------------------------
  # Topological DAG Layout Engine (Pure Elixir — Collision-Free Gutter Routing)
  # ---------------------------------------------------------------------------

  defp compute_dag_layout([], _deps, _dep_states) do
    %{nodes: [], edges: [], lanes: [], width: 320, height: 160}
  end

  defp compute_dag_layout(tasks, dependencies, dep_states) do
    task_by_id = Map.new(tasks, &{&1.id, &1})

    valid_deps =
      Enum.filter(dependencies, fn dep ->
        Map.has_key?(task_by_id, dep.task_id) and Map.has_key?(task_by_id, dep.depends_on_task_id)
      end)

    upstream_by_task =
      Enum.reduce(valid_deps, %{}, fn dep, acc ->
        Map.update(acc, dep.task_id, [dep.depends_on_task_id], &[dep.depends_on_task_id | &1])
      end)

    downstream_by_task =
      Enum.reduce(valid_deps, %{}, fn dep, acc ->
        Map.update(acc, dep.depends_on_task_id, [dep.task_id], &[dep.task_id | &1])
      end)

    depths = compute_task_depths(tasks, upstream_by_task)

    grouped_lanes =
      tasks
      |> Enum.group_by(&Map.get(depths, &1.id, 0))
      |> Enum.sort_by(&elem(&1, 0))

    {nodes, lanes, lane_bottoms, max_rows} =
      Enum.reduce(grouped_lanes, {[], [], %{}, 0}, fn {lane_idx, lane_tasks},
                                                      {nodes_acc, lanes_acc, bottoms_acc, max_r} ->
        sorted = Enum.sort_by(lane_tasks, fn t -> {t.priority, t.logical_key} end)
        col_x = @pad_x + lane_idx * (@node_w + @col_gap)
        count = length(sorted)

        lane_nodes =
          sorted
          |> Enum.with_index()
          |> Enum.map(fn {task, row_idx} ->
            %{
              task: task,
              lane: lane_idx,
              row: row_idx,
              x: col_x,
              y: @pad_y + row_idx * (@node_h + @row_gap),
              w: @node_w,
              h: @node_h,
              sr_dependency_summary:
                build_sr_dependency_summary(
                  task,
                  upstream_by_task,
                  downstream_by_task,
                  task_by_id,
                  dep_states
                )
            }
          end)

        lane_bottom = @pad_y + count * @node_h + max(0, count - 1) * @row_gap
        lane_meta = %{index: lane_idx, x: col_x, w: @node_w, count: count}

        {
          nodes_acc ++ lane_nodes,
          lanes_acc ++ [lane_meta],
          Map.put(bottoms_acc, lane_idx, lane_bottom),
          max(max_r, count)
        }
      end)

    node_by_id = Map.new(nodes, &{&1.task.id, &1})
    base_height = @pad_y + max(1, max_rows) * @node_h + max(0, max_rows - 1) * @row_gap + 28

    {edges, max_channel_y, _skip_idx} =
      Enum.reduce(valid_deps, {[], base_height, 0}, fn dep, {edges_acc, max_y, skip_idx} ->
        case {Map.get(node_by_id, dep.depends_on_task_id), Map.get(node_by_id, dep.task_id)} do
          {%{lane: l1} = src, %{lane: l2} = dst} ->
            state = Map.get(dep_states, {dep.task_id, dep.depends_on_task_id}, "waiting")
            {stroke, marker, dasharray} = edge_style(state)
            lane_span = l2 - l1

            {path, next_max_y, next_skip_idx} =
              if lane_span == 1 do
                {adjacent_bezier_path(src, dst), max_y, skip_idx}
              else
                {skip_path, channel_y} =
                  gutter_skip_path(src, dst, lane_bottoms, skip_idx)

                {skip_path, max(max_y, channel_y + 24), skip_idx + 1}
              end

            edge = %{
              path: path,
              stroke: stroke,
              marker: marker,
              dasharray: dasharray,
              state: state
            }

            {edges_acc ++ [edge], next_max_y, next_skip_idx}

          _ ->
            {edges_acc, max_y, skip_idx}
        end
      end)

    lane_count = max(1, length(lanes))
    width = @pad_x * 2 + lane_count * @node_w + max(0, lane_count - 1) * @col_gap
    height = max(base_height, max_channel_y)

    %{nodes: nodes, edges: edges, lanes: lanes, width: width, height: height}
  end

  defp adjacent_bezier_path(src, dst) do
    sx = src.x + src.w
    sy = src.y + div(src.h, 2)
    tx = dst.x
    ty = dst.y + div(dst.h, 2)
    dx = max(28, div(abs(tx - sx), 2))
    "M #{sx} #{sy} C #{sx + dx} #{sy}, #{tx - dx} #{ty}, #{tx} #{ty}"
  end

  defp gutter_skip_path(src, dst, lane_bottoms, skip_idx) do
    sx = src.x + src.w
    sy = src.y + div(src.h, 2)
    tx = dst.x
    ty = dst.y + div(dst.h, 2)
    r = 10

    # Stagger vertical exit/entry gutters inside the @col_gap corridor cleanly
    stagger = rem(skip_idx, 4) * 6
    g1_x = sx + 20 + stagger
    g2_x = tx - 20 - stagger

    inter_bottom =
      if dst.lane > src.lane + 1 do
        (src.lane + 1)..(dst.lane - 1)
        |> Enum.map(&Map.get(lane_bottoms, &1, 0))
        |> Enum.max(fn -> 0 end)
      else
        max(src.y + src.h, dst.y + dst.h)
      end

    channel_y =
      max(inter_bottom, max(src.y + src.h, dst.y + dst.h)) + 16 + skip_idx * 12

    path =
      if g2_x > g1_x + r * 2 do
        "M #{sx} #{sy} " <>
          "L #{g1_x - r} #{sy} Q #{g1_x} #{sy}, #{g1_x} #{sy + r} " <>
          "L #{g1_x} #{channel_y - r} Q #{g1_x} #{channel_y}, #{g1_x + r} #{channel_y} " <>
          "L #{g2_x - r} #{channel_y} Q #{g2_x} #{channel_y}, #{g2_x} #{channel_y - r} " <>
          "L #{g2_x} #{ty + r} Q #{g2_x} #{ty}, #{g2_x + r} #{ty} " <>
          "L #{tx} #{ty}"
      else
        # Back-edge / same-lane fallback looping beneath both cards
        g1 = sx + 18 + stagger
        g2 = max(12, tx - 18 - stagger)

        "M #{sx} #{sy} " <>
          "L #{g1 - r} #{sy} Q #{g1} #{sy}, #{g1} #{sy + r} " <>
          "L #{g1} #{channel_y - r} Q #{g1} #{channel_y}, #{g1 - r} #{channel_y} " <>
          "L #{g2 + r} #{channel_y} Q #{g2} #{channel_y}, #{g2} #{channel_y - r} " <>
          "L #{g2} #{ty + r} Q #{g2} #{ty}, #{g2 + r} #{ty} " <>
          "L #{tx} #{ty}"
      end

    {path, channel_y}
  end

  defp build_sr_dependency_summary(task, upstream_by_task, downstream_by_task, task_by_id, dep_states) do
    ups =
      upstream_by_task
      |> Map.get(task.id, [])
      |> Enum.map(fn up_id ->
        up_key =
          case Map.get(task_by_id, up_id) do
            %{logical_key: key} -> key
            _ -> up_id
          end

        state = Map.get(dep_states, {task.id, up_id}, "waiting")
        "#{up_key} (#{state})"
      end)
      |> Enum.sort()

    downs =
      downstream_by_task
      |> Map.get(task.id, [])
      |> Enum.map(fn down_id ->
        case Map.get(task_by_id, down_id) do
          %{logical_key: key} -> key
          _ -> down_id
        end
      end)
      |> Enum.sort()

    case {ups, downs} do
      {[], []} ->
        "Independent task with no upstream or downstream dependencies."

      {[], ds} ->
        "No upstream dependencies. Unblocks: #{Enum.join(ds, ", ")}."

      {us, []} ->
        "Depends on: #{Enum.join(us, ", ")}. No downstream dependents."

      {us, ds} ->
        "Depends on: #{Enum.join(us, ", ")}. Unblocks: #{Enum.join(ds, ", ")}."
    end
  end

  defp compute_task_depths(tasks, upstream_by_task) do
    Enum.reduce(tasks, %{}, fn task, memo ->
      {_d, next_memo} = resolve_depth(task.id, upstream_by_task, memo, MapSet.new())
      next_memo
    end)
  end

  defp resolve_depth(task_id, upstream_by_task, memo, visiting) do
    cond do
      Map.has_key?(memo, task_id) ->
        {Map.fetch!(memo, task_id), memo}

      MapSet.member?(visiting, task_id) ->
        {0, Map.put(memo, task_id, 0)}

      true ->
        ups = Map.get(upstream_by_task, task_id, [])

        if ups == [] do
          {0, Map.put(memo, task_id, 0)}
        else
          next_visiting = MapSet.put(visiting, task_id)

          {max_up, next_memo} =
            Enum.reduce(ups, {0, memo}, fn up_id, {best, m} ->
              {up_depth, m2} = resolve_depth(up_id, upstream_by_task, m, next_visiting)
              {max(best, up_depth + 1), m2}
            end)

          {max_up, Map.put(next_memo, task_id, max_up)}
        end
    end
  end

  defp edge_style("met"), do: {"#10b981", "url(#arrow-met)", nil}
  defp edge_style("blocked: unknown"), do: {"#f59e0b", "url(#arrow-unknown)", "5,4"}
  defp edge_style("blocked: approval"), do: {"#e11d48", "url(#arrow-approval)", "5,4"}
  defp edge_style(_), do: {"#94a3b8", "url(#arrow-waiting)", "4,3"}

  defp node_border_class("completed"), do: "border-emerald-300"
  defp node_border_class(s) when s in ["running", "claimed"], do: "border-sky-300"
  defp node_border_class(s) when s in ["awaiting_approval", "awaiting_integration"], do: "border-amber-300"
  defp node_border_class(s) when s in ["blocked", "failed"], do: "border-rose-300"
  defp node_border_class(_), do: "border-slate-200"

  defp risk_label("routine"), do: "Routine"
  defp risk_label("complex"), do: "Complex"
  defp risk_label("critical"), do: "Critical"
  defp risk_label(other), do: String.capitalize(other)

  defp normalize_string(val, _default) when is_binary(val) and val != "", do: val
  defp normalize_string(val, _default) when is_atom(val) and not is_nil(val), do: Atom.to_string(val)
  defp normalize_string(_, default), do: default
end
