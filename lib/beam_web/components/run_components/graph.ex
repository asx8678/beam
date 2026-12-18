defmodule BeamWeb.RunComponents.Graph do
  @moduledoc false
  alias BeamWeb.RunComponents.Layout

  use Phoenix.Component
  use BeamWeb, :verified_routes

  import BeamWeb.RunComponents.Badges, only: [status_badge: 1]
  import BeamWeb.RunComponents.Layout, only: [node_border_class: 1]

  def dag_graph(assigns) do
    layout =
      Layout.compute_dag_layout(
        assigns.tasks,
        assigns.dependencies,
        assigns.dep_states
      )

    assigns = assign(assigns, :layout, layout)

    ~H"""
    <div id="run-dag-graph" class="rounded-xl border border-slate-200 bg-white shadow-xs">
      <div class="flex flex-wrap items-center justify-between gap-2 border-b border-slate-200 px-4 py-3">
        <div>
          <h3 class="text-sm font-semibold text-slate-950">Dependencies</h3>
          <p class="text-xs text-slate-600">Select a task for details. Drag the canvas to pan.</p>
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
              <line
                x1="1"
                y1="5"
                x2="17"
                y2="5"
                stroke="#94a3b8"
                stroke-width="2"
                stroke-dasharray="4,3"
              />
              <path d="M16,2 L23,5 L16,8 z" fill="#94a3b8" />
            </svg>
            waiting
          </span>
          <span class="inline-flex items-center gap-1.5">
            <svg width="24" height="10" viewBox="0 0 24 10" aria-hidden="true">
              <line
                x1="1"
                y1="5"
                x2="17"
                y2="5"
                stroke="#f59e0b"
                stroke-width="2"
                stroke-dasharray="5,4"
              />
              <path d="M16,2 L23,5 L16,8 z" fill="#f59e0b" />
            </svg>
            blocked: unknown
          </span>
          <span class="inline-flex items-center gap-1.5">
            <svg width="24" height="10" viewBox="0 0 24 10" aria-hidden="true">
              <line
                x1="1"
                y1="5"
                x2="17"
                y2="5"
                stroke="#e11d48"
                stroke-width="2"
                stroke-dasharray="5,4"
              />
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
        <div id="graph-viewport" phx-hook="WorkflowCanvas">
          <div class="graph-tools" role="group" aria-label="Graph zoom">
            <button type="button" data-zoom="-0.2" aria-label="Zoom out">−</button>
            <button type="button" data-zoom="reset" aria-label="Reset zoom">100%</button>
            <button type="button" data-zoom="0.2" aria-label="Zoom in">+</button>
            <button type="button" data-zoom="fit">Fit</button>
          </div>
          <div class="dag-canvas p-3" role="region" tabindex="0" aria-label="Task graph">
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
                  <marker
                    id="arrow-met"
                    markerWidth="8"
                    markerHeight="8"
                    refX="7"
                    refY="4"
                    orient="auto"
                  >
                    <path d="M0,1 L7,4 L0,7 z" fill="#10b981" />
                  </marker>
                  <marker
                    id="arrow-waiting"
                    markerWidth="8"
                    markerHeight="8"
                    refX="7"
                    refY="4"
                    orient="auto"
                  >
                    <path d="M0,1 L7,4 L0,7 z" fill="#94a3b8" />
                  </marker>
                  <marker
                    id="arrow-unknown"
                    markerWidth="8"
                    markerHeight="8"
                    refX="7"
                    refY="4"
                    orient="auto"
                  >
                    <path d="M0,1 L7,4 L0,7 z" fill="#f59e0b" />
                  </marker>
                  <marker
                    id="arrow-approval"
                    markerWidth="8"
                    markerHeight="8"
                    refX="7"
                    refY="4"
                    orient="auto"
                  >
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
        </div>
      <% end %>
    </div>
    """
  end
end
