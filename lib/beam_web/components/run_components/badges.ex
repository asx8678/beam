defmodule BeamWeb.RunComponents.Badges do
  @moduledoc false
  alias BeamWeb.RunComponents.Formatting
  alias BeamWeb.CoreComponents
  use Phoenix.Component
  use BeamWeb, :verified_routes

  def sha_badge(assigns) do
    short = Formatting.short_sha(assigns.sha)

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
        class="copy-sha"
      >
        <CoreComponents.icon name={:copy} />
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
      <span
        :if={@label}
        class="mr-1 font-sans text-[10px] font-semibold uppercase tracking-wide text-slate-700"
      >
        {@label}
      </span>
      —
    </span>
    """
  end

  # ---------------------------------------------------------------------------
  # Risk Category Badge
  # ---------------------------------------------------------------------------

  def risk_badge(assigns) do
    normalized = normalize_string(assigns.risk, "routine")
    assigns = assign(assigns, :normalized, normalized)

    ~H"""
    <span
      class={["risk-tag", @class]}
      title={@reason}
      data-risk-category={@normalized}
    >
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

  def status_badge(assigns) do
    CoreComponents.status_badge(assigns)
  end

  # ---------------------------------------------------------------------------
  # Pinned Blocker & Next-Action Banner
  # ---------------------------------------------------------------------------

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
              Needs attention ({length(@blockers)})
            </h2>
          </div>
        </div>

        <.link
          :if={@has_permission_blockers? && length(@blockers) > 1}
          navigate={~p"/runs/#{@run_id}/permissions"}
          class="text-link"
        >All approvals &rarr;</.link>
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

  defp risk_label("routine"), do: "Routine"

  defp risk_label("complex"), do: "Complex"

  defp risk_label("critical"), do: "Critical"

  defp risk_label(other), do: String.capitalize(other)

  defp normalize_string(val, _default) when is_binary(val) and val != "", do: val

  defp normalize_string(val, _default) when is_atom(val) and not is_nil(val),
    do: Atom.to_string(val)

  defp normalize_string(_, default), do: default
end
