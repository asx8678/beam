defmodule BeamWeb.CoreComponents do
  @moduledoc """
  Core functional UI components for `:beam`.

  Zero external CDN or icon-font dependencies — self-contained HEEx components
  styled with standalone Tailwind CSS v4.
  """

  use Phoenix.Component

  alias Phoenix.LiveView.JS

  @paths %{
    compose:
      "M14 5H5a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-9M17.5 3.5a2.12 2.12 0 0 1 3 3L12 15l-4 1 1-4z",
    panel: "M5 4h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V6q0-2 2-2ZM9 4v16",
    search: "M17 10.5a6.5 6.5 0 1 1-13 0 6.5 6.5 0 1 1 13 0ZM15 15l5.5 5.5",
    sun:
      "M16 12a4 4 0 1 1-8 0 4 4 0 1 1 8 0ZM12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5",
    moon: "M20.6 13.9A9 9 0 0 1 10 3.4 9 9 0 1 0 20.6 13.9Z",
    menu: "M3 6h18M3 12h18M3 18h18",
    exit: "M10 4H4v16h6m5-13 5 5-5 5m5-5H9",
    play: "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0ZM10 8.5v7l5.5-3.5z",
    permissions: "M12 2 3.5 6v5c0 5.5 4 8.5 8.5 11 4.5-2.5 8.5-5.5 8.5-11V6zM8 12l3 3 5-6",
    review: "M14 3H5v18h14V8zm0 0v5h5M8 14l3 3 5-5",
    history: "M3 4v6h6M3.5 10A9 9 0 1 1 5 18m7-11v5l3 2",
    overview: "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
    agents:
      "M8 11a3.5 3.5 0 1 0 0-7 3.5 3.5 0 1 0 0 7ZM2 20v-1a5 5 0 0 1 5-5h2a5 5 0 0 1 5 5v1M15 4a3.5 3.5 0 0 1 0 7m2 3a5 5 0 0 1 5 5v1",
    activity: "M2 12h5l3-9 4 18 3-9h5",
    usage: "M4 19v-6m5 6V5m5 14V9m5 10V3",
    setup: "M3 5h7l2 3h9v11H3zM3 11h18",
    settings:
      "M10 3h4l.7 2.3 1.7 1L19 6l2 3.5-1.8 1.8v1.9L21 15l-2 3.4-2.5-.5-1.8 1L14 21h-4l-.7-2.1-1.8-1-2.5.5L3 15l1.8-1.8v-1.9L3 9.5 5 6l2.6.3 1.7-1zM15 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0Z",
    next: "m9 6 6 6-6 6",
    down: "m6 9 6 6 6-6",
    arrow: "M4 12h16m-7-7 7 7-7 7",
    plus: "M5 12h14M12 5v14",
    copy: "M9 9h11v12H9zM15 5V3H4v12h1",
    branch:
      "M6 3v12m0 0c0-6 12 0 12-7M9 18a3 3 0 1 1-6 0 3 3 0 1 1 6 0ZM21 5a3 3 0 1 1-6 0 3 3 0 1 1 6 0Z",
    pull:
      "M5 8v8m3 3a3 3 0 1 1-6 0 3 3 0 1 1 6 0ZM8 5a3 3 0 1 1-6 0 3 3 0 1 1 6 0ZM21 19a3 3 0 1 1-6 0 3 3 0 1 1 6 0ZM18 16V9q0-4-4-4h-2m3-3-3 3 3 3",
    limits: "M3 7h5m4 0h9M3 17h9m4 0h5M8 4h4v6H8zM12 14h4v6h-4z",
    sources: "m2 7 10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
    list: "M4 6h.5M4 12h.5M4 18h.5M9 6h12M9 12h12M9 18h12",
    graph: "M3 3h6v6H3zM15 15h6v6h-6zM6 9v5a4 4 0 0 0 4 4h5M15 3h6v6h-6zM9 6h6",
    terminal: "m4 6 6 6-6 6m9 0h7",
    check: "m5 12 4 4L19 6",
    lock: "M5 10h14v11H5zM8 10V7a4 4 0 1 1 8 0v3m-4 5v2"
  }

  attr :name, :atom, values: Map.keys(@paths), required: true
  attr :class, :string, default: nil

  def icon(assigns) do
    assigns = assign(assigns, :path, Map.fetch!(@paths, assigns.name))

    ~H"""
    <svg
      class={["glyph", @class]}
      aria-hidden="true"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      stroke-width="1.7"
      stroke-linecap="round"
      stroke-linejoin="round"
    >
      <path d={@path} />
    </svg>
    """
  end

  def beam_mark(assigns) do
    ~H"""
    <svg aria-hidden="true" class="beam-mark" viewBox="0 0 32 32" fill="currentColor">
      <path d="M2 26 13 4h7L9 26z" opacity=".55" />
      <path d="M11 26 22 4h7L18 26z" />
      <path d="m20 26 6-12h6l-6 12z" opacity=".8" />
    </svg>
    """
  end

  @doc """
  Renders flash notices.

  Uses `role="status" aria-live="polite"` for `:info` and
  `role="alert" aria-live="assertive"` for `:error`. Dismissal is bound
  strictly to the Dismiss `<button>` (never the outer `<div>`) so operators
  can highlight and copy SHAs or error details without accidentally dismissing
  the notice.
  """
  attr :id, :string, doc: "the optional id of flash container"
  attr :flash, :map, default: %{}, doc: "the map of flash messages to display"
  attr :kind, :atom, values: [:info, :error], doc: "used for styling and flash lookup"
  attr :dismissible, :boolean, default: true, doc: "whether to render a Dismiss button"
  attr :class, :string, default: ""
  attr :rest, :global

  slot :inner_block

  def flash(assigns) do
    assigns = assign_new(assigns, :id, fn -> "flash-#{assigns.kind}" end)

    ~H"""
    <div
      :if={msg = render_slot(@inner_block) || Phoenix.Flash.get(@flash, @kind)}
      id={@id}
      data-flash-banner={@id}
      role={if @kind == :error, do: "alert", else: "status"}
      aria-live={if @kind == :error, do: "assertive", else: "polite"}
      class={[
        "flex items-start justify-between gap-3 rounded-lg border px-4 py-3 text-sm shadow-sm",
        @kind == :info && "border-emerald-300 bg-emerald-50 text-emerald-950",
        @kind == :error && "border-rose-300 bg-rose-50 text-rose-950",
        @class
      ]}
      {@rest}
    >
      <div class="flex min-w-0 items-start gap-2.5">
        <span
          class={[
            "mt-1.5 inline-block h-2 w-2 shrink-0 rounded-full",
            @kind == :info && "bg-emerald-600",
            @kind == :error && "bg-rose-600"
          ]}
          aria-hidden="true"
        />
        <p class="min-w-0 break-words leading-relaxed">{msg}</p>
      </div>
      <button
        :if={@dismissible}
        type="button"
        phx-click={
          JS.push("lv:clear-flash", value: %{key: @kind})
          |> JS.set_attribute({"hidden", ""}, to: "##{@id}")
          |> JS.hide(to: "##{@id}")
        }
        data-static-flash-dismiss={@id}
        class="shrink-0 rounded px-1.5 py-0.5 text-xs font-medium opacity-80 transition-[opacity,background-color] duration-150 hover:bg-black/5 hover:opacity-100 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
        aria-label="Dismiss notification"
      >
        Dismiss
      </button>
    </div>
    """
  end

  @doc """
  Renders info/error flash messages plus Phoenix LiveView disconnect/recovery
  banners (`#client-error` and `#server-error`). Collapses margin cleanly when
  no banners are visible.
  """
  attr :flash, :map, required: true
  attr :id, :string, default: "flash-group"

  def flash_group(assigns) do
    ~H"""
    <div id={@id} class="space-y-2 empty:hidden has-[>:not([hidden])]:mb-6">
      <.flash kind={:info} flash={@flash} />
      <.flash kind={:error} flash={@flash} />

      <.flash
        id="client-error"
        kind={:error}
        dismissible={false}
        phx-disconnected={
          JS.remove_attribute("hidden", to: ".phx-client-error #client-error")
          |> JS.show(to: ".phx-client-error #client-error", display: "flex")
        }
        phx-connected={
          JS.set_attribute({"hidden", ""}, to: "#client-error")
          |> JS.hide(to: "#client-error")
        }
        hidden
      >
        Connection to local Beam server interrupted — attempting to reconnect…
      </.flash>

      <.flash
        id="server-error"
        kind={:error}
        dismissible={false}
        phx-disconnected={
          JS.remove_attribute("hidden", to: ".phx-server-error #server-error")
          |> JS.show(to: ".phx-server-error #server-error", display: "flex")
        }
        phx-connected={
          JS.set_attribute({"hidden", ""}, to: "#server-error")
          |> JS.hide(to: "#server-error")
        }
        hidden
      >
        Server connection reset — attempting to restore live updates…
      </.flash>
    </div>
    """
  end

  @doc """
  Unified semantic status badge supporting both explicit `tone:` (with slot
  content) and domain `status:` auto-mapping (with optional `kind:` and `label:`).
  """
  attr :tone, :atom,
    default: nil,
    values: [nil, :neutral, :ok, :warn, :danger, :info]

  attr :status, :string, default: nil
  attr :kind, :atom, default: :generic
  attr :label, :string, default: nil
  attr :class, :string, default: ""
  slot :inner_block

  def status_badge(assigns) do
    has_status? = is_binary(assigns.status) and assigns.status != ""
    norm_status = if has_status?, do: normalize_status(assigns.status), else: nil

    resolved_tone =
      cond do
        not is_nil(assigns.tone) -> assigns.tone
        has_status? -> tone_for_status(norm_status)
        true -> :neutral
      end

    assigns =
      assigns
      |> assign(:has_status?, has_status?)
      |> assign(:resolved_tone, resolved_tone)
      |> assign(:resolved_text, assigns.label || norm_status || "")

    ~H"""
    <span
      class={["status-tag", @class]}
      data-tone={@resolved_tone}
      data-status-kind={@has_status? && @kind}
      data-status-value={@has_status? && @status}
    >
      <%= if @inner_block != [] do %>
        {render_slot(@inner_block)}
      <% else %>
        {@resolved_text}
      <% end %>
    </span>
    """
  end

  @doc """
  Maps canonical domain status strings to semantic badge tones.
  """
  @spec tone_for_status(String.t() | atom() | nil) :: :ok | :info | :warn | :danger | :neutral
  def tone_for_status(status) when is_atom(status) and not is_nil(status) do
    status |> Atom.to_string() |> tone_for_status()
  end

  def tone_for_status(s)
      when s in [
             "completed",
             "completed_valid",
             "accepted_confirmed",
             "confirmed",
             "exited_ok",
             "valid",
             "applicable",
             "met",
             "approved_consumed",
             "succeeded",
             "reconciled_clean",
             "healthy",
             "ok"
           ],
      do: :ok

  def tone_for_status(s)
      when s in [
             "running",
             "planning",
             "initializing",
             "starting",
             "in_progress",
             "claimed",
             "ready",
             "read_only",
             "fake_peer",
             "fake_runner",
             "verification_slot_reserved"
           ],
      do: :info

  def tone_for_status(s)
      when s in [
             "paused",
             "awaiting_review",
             "awaiting_approval",
             "awaiting_integration",
             "accepted_unknown",
             "completed_unknown",
             "unknown",
             "unverified",
             "disputed",
             "stale_age",
             "waiting",
             "blocked: unknown",
             "throttled",
             "memory_capped",
             "pending",
             "needs_reconciliation",
             "uncertain_reconciling",
             "expired",
             "not_installed",
             "degraded",
             "complex"
           ],
      do: :warn

  def tone_for_status(s)
      when s in [
             "blocked",
             "failed",
             "exited_error",
             "timed_out",
             "crashed",
             "reconciled_orphan",
             "blocked: approval",
             "blocked_no_override",
             "denied",
             "invalidated",
             "invalidated_commit_changed",
             "invalidated_inputs_changed",
             "invalidated_check_changed",
             "invalidated_env_changed",
             "invalidated_superseded",
             "critical",
             "critical_paused",
             "blocked_fail_closed",
             "error"
           ],
      do: :danger

  def tone_for_status(_), do: :neutral

  defp normalize_status(val) when is_binary(val), do: val
  defp normalize_status(val) when is_atom(val), do: Atom.to_string(val)
  defp normalize_status(_), do: "unknown"

  @doc """
  Renders a primary/secondary/danger action button with tactile press feedback,
  forced-colors-safe focus ring, explicit disabled styling, and clean
  `phx-disable-with` / `data-confirm` passthrough.
  """
  attr :type, :string, default: "button"
  attr :variant, :atom, default: :primary, values: [:primary, :secondary, :danger]
  attr :class, :string, default: ""
  attr :rest, :global, include: ~w(disabled form name value)
  slot :inner_block, required: true

  def button(assigns) do
    ~H"""
    <button
      type={@type}
      class={["btn", "btn-#{@variant}", @class]}
      {@rest}
    >
      {render_slot(@inner_block)}
    </button>
    """
  end

  @doc """
  Renders a structured surface card.
  """
  attr :class, :string, default: ""
  slot :header
  slot :inner_block, required: true

  def card(assigns) do
    ~H"""
    <section class={["panel", @class]}>
      <div :if={@header != []} class="panel-header">
        {render_slot(@header)}
      </div>
      <div class="panel-body">
        {render_slot(@inner_block)}
      </div>
    </section>
    """
  end

  @doc """
  Renders a page heading block.
  """
  attr :class, :string, default: ""
  slot :inner_block, required: true
  slot :subtitle
  slot :actions

  def page_header(assigns) do
    ~H"""
    <header class={["page-heading", @class]}>
      <div>
        <h1>{render_slot(@inner_block)}</h1>
        <div :if={@subtitle != []} class="page-description">
          {render_slot(@subtitle)}
        </div>
      </div>
      <div :if={@actions != []} class="page-actions">
        {render_slot(@actions)}
      </div>
    </header>
    """
  end
end
