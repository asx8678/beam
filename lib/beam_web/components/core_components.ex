defmodule BeamWeb.CoreComponents do
  @moduledoc """
  Core functional UI components for `:beam`.

  Zero external CDN or icon-font dependencies — self-contained HEEx components
  styled with standalone Tailwind CSS v4.
  """

  use Phoenix.Component

  alias Phoenix.LiveView.JS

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
      class={[
        "inline-flex items-center gap-1.5 rounded-full border leading-tight font-medium tracking-tight",
        @has_status? && @inner_block == [] && "px-2 py-0.5 font-mono text-[11px]",
        (not @has_status? or @inner_block != []) && "px-2.5 py-0.5 text-xs",
        @resolved_tone == :neutral && "border-slate-300 bg-slate-100 text-slate-800",
        @resolved_tone == :ok && "border-emerald-300 bg-emerald-50 text-emerald-900",
        @resolved_tone == :warn && "border-amber-300 bg-amber-50 text-amber-950",
        @resolved_tone == :danger && "border-rose-300 bg-rose-50 text-rose-950",
        @resolved_tone == :info && "border-sky-300 bg-sky-50 text-sky-900",
        @class
      ]}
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
      class={[
        "inline-flex items-center justify-center gap-2 rounded-md px-3.5 py-2 text-sm font-medium transition-[background-color,border-color,transform] duration-150 ease-out active:scale-[0.97] focus:outline-2 focus:outline-transparent focus-visible:ring-2 focus-visible:ring-offset-1 disabled:cursor-not-allowed disabled:opacity-50 disabled:active:scale-100",
        @variant == :primary &&
          "bg-slate-900 text-white hover:bg-slate-800 disabled:hover:bg-slate-900 focus-visible:ring-slate-900",
        @variant == :secondary &&
          "border border-slate-300 bg-white text-slate-800 hover:bg-slate-50 disabled:hover:bg-white focus-visible:ring-slate-500",
        @variant == :danger &&
          "bg-rose-700 text-white hover:bg-rose-800 disabled:hover:bg-rose-700 focus-visible:ring-rose-600",
        @class
      ]}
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
    <section class={[
      "rounded-xl border border-slate-200 bg-white shadow-xs",
      @class
    ]}>
      <div :if={@header != []} class="border-b border-slate-200 px-5 py-3.5">
        {render_slot(@header)}
      </div>
      <div class="p-5">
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
    <header class={["mb-6 flex flex-wrap items-start justify-between gap-4", @class]}>
      <div>
        <h1 class="text-xl font-semibold tracking-tight text-slate-950">
          {render_slot(@inner_block)}
        </h1>
        <p :if={@subtitle != []} class="mt-1 text-sm text-slate-600">
          {render_slot(@subtitle)}
        </p>
      </div>
      <div :if={@actions != []} class="flex flex-wrap items-center gap-2">
        {render_slot(@actions)}
      </div>
    </header>
    """
  end
end
