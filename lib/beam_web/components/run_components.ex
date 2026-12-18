defmodule BeamWeb.RunComponents do
  @moduledoc """
  Reusable pure Phoenix function components and canonical formatting helpers
  for run telemetry, copyable commit SHA badges, risk/status pills, pinned
  blocker banners, and accessible topological DAG lane graphs (`?view=graph`).
  """
  use Phoenix.Component
  use BeamWeb, :verified_routes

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
  def sha_badge(assigns), do: BeamWeb.RunComponents.Badges.sha_badge(assigns)

  @doc """
  Renders a semantic risk tier pill (`routine`, `complex`, `critical`) with
  optional reclassification marker and rule reason tooltip.
  """
  attr :risk, :string, required: true
  attr :reason, :string, default: nil
  attr :reclassified, :boolean, default: false
  attr :class, :string, default: ""
  def risk_badge(assigns), do: BeamWeb.RunComponents.Badges.risk_badge(assigns)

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
  def status_badge(assigns), do: BeamWeb.RunComponents.Badges.status_badge(assigns)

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
  def blocker_banner(assigns), do: BeamWeb.RunComponents.Badges.blocker_banner(assigns)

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
  def dag_graph(assigns), do: BeamWeb.RunComponents.Graph.dag_graph(assigns)

  @doc "Returns the 7-character short display prefix for a commit SHA or digest."
  @spec short_sha(String.t() | nil) :: String.t()
  defdelegate short_sha(sha), to: BeamWeb.RunComponents.Formatting

  @doc "Returns the 8-character short display prefix for a UUID."
  @spec short_id(String.t() | nil) :: String.t()
  defdelegate short_id(id), to: BeamWeb.RunComponents.Formatting

  @doc """
  Formats integer micro-credits (`1_000_000 = 1.0` credit) consistently to 4
  decimal places without float drift, preserving negative signs on sub-1.0
  balances (e.g., `-500_000 -> "-0.5000 cr"`).
  """
  @spec format_credits(integer() | nil) :: String.t()
  defdelegate format_credits(micros), to: BeamWeb.RunComponents.Formatting

  @doc "Formats basis points (e.g., `9000` -> `\"90%\"`, `9250` -> `\"92.5%\"`)."
  @spec format_bps_pct(integer() | nil) :: String.t()
  defdelegate format_bps_pct(bps), to: BeamWeb.RunComponents.Formatting

  @doc "Returns the operator-facing planner label."
  @spec planner_label(String.t() | nil) :: String.t()
  defdelegate planner_label(model), to: BeamWeb.RunComponents.Formatting

  @doc """
  Formats a `%DateTime{}`, `%NaiveDateTime{}`, or ISO-8601 string uniformly as
  `YYYY-MM-DD HH:MM:SS UTC`.
  """
  @spec format_utc(DateTime.t() | NaiveDateTime.t() | String.t() | nil) :: String.t()
  defdelegate format_utc(dt), to: BeamWeb.RunComponents.Formatting

  @doc """
  Formats remaining countdown seconds for time-limited approval windows
  (matching the client-side `CountdownTimer` JS hook output).
  """
  @spec format_countdown(integer() | nil) :: String.t()
  defdelegate format_countdown(sec), to: BeamWeb.RunComponents.Formatting

  @doc """
  Returns a human-readable English label for publish gate atoms, safety blocker
  codes, and decision status codes — never leaking raw snake_case Elixir atoms.
  """
  @spec format_blocker_atom(atom() | String.t() | nil) :: String.t()
  defdelegate format_blocker_atom(code), to: BeamWeb.RunComponents.Formatting

  @doc """
  Formats domain error atoms, tuples, maps, and `%Ecto.Changeset{}` structs
  into clear operator-facing English strings with zero raw Elixir `inspect/1`
  leaks.
  """
  @spec format_reason(term()) :: String.t()
  defdelegate format_reason(reason), to: BeamWeb.RunComponents.Formatting

  @doc """
  Formats an internal Elixir adapter module name cleanly for operator UI display
  without leaking raw `Elixir.Beam...` module prefixes.
  """
  @spec format_adapter_name(module() | String.t() | nil) :: String.t()
  defdelegate format_adapter_name(adapter), to: BeamWeb.RunComponents.Formatting

  @doc "Translates an Ecto changeset `{message, opts}` error tuple to a string."
  @spec translate_error({String.t(), keyword()}) :: String.t()
  defdelegate translate_error(error), to: BeamWeb.RunComponents.Formatting
end
