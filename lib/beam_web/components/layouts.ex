defmodule BeamWeb.Layouts do
  @moduledoc """
  Root and application layouts for `:beam`, providing the persistent top
  navigation bar (`Setup`, `New Run`, `Current Run` with active/latest status pill,
  `Test Permissions` with live pending count badge, `Review`, `History`,
  `127.0.0.1` loopback lock indicator, and Sign Out).
  """

  use BeamWeb, :html

  embed_templates "layouts/*"

  @doc false
  def active_run_id(%{id: id}) when is_binary(id) and id != "", do: id
  def active_run_id(%{"id" => id}) when is_binary(id) and id != "", do: id
  def active_run_id(_), do: nil

  @doc false
  def active_run_status(%{status: status}) when is_binary(status) and status != "", do: status
  def active_run_status(%{"status" => status}) when is_binary(status) and status != "", do: status
  def active_run_status(_), do: "idle"

  @doc false
  def current_nav_run(assigns) do
    assigns[:active_run_summary] || assigns[:nav_run_summary]
  end

  @doc false
  def review_nav_run(assigns) do
    assigns[:viewed_run_summary] || assigns[:nav_run_summary] || assigns[:active_run_summary]
  end

  @doc false
  def nav_link_classes(active?) do
    [
      "inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-md px-2.5 py-1.5 font-medium transition-colors duration-150 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900",
      active? && "bg-slate-950 text-white",
      not active? && "text-slate-700 hover:bg-slate-100 hover:text-slate-950"
    ]
  end

  @doc false
  def nav_status_pill_class(status) do
    case status do
      s when s in ["running", "planning", "initializing"] ->
        "bg-sky-100 text-sky-900 border-sky-200"

      s when s in ["paused", "awaiting_review"] ->
        "bg-amber-100 text-amber-950 border-amber-200"

      s when s in ["blocked", "failed"] ->
        "bg-rose-100 text-rose-950 border-rose-200"

      "completed" ->
        "bg-emerald-100 text-emerald-950 border-emerald-200"

      _ ->
        "bg-slate-100 text-slate-700 border-slate-300"
    end
  end
end
