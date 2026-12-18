defmodule BeamWeb.Layouts do
  @moduledoc "Shared shell and contextual destinations for the local operator."
  use BeamWeb, :html

  embed_templates "layouts/*"

  defp destinations(assigns) do
    current = active_run_id(current_nav_run(assigns))
    review = active_run_id(review_nav_run(assigns))
    # Keep a deliberately selected historical run when switching monitor views.
    monitor_path = fn path ->
      if assigns[:active_nav] in [:overview, :agents, :activity, :usage] && assigns[:requested] &&
           assigns[:run] do
        path <> "?" <> URI.encode_query(run: assigns.run.id)
      else
        path
      end
    end

    run_label = if assigns[:active_run_summary], do: "Active run", else: "Latest run"

    [
      {:workspace, "Workspace",
       [
         current && {:current_run, run_label, ~p"/runs/#{current}", :play},
         {:permissions, "Approvals", ~p"/permissions", :permissions},
         review && {:review, "Review", ~p"/runs/#{review}/review", :review},
         {:history, "History", ~p"/history", :history},
         {:setup, "Projects", ~p"/setup", :setup}
       ]
       |> Enum.reject(&is_nil/1)},
      {:monitor, "Monitor",
       [
         {:overview, "Overview", monitor_path.(~p"/overview"), :overview},
         {:agents, "Agents", monitor_path.(~p"/agents"), :agents},
         {:activity, "Activity", monitor_path.(~p"/activity"), :activity},
         {:usage, "Usage & credits", monitor_path.(~p"/usage"), :usage}
       ]},
      {:preferences, "Preferences", [{:settings, "Settings", ~p"/settings", :settings}]}
    ]
  end

  defp breadcrumb(groups, active) do
    for {_, group, links} <- groups, {key, label, _, icon} <- links, key == active do
      {group, if(active == :current_run, do: "Run", else: label), icon}
    end
    |> List.first({"Workspace", "New run", :compose})
  end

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
end
