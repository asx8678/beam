defmodule BeamWeb.NewRunLive.Launch do
  @moduledoc false
  alias BeamWeb.NewRunLive.Input
  alias Beam.Preflight
  alias Beam.Runs
  alias Beam.Git.Mirror
  alias Beam.Routing.RiskEngine
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  alias BeamWeb.Auth, as: WebAuth
  alias BeamWeb.NavHooks
  @default_time_limit_sec 3_600
  @default_credit_limit_micros 10_000_000
  @default_stop_threshold_bps 9_000
  use BeamWeb, :html
  import Phoenix.LiveView

  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Beam.PubSub, Preflight.topic())
    end

    projects = BeamWeb.NewRunLive.Form.safe_list_projects()

    preflight =
      if connected?(socket) do
        Preflight.run(broadcast: false, probe_acp: false)
      else
        BeamWeb.NewRunLive.Form.placeholder_preflight()
      end

    initial_form_data = %{
      "goal" => "",
      "pr_url" => "",
      "pr_ref" => "",
      "base_ref" => "",
      "mode" => "goal",
      "project_id" => "",
      "time_limit_sec" => Integer.to_string(@default_time_limit_sec),
      "credit_limit" => Input.format_micros_as_credits(@default_credit_limit_micros),
      "credit_limit_micros" => Integer.to_string(@default_credit_limit_micros),
      "credit_stop_threshold_pct" => Input.format_bps_as_pct(@default_stop_threshold_bps),
      "credit_stop_threshold_bps" => Integer.to_string(@default_stop_threshold_bps),
      "effort_fallback_policy" => "block_and_ask",
      "companion_repos" => [],
      "include_snapshot" => "false",
      "snapshot_name" => "",
      "snapshot_ref" => "",
      "enabled_connectors" => []
    }

    socket =
      socket
      |> assign(:page_title, "New Run")
      |> assign(:active_nav, :new_run)
      |> assign(:projects, projects)
      |> assign(:preflight, preflight)
      |> assign(:creation_request_id, Validations.uuid7())
      |> assign(:form_data, initial_form_data)
      |> assign(:suggestion, :none)
      |> assign(:project_confirmed?, false)
      |> assign(:mode_locked_by_user?, false)
      |> assign(:mode_auto_switched_notice, nil)
      |> assign(:auto_extracted_pr_url, nil)
      |> assign(:launch_error, nil)
      |> assign(:active_run_conflict, nil)
      |> assign(:preview_commit_key, nil)
      |> assign(:preview_commits, nil)
      |> recompute_preview()

    {:ok, socket}
  end

  def handle_params(params, _uri, socket) do
    case Map.get(params, "project_id") do
      project_id when is_binary(project_id) and project_id != "" ->
        case Enum.find(socket.assigns.projects, &(&1.id == project_id)) do
          %Project{} = project ->
            updated =
              socket.assigns.form_data
              |> Map.put("project_id", project.id)
              |> Map.put("base_ref", project.default_branch || "main")
              |> Map.put(
                "effort_fallback_policy",
                project.effort_fallback_policy || "block_and_ask"
              )

            {:noreply,
             socket
             |> assign(:form_data, updated)
             |> assign(:project_confirmed?, true)
             |> recompute_preview()}

          nil ->
            {:noreply, socket}
        end

      _ ->
        {:noreply, socket}
    end
  end

  # ---------------------------------------------------------------------------
  # Form & Launch Events
  # ---------------------------------------------------------------------------

  def handle_event("update_form", %{"run" => incoming} = params, socket) do
    prev = socket.assigns.form_data
    target = Map.get(params, "_target")

    {merged, mode_locked?, auto_notice, auto_pr_url} =
      BeamWeb.NewRunLive.Form.normalize_form_data(
        prev,
        incoming,
        socket.assigns.projects,
        socket.assigns.mode_locked_by_user?,
        socket.assigns.mode_auto_switched_notice,
        socket.assigns.auto_extracted_pr_url,
        target
      )

    confirmed? =
      cond do
        merged["project_id"] != "" and merged["project_id"] != prev["project_id"] -> true
        merged["project_id"] == "" -> false
        true -> socket.assigns.project_confirmed?
      end

    suggestion = BeamWeb.NewRunLive.Form.compute_suggestion(merged, socket.assigns.projects)

    {:noreply,
     socket
     |> assign(:form_data, merged)
     |> assign(:project_confirmed?, confirmed?)
     |> assign(:mode_locked_by_user?, mode_locked?)
     |> assign(:mode_auto_switched_notice, auto_notice)
     |> assign(:auto_extracted_pr_url, auto_pr_url)
     |> assign(:suggestion, suggestion)
     |> assign(:launch_error, nil)
     |> recompute_preview()}
  end

  def handle_event("confirm_suggested_project", _params, socket) do
    case socket.assigns.suggestion do
      {:ok, %{project: %Project{} = project}} ->
        updated =
          socket.assigns.form_data
          |> Map.put("project_id", project.id)
          |> Map.put("base_ref", project.default_branch || "main")
          |> Map.put("effort_fallback_policy", project.effort_fallback_policy || "block_and_ask")
          |> Map.put("companion_repos", [])
          |> Map.put("enabled_connectors", [])

        {:noreply,
         socket
         |> assign(:form_data, updated)
         |> assign(:project_confirmed?, true)
         |> assign(:launch_error, nil)
         |> recompute_preview()}

      _ ->
        {:noreply, socket}
    end
  end

  def handle_event("launch_run", %{"run" => incoming}, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      {form_data, mode_locked?, auto_notice, auto_pr_url} =
        BeamWeb.NewRunLive.Form.normalize_form_data(
          socket.assigns.form_data,
          incoming,
          socket.assigns.projects,
          socket.assigns.mode_locked_by_user?,
          socket.assigns.mode_auto_switched_notice,
          socket.assigns.auto_extracted_pr_url,
          nil
        )

      project_id = String.trim(form_data["project_id"] || "")
      project = Enum.find(socket.assigns.projects, &(&1.id == project_id))

      mode = if form_data["mode"] in Run.modes(), do: form_data["mode"], else: "goal"
      raw_goal = String.trim(form_data["goal"] || "")

      pr_url =
        Input.blank_to_nil(form_data["pr_url"]) ||
          Input.extract_pr_url(raw_goal)

      pr_ref = Input.blank_to_nil(form_data["pr_ref"])

      effective_goal =
        cond do
          raw_goal != "" -> raw_goal
          mode == "pr_review" and is_binary(pr_url) -> "Review pull request #{pr_url}"
          true -> ""
        end

      socket =
        socket
        |> assign(:form_data, Map.put(form_data, "pr_url", pr_url || ""))
        |> assign(:mode_locked_by_user?, mode_locked?)
        |> assign(:mode_auto_switched_notice, auto_notice)
        |> assign(:auto_extracted_pr_url, auto_pr_url)

      limits = BeamWeb.RunLimits.parse(incoming, form_data)

      cond do
        is_nil(project) ->
          {:noreply,
           socket
           |> assign(
             :launch_error,
             "Select or confirm a registered project before launching a run."
           )
           |> recompute_preview()}

        effective_goal == "" ->
          {:noreply,
           socket
           |> assign(:launch_error, "Enter a goal description or PR link before launching a run.")
           |> recompute_preview()}

        mode == "pr_review" and is_nil(pr_ref) ->
          {:noreply,
           socket
           |> assign(
             :launch_error,
             "Enter a PR Head Ref / Branch before launching a Read-only PR Review run."
           )
           |> recompute_preview()}

        form_data["enabled_connectors"] != [] and
            Beam.Connectors.Source.adapter() == Beam.UnconfiguredProvider ->
          {:noreply,
           assign(socket, :launch_error, "Remote reads are unavailable. Use a snapshot instead.")}

        limits == :error ->
          {:noreply,
           assign(
             socket,
             :launch_error,
             "Enter a non-negative credit limit and a stop threshold between 10% and 100%."
           )}

        true ->
          creation_request_id =
            Input.blank_to_nil(incoming["creation_request_id"]) ||
              socket.assigns.creation_request_id

          data_sources = BeamWeb.NewRunLive.Form.build_data_sources(project, form_data)

          base_ref =
            Input.blank_to_nil(form_data["base_ref"]) || project.default_branch ||
              "main"

          {:ok, credit_limit_micros, stop_threshold_bps} = limits

          launch_params =
            %{
              project_id: project.id,
              mode: mode,
              goal: effective_goal,
              pr_url: pr_url,
              pr_ref: pr_ref,
              base_ref: base_ref,
              read_only_mode: mode == "pr_review",
              data_sources: data_sources,
              time_limit_sec:
                Input.parse_pos_int(
                  form_data["time_limit_sec"],
                  @default_time_limit_sec
                ),
              credit_limit_micros: credit_limit_micros,
              credit_stop_threshold_bps: stop_threshold_bps,
              effort_fallback_policy:
                form_data["effort_fallback_policy"] || project.effort_fallback_policy ||
                  "block_and_ask",
              creation_request_id: creation_request_id,
              environment_digest: socket.assigns.preflight.environment_digest
            }

          case Runs.create_and_start_run(launch_params, socket.assigns.current_operator) do
            {:ok, %Run{} = run} ->
              {:noreply, push_navigate(socket, to: ~p"/runs/#{run.id}")}

            {:error, :active_run_already_in_progress} ->
              socket = NavHooks.refresh_nav_assigns(socket)

              {:noreply,
               socket
               |> assign(:active_run_conflict, socket.assigns.active_run_summary)
               |> assign(
                 :launch_error,
                 "Another active run is already in progress. Only one active run is allowed at a time."
               )
               |> recompute_preview()}

            {:error, :request_id_conflict} ->
              {:noreply,
               socket
               |> assign(
                 :launch_error,
                 "This form's creation_request_id was already used with different parameters. Refresh to launch a new run."
               )
               |> recompute_preview()}

            {:error, reason} ->
              {:noreply,
               socket
               |> assign(
                 :launch_error,
                 "Unable to start run: #{Input.format_launch_error(reason)}"
               )
               |> recompute_preview()}
          end
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # PubSub Updates
  # ---------------------------------------------------------------------------

  def handle_info({:run_summary_updated, _info}, socket) do
    if is_nil(socket.assigns[:active_run_summary]) do
      {:noreply, assign(socket, :active_run_conflict, nil)}
    else
      {:noreply, socket}
    end
  end

  def handle_info({:preflight_updated, report}, socket) do
    {:noreply, assign(socket, :preflight, report)}
  end

  def handle_info(_other, socket), do: {:noreply, socket}

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  defp recompute_preview(socket) do
    form_data = socket.assigns.form_data
    project = Enum.find(socket.assigns.projects, &(&1.id == form_data["project_id"]))

    companion_repos = BeamWeb.NewRunLive.Form.decode_companion_options(project)
    project_connectors = BeamWeb.NewRunLive.Form.decode_connector_options(project)

    risk =
      RiskEngine.classify(project, %{
        goal: form_data["goal"] || ""
      })

    base_ref =
      Input.blank_to_nil(form_data["base_ref"]) ||
        (project && project.default_branch) || "main"

    pr_ref = Input.blank_to_nil(form_data["pr_ref"])
    mode = form_data["mode"] || "goal"
    commit_key = {project && project.id, base_ref, pr_ref, mode}

    commits =
      if commit_key == socket.assigns[:preview_commit_key] and
           socket.assigns[:preview_commits] != nil do
        socket.assigns.preview_commits
      else
        resolve_preview_commits(project, base_ref, pr_ref, mode)
      end

    {base_sha, head_sha, commit_note, head_ref_warning} = commits

    preview = %{
      base_commit_sha: base_sha,
      head_commit_sha: head_sha,
      commit_note: commit_note,
      head_ref_warning: head_ref_warning,
      risk: risk
    }

    socket
    |> assign(:selected_project, project)
    |> assign(:companion_repos, companion_repos)
    |> assign(:project_connectors, project_connectors)
    |> assign(:preview_commit_key, commit_key)
    |> assign(:preview_commits, commits)
    |> assign(:preview, preview)
  end

  defp resolve_preview_commits(nil, _base_ref, _pr_ref, _mode) do
    {nil, nil, :select_project, nil}
  end

  defp resolve_preview_commits(%Project{} = project, base_ref, pr_ref, mode) do
    repo_path =
      cond do
        is_binary(project.local_mirror_path) and
            File.exists?(Path.join(project.local_mirror_path, "HEAD")) ->
          project.local_mirror_path

        is_binary(project.repo_url) and File.exists?(Path.join(project.repo_url, ".git/HEAD")) ->
          Path.join(project.repo_url, ".git")

        is_binary(project.repo_url) and File.exists?(Path.join(project.repo_url, "HEAD")) ->
          project.repo_url

        is_binary(project.repo_url) and File.dir?(project.repo_url) ->
          project.repo_url

        true ->
          nil
      end

    case repo_path do
      nil ->
        {nil, nil, {:remote_fetch, base_ref}, nil}

      local_path ->
        case Mirror.pin_commit(local_path, base_ref) do
          {:ok, base_sha} ->
            {head_sha, head_warning} =
              cond do
                mode != "pr_review" ->
                  {nil, nil}

                is_nil(pr_ref) ->
                  {nil, :missing_pr_ref}

                true ->
                  case Mirror.pin_commit(local_path, pr_ref) do
                    {:ok, sha} -> {sha, nil}
                    {:error, _} -> {nil, {:unresolved_pr_ref, pr_ref}}
                  end
              end

            {base_sha, head_sha, nil, head_warning}

          {:error, _} ->
            {nil, nil, {:ref_not_local, base_ref}, nil}
        end
    end
  rescue
    _ -> {nil, nil, :fallback, nil}
  end
end
