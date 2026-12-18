defmodule BeamWeb.HistoryLive.Archive do
  @moduledoc false
  alias BeamWeb.HistoryLive.Applicability
  alias BeamWeb.HistoryLive.Delivery
  alias BeamWeb.HistoryLive.Filters
  import Ecto.Query
  import BeamWeb.RunComponents, only: [short_id: 1, format_reason: 1]
  alias Beam.Events
  alias Beam.Projects
  alias Beam.Repo
  alias Beam.Runs
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  alias BeamWeb.Auth, as: WebAuth
  alias BeamWeb.NavHooks
  @per_page 20
  use BeamWeb, :html
  import Phoenix.LiveView

  def mount(_params, _session, socket) do
    {:ok,
     socket
     |> assign(:page_title, "History")
     |> assign(:active_nav, :history)
     |> assign(:mode, :index)
     |> assign(:run_id, nil)
     |> assign(:run_not_found?, false)
     |> assign(:subscribed_topics, MapSet.new())
     # :index assigns
     |> assign(:projects, [])
     |> assign(:projects_by_id, %{})
     |> assign(:runs, [])
     |> assign(:total_runs_count, 0)
     |> assign(:page, 1)
     |> assign(:per_page, @per_page)
     |> assign(:total_pages, 1)
     |> assign(:filters, Filters.default_filters())
     # :show assigns
     |> assign(:run, nil)
     |> assign(:project, nil)
     |> assign(:tasks, [])
     |> assign(:tasks_by_id, %{})
     |> assign(:attempts, [])
     |> assign(:evidence_items, [])
     |> assign(:evidence_rows, [])
     |> assign(:pending_decisions, [])
     |> assign(:external_actions, [])
     |> assign(:external_actions_by_decision_id, %{})
     |> assign(:delivery_records, [])
     |> assign(:changed_files, [])
     |> assign(:registered_checks, [])
     |> assign(:original_inputs, [])
     |> assign(:selected_checks, [])
     |> assign(:input_mode, "original")
     |> assign(:snapshot_name, "")
     |> assign(:snapshot_path, "")
     |> assign(:snapshot_sha256, "")
     |> assign(:snapshot_notes, "")
     |> assign(:rerun_request_id, Validations.uuid7())
     |> assign(:rerun_preview, nil)
     |> assign(:rerun_compatibility_preview, nil)
     |> assign(:last_rerun_result, nil)}
  end

  def handle_params(params, _uri, socket) do
    case {socket.assigns.live_action, params["id"]} do
      {:show, run_id} when is_binary(run_id) and run_id != "" ->
        reset_rerun? = socket.assigns.run_id != run_id or socket.assigns.mode != :show

        socket =
          socket
          |> assign(:mode, :show)
          |> assign(:run_id, run_id)
          |> ensure_run_subscription(run_id)
          |> load_history_show(reset_rerun?: reset_rerun?)

        {:noreply, socket}

      _ ->
        filters = Filters.parse_filters_from_params(params)
        page = Filters.parse_page_param(params["page"])

        socket =
          socket
          |> assign(:mode, :index)
          |> assign(:run_id, nil)
          |> assign(:run_not_found?, false)
          |> assign(:filters, filters)
          |> assign(:page, page)
          |> load_history_index()

        {:noreply, socket}
    end
  end

  # ---------------------------------------------------------------------------
  # Archive Filtering Events (:index)
  # ---------------------------------------------------------------------------

  def handle_event("filter_runs", params, socket) do
    filters = %{
      "project_id" => String.trim(params["project_id"] || ""),
      "query" => String.trim(params["query"] || ""),
      "risk_category" => String.trim(params["risk_category"] || params["risk"] || ""),
      "status" => String.trim(params["status"] || "")
    }

    {:noreply, push_patch(socket, to: Filters.history_index_path(filters, 1))}
  end

  def handle_event("clear_filters", _params, socket) do
    {:noreply, push_patch(socket, to: ~p"/history")}
  end

  # ---------------------------------------------------------------------------
  # Scoped Check Rerun Events (:show)
  # ---------------------------------------------------------------------------

  def handle_event("update_rerun_form", params, socket) do
    selected_checks =
      Applicability.extract_selected_checks(
        params,
        socket.assigns.selected_checks
      )

    input_mode =
      case params["input_mode"] do
        "new_snapshot" -> "new_snapshot"
        "original" -> "original"
        _ -> socket.assigns.input_mode
      end

    socket =
      socket
      |> assign(:selected_checks, selected_checks)
      |> assign(:input_mode, input_mode)
      |> assign(:snapshot_name, params["snapshot_name"] || socket.assigns.snapshot_name)
      |> assign(:snapshot_path, params["snapshot_path"] || socket.assigns.snapshot_path)
      |> assign(:snapshot_sha256, params["snapshot_sha256"] || socket.assigns.snapshot_sha256)
      |> assign(:snapshot_notes, params["snapshot_notes"] || socket.assigns.snapshot_notes)
      |> Applicability.recompute_show_applicability_and_preview()

    {:noreply, socket}
  end

  def handle_event("rerun_checks", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator
      run = socket.assigns.run

      if is_nil(run) do
        {:noreply, put_flash(socket, :error, "Historical run not found.")}
      else
        selected_checks =
          Applicability.extract_selected_checks(
            params,
            socket.assigns.selected_checks
          )

        input_mode =
          case params["input_mode"] do
            "new_snapshot" -> "new_snapshot"
            "original" -> "original"
            _ -> socket.assigns.input_mode
          end

        snapshot_name = String.trim(params["snapshot_name"] || socket.assigns.snapshot_name)
        snapshot_path = String.trim(params["snapshot_path"] || socket.assigns.snapshot_path)
        snapshot_sha256 = String.trim(params["snapshot_sha256"] || socket.assigns.snapshot_sha256)
        snapshot_notes = String.trim(params["snapshot_notes"] || socket.assigns.snapshot_notes)

        request_id =
          Filters.non_blank(params["request_id"]) ||
            socket.assigns.rerun_request_id

        socket =
          socket
          |> assign(:selected_checks, selected_checks)
          |> assign(:input_mode, input_mode)
          |> assign(:snapshot_name, snapshot_name)
          |> assign(:snapshot_path, snapshot_path)
          |> assign(:snapshot_sha256, snapshot_sha256)
          |> assign(:snapshot_notes, snapshot_notes)

        cond do
          selected_checks == [] ->
            {:noreply,
             socket
             |> Applicability.recompute_show_applicability_and_preview()
             |> put_flash(:error, "Select at least one registered check to rerun.")}

          input_mode == "new_snapshot" and (snapshot_name == "" or snapshot_path == "") ->
            {:noreply,
             socket
             |> Applicability.recompute_show_applicability_and_preview()
             |> put_flash(
               :error,
               "Enter a snapshot name and path when rerunning against a newer named snapshot."
             )}

          true ->
            effective_inputs =
              Applicability.build_effective_inputs(socket.assigns)

            target_sha = run.candidate_commit_sha || run.head_commit_sha

            rerun_params = %{
              check_names: selected_checks,
              input_refs: effective_inputs,
              candidate_commit_sha: target_sha,
              request_id: request_id
            }

            case Runs.rerun_checks(operator, run.id, rerun_params) do
              {:ok, %{run: new_run, tasks: new_tasks}} ->
                {:noreply,
                 socket
                 |> assign(:rerun_request_id, Validations.uuid7())
                 |> assign(:last_rerun_result, %{
                   run: new_run,
                   check_names: selected_checks,
                   task_count: length(new_tasks),
                   input_mode: input_mode
                 })
                 |> put_flash(
                   :info,
                   "Launched fresh verification run #{short_id(new_run.id)} for #{length(new_tasks)} check(s). Historical run #{short_id(run.id)} was not mutated."
                 )
                 |> load_history_show(reset_rerun?: false)
                 |> NavHooks.refresh_nav_assigns()}

              {:error, :active_run_already_in_progress} ->
                {:noreply,
                 socket
                 |> Applicability.recompute_show_applicability_and_preview()
                 |> NavHooks.refresh_nav_assigns()
                 |> put_flash(
                   :error,
                   "Another active run is currently in progress. Wait for it to finish or cancel it before launching a check rerun."
                 )}

              {:error, reason} ->
                {:noreply,
                 socket
                 |> Applicability.recompute_show_applicability_and_preview()
                 |> put_flash(:error, "Unable to launch check rerun: #{format_reason(reason)}")}
            end
        end
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # PubSub Updates (runs:index and approvals:pending are subscribed via NavHooks)
  # ---------------------------------------------------------------------------

  def handle_info({:run_summary_updated, payload}, socket) do
    socket =
      cond do
        socket.assigns.mode == :index ->
          load_history_index(socket)

        socket.assigns.mode == :show and payload_matches_run?(payload, socket.assigns.run_id) ->
          load_history_show(socket, reset_rerun?: false)

        true ->
          socket
      end

    {:noreply, socket}
  end

  def handle_info({:run_event, event}, socket) do
    socket =
      if socket.assigns.mode == :show and payload_matches_run?(event, socket.assigns.run_id) do
        load_history_show(socket, reset_rerun?: false)
      else
        socket
      end

    {:noreply, socket}
  end

  def handle_info(_other, socket) do
    {:noreply, socket}
  end

  # ---------------------------------------------------------------------------
  # Data Loading
  # ---------------------------------------------------------------------------

  defp ensure_run_subscription(socket, run_id) do
    # NavHooks already subscribes connected sockets to Events.approvals_topic/0
    # and Events.runs_index_topic/0; subscribe here only to the scoped run topic.
    if connected?(socket) and is_binary(run_id) do
      topic = Events.run_topic(run_id)

      if MapSet.member?(socket.assigns.subscribed_topics, topic) do
        socket
      else
        Phoenix.PubSub.subscribe(Beam.PubSub, topic)
        assign(socket, :subscribed_topics, MapSet.put(socket.assigns.subscribed_topics, topic))
      end
    else
      socket
    end
  end

  defp load_history_index(socket) do
    projects = Projects.list_projects()
    projects_by_id = Map.new(projects, &{&1.id, &1})
    filters = socket.assigns.filters

    base_query =
      from(r in Run,
        left_join: p in Project,
        on: p.id == r.project_id
      )
      |> maybe_filter_run_eq(
        :project_id,
        Filters.non_blank(filters["project_id"])
      )
      |> maybe_filter_run_eq(
        :risk_category,
        Filters.non_blank(filters["risk_category"])
      )
      |> maybe_filter_run_eq(:status, Filters.non_blank(filters["status"]))
      |> maybe_filter_run_query(Filters.non_blank(filters["query"]))

    total_runs_count = Repo.aggregate(base_query, :count, :id)
    total_pages = max(1, div(total_runs_count + @per_page - 1, @per_page))
    page = socket.assigns.page |> max(1) |> min(total_pages)
    offset = (page - 1) * @per_page

    paged_runs =
      base_query
      |> order_by([r], desc: r.inserted_at, desc: r.id)
      |> limit(^@per_page)
      |> offset(^offset)
      |> select([r], r)
      |> Repo.all()

    socket
    |> assign(:page_title, "History")
    |> assign(:projects, projects)
    |> assign(:projects_by_id, projects_by_id)
    |> assign(:runs, paged_runs)
    |> assign(:total_runs_count, total_runs_count)
    |> assign(:page, page)
    |> assign(:total_pages, total_pages)
  end

  defp maybe_filter_run_eq(query, _field, nil), do: query

  defp maybe_filter_run_eq(query, field, value) do
    where(query, [r], field(r, ^field) == ^value)
  end

  defp maybe_filter_run_query(query, nil), do: query

  defp maybe_filter_run_query(query, query_str) do
    pattern = "%#{escape_like(String.downcase(query_str))}%"

    where(
      query,
      [r, p],
      fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", r.id, ^pattern) or
        fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", r.goal, ^pattern) or
        fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", r.pr_url, ^pattern) or
        fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", r.pr_ref, ^pattern) or
        fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", r.base_commit_sha, ^pattern) or
        fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", r.candidate_commit_sha, ^pattern) or
        fragment("lower(COALESCE(?, '')) LIKE ? ESCAPE '\\'", p.name, ^pattern)
    )
  end

  defp escape_like(str) do
    str
    |> String.replace("\\", "\\\\")
    |> String.replace("%", "\\%")
    |> String.replace("_", "\\_")
  end

  defp payload_matches_run?(%{run_id: run_id}, current_run_id)
       when is_binary(run_id) and is_binary(current_run_id),
       do: run_id == current_run_id

  defp payload_matches_run?(_, _), do: false

  defp load_history_show(socket, opts) do
    run_id = socket.assigns.run_id
    reset_rerun? = Keyword.get(opts, :reset_rerun?, false)

    case Runs.get_run_state(run_id) do
      {:error, :run_not_found} ->
        assign(socket, :run_not_found?, true)

      {:ok, state} ->
        run = state.run
        project = state.project
        tasks_by_id = Map.new(state.tasks, &{&1.id, &1})

        registered_checks =
          project.named_checks_json
          |> Filters.decode_json_list()
          |> Enum.filter(&is_map/1)

        original_inputs = Filters.decode_json_list(run.data_sources_json)

        selected_checks =
          if reset_rerun? do
            Applicability.default_selected_checks(
              registered_checks,
              state.tasks,
              state.evidence_items
            )
          else
            registered_names = MapSet.new(registered_checks, & &1["name"])
            Enum.filter(socket.assigns.selected_checks, &MapSet.member?(registered_names, &1))
          end

        artifacts =
          Repo.all(
            from a in ArtifactRecord,
              where: a.run_id == ^run.id,
              order_by: [desc: a.created_at]
          )

        changed_files =
          Delivery.load_historical_changed_files(
            run,
            project,
            artifacts,
            state.tasks,
            state.evidence_items
          )

        delivery_records =
          Delivery.build_delivery_records(
            state.external_actions,
            state.events
          )

        external_actions_by_decision_id =
          Enum.reduce(state.external_actions, %{}, fn ea, acc ->
            Map.put_new(acc, ea.pending_decision_id, ea)
          end)

        socket
        |> assign(:run_not_found?, false)
        |> assign(:page_title, "History · #{project.name} (#{short_id(run.id)})")
        |> assign(:run, run)
        |> assign(:project, project)
        |> assign(:tasks, state.tasks)
        |> assign(:tasks_by_id, tasks_by_id)
        |> assign(:attempts, state.attempts)
        |> assign(:evidence_items, state.evidence_items)
        |> assign(:pending_decisions, state.pending_decisions)
        |> assign(:external_actions, state.external_actions)
        |> assign(:external_actions_by_decision_id, external_actions_by_decision_id)
        |> assign(:delivery_records, delivery_records)
        |> assign(:changed_files, changed_files)
        |> assign(:registered_checks, registered_checks)
        |> assign(:original_inputs, original_inputs)
        |> assign(:selected_checks, selected_checks)
        |> Applicability.recompute_show_applicability_and_preview()
    end
  end
end
