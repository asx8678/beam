defmodule BeamWeb.HistoryLive do
  @moduledoc """
  Run History & Scoped Check Rerun LiveView (`/history` and `/history/:id`).

  Implements `IMPLEMENTATION_PLAN.md` §6.3 #6 and M7:
  - `:index` (`/history`): URL-synced, debounced, paginated archive of past runs
    (filter by project, goal/PR query, risk category, and status) displaying
    copyable commit SHAs, Opus turns spent/allowance, 4-decimal reported credits,
    and unified UTC timestamps.
  - `:show` (`/history/:id`): read-only historical inspection of changed files,
    attempts, cited findings, approvals, and delivery records; live **Evidence
    Applicability Indicator** clearly separating immutable stored archive status
    from current project-policy applicability; and **Rerun Selected Checks
    Against Named Inputs** form with a separate **Hypothetical Rerun Compatibility
    Preview** and active-slot warning calling `Beam.Runs.rerun_checks/4` with
    `request_id` dedup without mutating historical records.
  """

  use BeamWeb, :live_view

  import Ecto.Query

  import BeamWeb.RunComponents,
    only: [
      sha_badge: 1,
      short_sha: 1,
      short_id: 1,
      format_credits: 1,
      format_utc: 1,
      format_blocker_atom: 1,
      format_reason: 1
    ]

  alias Beam.{Events, Projects, Repo, Runs}
  alias Beam.Git.CLI
  alias Beam.Sandbox.Policy
  alias Beam.Schemas.{ArtifactRecord, Validations}
  alias Beam.Verification.Runner, as: VerificationRunner
  alias BeamWeb.NavHooks

  @per_page 20

  @impl true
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
     |> assign(:filters, default_filters())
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

  @impl true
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
        filters = parse_filters_from_params(params)
        page = parse_page_param(params["page"])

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

  @impl true
  def handle_event("filter_runs", params, socket) do
    filters = %{
      "project_id" => String.trim(params["project_id"] || ""),
      "query" => String.trim(params["query"] || ""),
      "risk_category" => String.trim(params["risk_category"] || params["risk"] || ""),
      "status" => String.trim(params["status"] || "")
    }

    {:noreply, push_patch(socket, to: history_index_path(filters, 1))}
  end

  def handle_event("clear_filters", _params, socket) do
    {:noreply, push_patch(socket, to: ~p"/history")}
  end

  # ---------------------------------------------------------------------------
  # Scoped Check Rerun Events (:show)
  # ---------------------------------------------------------------------------

  def handle_event("update_rerun_form", params, socket) do
    selected_checks = extract_selected_checks(params, socket.assigns.selected_checks)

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
      |> recompute_show_applicability_and_preview()

    {:noreply, socket}
  end

  def handle_event("rerun_checks", params, socket) do
    operator = socket.assigns.current_operator
    run = socket.assigns.run

    if is_nil(run) do
      {:noreply, put_flash(socket, :error, "Historical run not found.")}
    else
      selected_checks = extract_selected_checks(params, socket.assigns.selected_checks)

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
      request_id = non_blank(params["request_id"]) || socket.assigns.rerun_request_id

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
           |> recompute_show_applicability_and_preview()
           |> put_flash(:error, "Select at least one registered check to rerun.")}

        input_mode == "new_snapshot" and (snapshot_name == "" or snapshot_path == "") ->
          {:noreply,
           socket
           |> recompute_show_applicability_and_preview()
           |> put_flash(:error, "Enter a snapshot name and path when rerunning against a newer named snapshot.")}

        true ->
          effective_inputs = build_effective_inputs(socket.assigns)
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
               |> recompute_show_applicability_and_preview()
               |> NavHooks.refresh_nav_assigns()
               |> put_flash(
                 :error,
                 "Another active run is currently in progress. Wait for it to finish or cancel it before launching a check rerun."
               )}

            {:error, reason} ->
              {:noreply,
               socket
               |> recompute_show_applicability_and_preview()
               |> put_flash(:error, "Unable to launch check rerun: #{format_reason(reason)}")}
          end
      end
    end
  end

  # ---------------------------------------------------------------------------
  # PubSub Updates (runs:index and approvals:pending are subscribed via NavHooks)
  # ---------------------------------------------------------------------------

  @impl true
  def handle_info({:run_summary_updated, _payload}, socket) do
    socket =
      if socket.assigns.mode == :index do
        load_history_index(socket)
      else
        load_history_show(socket, reset_rerun?: false)
      end

    {:noreply, socket}
  end

  def handle_info({:run_event, _event}, socket) do
    socket =
      if socket.assigns.mode == :show do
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

    query_opts =
      []
      |> maybe_put_kw(:project_id, non_blank(filters["project_id"]))
      |> maybe_put_kw(:risk_category, non_blank(filters["risk_category"]))
      |> maybe_put_kw(:status, non_blank(filters["status"]))

    all_matching_runs =
      Runs.list_runs(query_opts)
      |> filter_runs_by_query(non_blank(filters["query"]), projects_by_id)

    total_runs_count = length(all_matching_runs)
    total_pages = max(1, div(total_runs_count + @per_page - 1, @per_page))
    page = socket.assigns.page |> max(1) |> min(total_pages)

    paged_runs =
      all_matching_runs
      |> Enum.drop((page - 1) * @per_page)
      |> Enum.take(@per_page)

    socket
    |> assign(:page_title, "History")
    |> assign(:projects, projects)
    |> assign(:projects_by_id, projects_by_id)
    |> assign(:runs, paged_runs)
    |> assign(:total_runs_count, total_runs_count)
    |> assign(:page, page)
    |> assign(:total_pages, total_pages)
  end

  defp filter_runs_by_query(runs, nil, _projects_by_id), do: runs

  defp filter_runs_by_query(runs, query_str, projects_by_id) do
    needle = String.downcase(query_str)

    Enum.filter(runs, fn run ->
      project_name =
        case Map.get(projects_by_id, run.project_id) do
          %{name: name} -> name
          _ -> ""
        end

      haystack =
        [run.id, run.goal, run.pr_url, run.pr_ref, project_name, run.base_commit_sha, run.candidate_commit_sha]
        |> Enum.reject(&is_nil/1)
        |> Enum.join(" ")
        |> String.downcase()

      String.contains?(haystack, needle)
    end)
  end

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
          |> decode_json_list()
          |> Enum.filter(&is_map/1)

        original_inputs = decode_json_list(run.data_sources_json)

        selected_checks =
          if reset_rerun? do
            default_selected_checks(registered_checks, state.tasks, state.evidence_items)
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

        changed_files = load_historical_changed_files(run, project, artifacts, state.tasks, state.evidence_items)
        delivery_records = build_delivery_records(state.external_actions, state.events)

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
        |> recompute_show_applicability_and_preview()
    end
  end

  defp recompute_show_applicability_and_preview(%{assigns: %{run: nil}} = socket), do: socket

  defp recompute_show_applicability_and_preview(socket) do
    run = socket.assigns.run
    project = socket.assigns.project
    now_utc = DateTime.utc_now()
    effective_inputs = build_effective_inputs(socket.assigns)
    inputs_digest = Policy.compute_inputs_digest(effective_inputs)
    checks_by_name = Map.new(socket.assigns.registered_checks, &{&1["name"], &1})

    # 1. Read-Only Archive Applicability: ALWAYS evaluated against the historical
    #    run's own pinned inputs & current project policy/check definitions —
    #    NEVER mutated by toggling hypothetical rerun inputs below.
    historical_opts_base = [run: run, now_utc: now_utc]

    evidence_rows =
      evaluate_evidence_rows(
        socket.assigns.evidence_items,
        socket.assigns.tasks_by_id,
        project,
        checks_by_name,
        historical_opts_base
      )

    # 2. Separate Hypothetical Rerun Compatibility Preview when switching rerun
    #    inputs to "new_snapshot" so historical archive rows never appear mutated.
    rerun_compatibility_preview =
      if socket.assigns.input_mode == "new_snapshot" do
        hypothetical_opts_base = [run: run, now_utc: now_utc, inputs_digest: inputs_digest]

        hypothetical_rows =
          evaluate_evidence_rows(
            socket.assigns.evidence_items,
            socket.assigns.tasks_by_id,
            project,
            checks_by_name,
            hypothetical_opts_base
          )

        compatible_count = Enum.count(hypothetical_rows, & &1.applicable?)
        incompatible_count = length(hypothetical_rows) - compatible_count

        %{
          total_count: length(hypothetical_rows),
          compatible_count: compatible_count,
          incompatible_count: incompatible_count,
          rows: hypothetical_rows
        }
      else
        nil
      end

    target_sha = run.candidate_commit_sha || run.head_commit_sha

    selected_check_previews =
      socket.assigns.selected_checks
      |> Enum.map(fn name ->
        check_def = Map.get(checks_by_name, name)

        %{
          name: name,
          runner_profile: (check_def && check_def["runner_profile"]) || Policy.default_profile(),
          preapproved_offline: (check_def && check_def["preapproved_offline"] == true) || false,
          check_digest: if(check_def, do: Policy.compute_check_digest(check_def), else: nil)
        }
      end)

    rerun_preview = %{
      target_commit_sha: target_sha,
      policy_version: project.policy_version,
      inputs_digest: inputs_digest,
      input_count: length(effective_inputs),
      input_mode: socket.assigns.input_mode,
      checks: selected_check_previews
    }

    socket
    |> assign(:evidence_rows, evidence_rows)
    |> assign(:rerun_preview, rerun_preview)
    |> assign(:rerun_compatibility_preview, rerun_compatibility_preview)
  end

  defp evaluate_evidence_rows(evidence_items, tasks_by_id, project, checks_by_name, opts_base) do
    Enum.map(evidence_items, fn ev ->
      task = Map.get(tasks_by_id, ev.task_id)
      payload = decode_json_map(ev.structured_payload_json)
      check_name = payload["check_name"] || (task && task.check_name)

      eval_opts =
        if is_binary(check_name) do
          Keyword.put(opts_base, :check_name, check_name)
        else
          opts_base
        end

      applicability = VerificationRunner.evidence_applicability(ev, project, eval_opts)
      check_def_drifted? = check_definition_drifted?(ev, check_name, checks_by_name)

      {applicable?, primary_reason, extra_reasons} =
        case applicability do
          :applicable ->
            {true, nil, []}

          {:invalidated, reason} ->
            reason_str = Atom.to_string(reason)

            extras =
              if check_def_drifted? and reason_str != "invalidated_check_changed" do
                ["check_definition_changed"]
              else
                []
              end

            {false, reason_str, extras}
        end

      %{
        evidence: ev,
        task: task,
        check_name: check_name,
        stored_status: ev.applicability_status || "valid",
        applicable?: applicable?,
        reason: primary_reason,
        extra_reasons: extra_reasons
      }
    end)
  end

  defp check_definition_drifted?(ev, check_name, checks_by_name)
       when is_binary(check_name) and is_binary(ev.check_digest) do
    case Map.get(checks_by_name, check_name) do
      nil -> true
      check_def -> Policy.compute_check_digest(check_def) != ev.check_digest
    end
  end

  defp check_definition_drifted?(_ev, _check_name, _checks_by_name), do: false

  defp build_effective_inputs(assigns) do
    if assigns.input_mode == "new_snapshot" do
      name = String.trim(assigns.snapshot_name || "")
      path = String.trim(assigns.snapshot_path || "")
      sha256 = String.trim(assigns.snapshot_sha256 || "")
      notes = String.trim(assigns.snapshot_notes || "")

      snapshot_entry =
        %{
          "kind" => "named_snapshot",
          "name" => if(name == "", do: "unnamed_snapshot", else: name),
          "path" => path,
          "notes" => notes
        }
        |> maybe_put_non_blank("sha256", sha256)

      assigns.original_inputs ++ [snapshot_entry]
    else
      assigns.original_inputs
    end
  end

  defp default_selected_checks(registered_checks, tasks, evidence_items) do
    registered_names = Enum.map(registered_checks, & &1["name"]) |> Enum.reject(&is_nil/1)
    registered_set = MapSet.new(registered_names)

    used_from_tasks =
      tasks
      |> Enum.map(& &1.check_name)
      |> Enum.reject(&is_nil/1)

    used_from_ev =
      evidence_items
      |> Enum.map(fn ev -> decode_json_map(ev.structured_payload_json)["check_name"] end)
      |> Enum.reject(&is_nil/1)

    used =
      (used_from_tasks ++ used_from_ev)
      |> Enum.uniq()
      |> Enum.filter(&MapSet.member?(registered_set, &1))

    if used != [], do: used, else: registered_names
  end

  defp extract_selected_checks(params, current_selected) do
    cond do
      Map.has_key?(params, "check_names") ->
        params["check_names"]
        |> List.wrap()
        |> Enum.map(&String.trim(to_string(&1)))
        |> Enum.reject(&(&1 == ""))
        |> Enum.uniq()

      Map.has_key?(params, "check_names_present") ->
        []

      true ->
        current_selected
    end
  end

  defp load_historical_changed_files(run, project, artifacts, tasks, evidence_items) do
    target_sha = run.candidate_commit_sha || run.head_commit_sha
    mirror_path = project.local_mirror_path

    from_mirror =
      if is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) and
           is_binary(target_sha) and target_sha != run.base_commit_sha do
        case CLI.run_in_repo(
               mirror_path,
               ["diff", "--name-status", run.base_commit_sha, target_sha],
               bare: true,
               read_only: true
             ) do
          {:ok, out} ->
            out
            |> String.split("\n", trim: true)
            |> Enum.flat_map(fn line ->
              case String.split(line, "\t") do
                [status, path] -> [%{status: String.trim(status), path: String.trim(path)}]
                [status, old_p, new_p] -> [%{status: String.trim(status), path: "#{old_p} -> #{new_p}"}]
                _ -> []
              end
            end)

          _ ->
            []
        end
      else
        []
      end

    if from_mirror != [] do
      from_mirror
    else
      from_evidence =
        evidence_items
        |> Enum.filter(&(&1.evidence_kind == "diff_measurement"))
        |> Enum.flat_map(fn ev ->
          payload = decode_json_map(ev.structured_payload_json)

          case payload["changed_files"] || payload["files"] do
            list when is_list(list) ->
              Enum.map(list, fn
                %{"path" => p} = m -> %{status: m["status"] || "M", path: p}
                p when is_binary(p) -> %{status: "M", path: p}
                _ -> nil
              end)
              |> Enum.reject(&is_nil/1)

            _ ->
              []
          end
        end)

      from_artifacts =
        if from_evidence == [] do
          artifacts
          |> Enum.filter(&(&1.artifact_kind == "diff_patch" and is_nil(&1.purged_at) and File.regular?(&1.storage_path)))
          |> Enum.take(1)
          |> Enum.flat_map(fn a ->
            case File.read(a.storage_path) do
              {:ok, patch} ->
                ~r/^\+\+\+\s+b\/(.+)$/m
                |> Regex.scan(patch)
                |> Enum.map(fn [_, p] -> %{status: "M", path: String.trim(p)} end)

              _ ->
                []
            end
          end)
        else
          []
        end

      from_edit_tasks =
        if from_evidence == [] and from_artifacts == [] do
          tasks
          |> Enum.filter(&(&1.kind == "edit" and &1.status == "completed"))
          |> Enum.flat_map(fn t ->
            t.write_paths_json
            |> decode_json_list()
            |> Enum.filter(&is_binary/1)
            |> Enum.map(&%{status: "reserved", path: &1})
          end)
        else
          []
        end

      Enum.uniq_by(from_evidence ++ from_artifacts ++ from_edit_tasks, & &1.path)
    end
  end

  defp build_delivery_records(external_actions, events) do
    pr_records =
      external_actions
      |> Enum.filter(&(&1.action_kind in ["git_create_pr", "git_push_branch"]))
      |> Enum.map(fn ea ->
        params = decode_json_map(ea.target_params_json)

        %{
          kind: ea.action_kind,
          status: ea.status,
          ref: ea.external_ref || params["pr_url"] || params["remote_branch"] || params["head_branch"],
          pr_number: params["pr_number"],
          branch: params["remote_branch"] || params["head_branch"],
          commit_sha: ea.candidate_commit_sha || params["head_sha"],
          timestamp: ea.completed_at || ea.dispatched_at || ea.inserted_at
        }
      end)

    local_records =
      events
      |> Enum.filter(&(&1.event_type == "local_branch_delivered"))
      |> Enum.map(fn ev ->
        payload = decode_json_map(ev.payload_json)

        %{
          kind: "local_branch_delivered",
          status: "succeeded",
          ref: payload["local_branch"],
          pr_number: nil,
          branch: payload["local_branch"],
          commit_sha: payload["candidate_commit_sha"],
          timestamp: ev.occurred_at
        }
      end)

    pr_records ++ local_records
  end

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  @impl true
  def render(%{mode: :show} = assigns) do
    ~H"""
    <.page_header>
      Historical Run Inspection
      <:subtitle>
        <%= if @run && @project do %>
          {@project.name} · Run <span class="font-mono text-slate-900">{short_id(@run.id)}</span> · Read-only archive record
        <% else %>
          Inspect immutable historical run records, check applicability, and rerun checks against named inputs.
        <% end %>
      </:subtitle>
      <:actions>
        <.link
          navigate={~p"/history"}
          class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
        >
          &larr; All History
        </.link>
        <%= if @run do %>
          <.link
            navigate={"/runs/#{@run.id}/review"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            Review
          </.link>
          <.link
            navigate={"/runs/#{@run.id}"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            Run View
          </.link>
        <% end %>
      </:actions>
    </.page_header>

    <%= if @run_not_found? or is_nil(@run) do %>
      <.card>
        <p class="text-sm font-medium text-rose-800">
          Historical run <span class="font-mono">{@run_id}</span> was not found.
        </p>
        <p class="mt-2 text-sm text-slate-600">
          <.link navigate={~p"/history"} class="underline hover:text-slate-900">
            Return to Run History
          </.link>
        </p>
      </.card>
    <% else %>
      <div class="space-y-6">
        <%!-- Newly Launched Check Rerun Banner --%>
        <div
          :if={@last_rerun_result}
          id="rerun-launched-banner"
          role="status"
          class="rounded-xl border border-emerald-300 bg-emerald-50 px-5 py-4 text-sm text-emerald-950"
        >
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <span class="font-semibold">
                New verification run launched:
                <span class="font-mono">{@last_rerun_result.run.id}</span>
              </span>
              <p class="mt-0.5 text-xs text-emerald-900">
                Created {@last_rerun_result.task_count} verification check(s)
                ({Enum.join(@last_rerun_result.check_names, ", ")}) using
                {@last_rerun_result.input_mode} inputs. This historical run remains immutable.
              </p>
            </div>
            <div class="flex items-center gap-2">
              <.link
                navigate={"/runs/#{@last_rerun_result.run.id}"}
                class="rounded-md bg-emerald-800 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-900"
              >
                Open New Run &rarr;
              </.link>
              <.link
                navigate={"/history/#{@last_rerun_result.run.id}"}
                class="rounded-md border border-emerald-400 bg-white px-3 py-1.5 text-xs font-medium text-emerald-900 hover:bg-emerald-100"
              >
                Inspect in History
              </.link>
            </div>
          </div>
        </div>

        <%!-- Read-Only Run Summary --%>
        <div id="historical-run-summary">
          <.card>
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2">
                  <h2 class="text-sm font-semibold text-slate-950">{@run.goal}</h2>
                  <.status_badge tone={run_status_tone(@run.status)}>{@run.status}</.status_badge>
                  <.status_badge tone={risk_tone(@run.risk_category)}>{@run.risk_category}</.status_badge>
                  <.status_badge tone={:info}>Read-only Historical Record</.status_badge>
                </div>
                <span class="font-mono text-xs text-slate-600">
                  Policy snapshot v{@run.policy_version_snapshot} · Current project policy v{@project.policy_version}
                </span>
              </div>
            </:header>

            <dl class="grid gap-4 text-xs sm:grid-cols-4">
              <div>
                <dt class="font-medium text-slate-600">Base Commit</dt>
                <dd class="mt-1.5">
                  <.sha_badge
                    id={"history-show-base-sha-#{@run.id}"}
                    sha={@run.base_commit_sha}
                    show_full={true}
                  />
                </dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Candidate / Head Commit</dt>
                <% active = @run.candidate_commit_sha || @run.head_commit_sha %>
                <dd class="mt-1.5">
                  <.sha_badge
                    id={"history-show-cand-sha-#{@run.id}"}
                    sha={active}
                    show_full={true}
                  />
                </dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Opus Turns &amp; Credits</dt>
                <dd class="mt-1 font-mono font-semibold text-slate-900">
                  Opus: {@run.opus_turns_spent} / {@run.opus_turn_allowance}
                </dd>
                <dd class="font-mono text-[11px] text-slate-600">
                  Reported: {format_credits(@run.credits_reported_total_micros)}
                </dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Timestamps</dt>
                <dd class="mt-1 font-mono text-[11px] text-slate-700">
                  Started: {format_utc(@run.started_at || @run.inserted_at)}
                </dd>
                <dd class="font-mono text-[11px] text-slate-600">
                  Completed: {format_utc(@run.completed_at)}
                </dd>
              </div>
            </dl>
          </.card>
        </div>

        <%!-- Evidence Applicability Indicator (Strictly Read-Only Archive vs Current Project Policy) --%>
        <section id="evidence-applicability-section">
          <.card>
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 class="text-sm font-semibold text-slate-950">
                    Evidence Applicability Indicator (Read-Only Archive)
                  </h2>
                  <p class="text-xs text-slate-600">
                    Compares immutable stored evidence from this run against current project check definitions and policy version v{@project.policy_version} using this run's original pinned inputs. Changing rerun inputs below previews compatibility separately without altering this archive.
                  </p>
                </div>
                <% applicable_count = Enum.count(@evidence_rows, & &1.applicable?) %>
                <% invalidated_count = length(@evidence_rows) - applicable_count %>
                <div class="flex items-center gap-1.5">
                  <.status_badge tone={:ok}>{applicable_count} Applicable</.status_badge>
                  <.status_badge tone={if(invalidated_count > 0, do: :danger, else: :neutral)}>
                    {invalidated_count} Invalidated
                  </.status_badge>
                </div>
              </div>
            </:header>

            <%= if @evidence_rows == [] do %>
              <p class="text-sm text-slate-600">No historical evidence items recorded for this run.</p>
            <% else %>
              <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                  <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                    <tr>
                      <th scope="col" class="px-3 py-2">Evidence &amp; Source</th>
                      <th scope="col" class="px-3 py-2">Commit &amp; Policy</th>
                      <th scope="col" class="px-3 py-2">Stored Result</th>
                      <th scope="col" class="px-3 py-2">Current Policy Applicability</th>
                      <th scope="col" class="px-3 py-2">Summary</th>
                    </tr>
                  </thead>
                  <tbody class="divide-y divide-slate-200 bg-white">
                    <%= for row <- @evidence_rows do %>
                      <tr id={"history-evidence-#{row.evidence.id}"} class="align-top">
                        <td class="px-3 py-2.5">
                          <div class="font-medium text-slate-900">
                            {row.check_name || row.evidence.source_ref}
                          </div>
                          <div class="font-mono text-[11px] text-slate-600">
                            {row.evidence.evidence_kind} · {row.evidence.source_ref}
                          </div>
                        </td>
                        <td class="px-3 py-2.5 space-y-1 font-mono text-[11px] text-slate-700">
                          <div class="flex flex-wrap items-center gap-1.5">
                            <.sha_badge
                              id={"history-ev-sha-#{row.evidence.id}"}
                              sha={row.evidence.commit_sha}
                            />
                            <span class="text-slate-600">· policy v{row.evidence.policy_version}</span>
                          </div>
                          <div class="flex flex-wrap items-center gap-1.5">
                            <span class="text-slate-600">digest:</span>
                            <.sha_badge
                              id={"history-ev-digest-#{row.evidence.id}"}
                              sha={row.evidence.composite_binding_digest}
                            />
                          </div>
                        </td>
                        <td class="whitespace-nowrap px-3 py-2.5 space-y-1">
                          <div>
                            <%= case row.evidence.assertions_passed do %>
                              <% true -> %>
                                <.status_badge tone={:ok}>PASS</.status_badge>
                              <% false -> %>
                                <.status_badge tone={:danger}>FAIL</.status_badge>
                              <% nil -> %>
                                <.status_badge tone={:neutral}>{row.evidence.certainty}</.status_badge>
                            <% end %>
                          </div>
                          <div class="font-mono text-[10px] text-slate-600">
                            archive: {row.stored_status}
                          </div>
                        </td>
                        <td class="px-3 py-2.5">
                          <%= if row.applicable? do %>
                            <.status_badge tone={:ok}>Applicable</.status_badge>
                          <% else %>
                            <div class="space-y-1">
                              <.status_badge tone={:danger}>Invalidated</.status_badge>
                              <div class="text-[11px] font-medium text-rose-800">
                                {format_blocker_atom(row.reason)}
                              </div>
                              <div class="font-mono text-[10px] text-rose-700">
                                {row.reason}
                              </div>
                              <div
                                :for={extra <- row.extra_reasons}
                                class="font-mono text-[10px] text-rose-700"
                              >
                                {extra}
                              </div>
                            </div>
                          <% end %>
                        </td>
                        <td class="max-w-md px-3 py-2.5 text-slate-700">
                          <p class="break-words">{row.evidence.summary_redacted}</p>
                          <p :if={non_blank(row.evidence.uncertainty_notes)} class="mt-0.5 break-words text-amber-800">
                            Uncertainty: {row.evidence.uncertainty_notes}
                          </p>
                        </td>
                      </tr>
                    <% end %>
                  </tbody>
                </table>
              </div>
            <% end %>
          </.card>
        </section>

        <%!-- Rerun Selected Checks Against Named Inputs Form --%>
        <section id="rerun-checks-section">
          <.card class="border-slate-300">
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 class="text-sm font-semibold text-slate-950">
                    Rerun Selected Checks Against Named Inputs
                  </h2>
                  <p class="text-xs text-slate-600">
                    Launches a fresh tracked verification run against pinned or newer named snapshots without mutating historical records.
                  </p>
                </div>
                <span class="font-mono text-[11px] text-slate-600">
                  request_id: {short_id(@rerun_request_id)}
                </span>
              </div>
            </:header>

            <%= if @registered_checks == [] do %>
              <p class="text-sm text-slate-600">
                No registered checks configured on project {@project.name}. Register checks in Setup first.
              </p>
            <% else %>
              <form
                id="rerun-checks-form"
                phx-change="update_rerun_form"
                phx-submit="rerun_checks"
                class="space-y-4"
              >
                <input type="hidden" name="check_names_present" value="1" />
                <input type="hidden" name="request_id" value={@rerun_request_id} />

                <fieldset class="space-y-2">
                  <legend class="block text-xs font-semibold uppercase tracking-wide text-slate-700">
                    1. Select Registered Checks
                  </legend>
                  <div class="grid gap-2 sm:grid-cols-2">
                    <%= for check <- @registered_checks do %>
                      <% name = check["name"] %>
                      <% checked? = name in @selected_checks %>
                      <label class="flex cursor-pointer items-start gap-2.5 rounded-lg border border-slate-200 bg-slate-50/70 p-3 text-xs hover:bg-slate-50">
                        <input
                          type="checkbox"
                          name="check_names[]"
                          value={name}
                          checked={checked?}
                          class="mt-0.5 rounded border-slate-300 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                        />
                        <div class="min-w-0 flex-1">
                          <div class="font-mono font-semibold text-slate-900">{name}</div>
                          <div class="mt-0.5 text-slate-600">
                            profile: <span class="font-mono">{check["runner_profile"] || "ex_sandbox_bwrap_offline"}</span>
                          </div>
                        </div>
                      </label>
                    <% end %>
                  </div>
                </fieldset>

                <fieldset class="space-y-2">
                  <legend class="block text-xs font-semibold uppercase tracking-wide text-slate-700">
                    2. Choose Inputs
                  </legend>
                  <div class="flex flex-wrap gap-4 text-xs">
                    <label class="inline-flex cursor-pointer items-center gap-2 font-medium text-slate-800">
                      <input
                        type="radio"
                        name="input_mode"
                        value="original"
                        checked={@input_mode == "original"}
                        class="focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                      />
                      Original pinned inputs ({length(@original_inputs)})
                    </label>
                    <label class="inline-flex cursor-pointer items-center gap-2 font-medium text-slate-800">
                      <input
                        type="radio"
                        name="input_mode"
                        value="new_snapshot"
                        checked={@input_mode == "new_snapshot"}
                        class="focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                      />
                      Newer named snapshot
                    </label>
                  </div>

                  <div
                    :if={@input_mode == "new_snapshot"}
                    id="rerun-new-snapshot-fields"
                    class="mt-3 grid gap-3 rounded-lg border border-slate-200 bg-slate-50 p-3.5 sm:grid-cols-2"
                  >
                    <div>
                      <label for="rerun-snapshot-name" class="block text-xs font-medium text-slate-700">
                        Named snapshot label
                      </label>
                      <input
                        id="rerun-snapshot-name"
                        type="text"
                        name="snapshot_name"
                        value={@snapshot_name}
                        placeholder="dns_export_2026_12_17"
                        phx-debounce="250"
                        required
                        class="beam-field mt-1 text-xs"
                      />
                    </div>
                    <div>
                      <label for="rerun-snapshot-path" class="block text-xs font-medium text-slate-700">
                        Snapshot path
                      </label>
                      <input
                        id="rerun-snapshot-path"
                        type="text"
                        name="snapshot_path"
                        value={@snapshot_path}
                        placeholder="/snapshots/dns_export_latest.json"
                        phx-debounce="250"
                        required
                        class="beam-field beam-field-mono mt-1"
                      />
                    </div>
                    <div>
                      <label for="rerun-snapshot-sha" class="block text-xs font-medium text-slate-700">
                        Snapshot SHA-256 (optional)
                      </label>
                      <input
                        id="rerun-snapshot-sha"
                        type="text"
                        name="snapshot_sha256"
                        value={@snapshot_sha256}
                        placeholder="64-char hex digest"
                        phx-debounce="250"
                        class="beam-field beam-field-mono mt-1"
                      />
                    </div>
                    <div>
                      <label for="rerun-snapshot-notes" class="block text-xs font-medium text-slate-700">
                        Notes (optional)
                      </label>
                      <input
                        id="rerun-snapshot-notes"
                        type="text"
                        name="snapshot_notes"
                        value={@snapshot_notes}
                        placeholder="Updated sanitized export"
                        phx-debounce="250"
                        class="beam-field mt-1 text-xs"
                      />
                    </div>
                  </div>
                </fieldset>

                <%!-- Policy & Digest Preview --%>
                <div
                  :if={@rerun_preview}
                  id="rerun-policy-preview"
                  class="space-y-3 rounded-lg border border-slate-200 bg-slate-50/80 p-3.5 text-xs"
                >
                  <div class="font-semibold uppercase tracking-wide text-slate-700">
                    Policy &amp; Digest Preview
                  </div>
                  <dl class="grid gap-3 sm:grid-cols-3">
                    <div>
                      <dt class="text-slate-600">Target Commit SHA</dt>
                      <dd class="mt-1">
                        <.sha_badge
                          id={"rerun-preview-target-sha-#{@run.id}"}
                          sha={@rerun_preview.target_commit_sha}
                          show_full={true}
                        />
                      </dd>
                    </div>
                    <div>
                      <dt class="text-slate-600">Current Project Policy</dt>
                      <dd class="mt-1 font-mono text-slate-900">
                        v{@rerun_preview.policy_version} · {@rerun_preview.input_count} input ref(s)
                      </dd>
                    </div>
                    <div>
                      <dt class="text-slate-600">Inputs Digest (SHA-256)</dt>
                      <dd class="mt-1">
                        <.sha_badge
                          id={"rerun-preview-inputs-digest-#{@run.id}"}
                          sha={@rerun_preview.inputs_digest}
                          show_full={true}
                        />
                      </dd>
                    </div>
                  </dl>
                  <div :if={@rerun_preview.checks != []} class="border-t border-slate-200 pt-2">
                    <span class="text-slate-600">Check digests:</span>
                    <ul class="mt-1 space-y-1 font-mono text-[11px] text-slate-700">
                      <li :for={chk <- @rerun_preview.checks}>
                        {chk.name} · {chk.runner_profile} · digest {short_sha(chk.check_digest)}…
                      </li>
                    </ul>
                  </div>

                  <%!-- Separate Hypothetical Rerun Compatibility Preview (never mutates archive above) --%>
                  <div
                    :if={@rerun_compatibility_preview}
                    id="hypothetical-rerun-compatibility-preview"
                    class="rounded-md border border-sky-300 bg-sky-50/80 p-3 text-xs text-sky-950"
                  >
                    <div class="flex flex-wrap items-center justify-between gap-2">
                      <span class="font-semibold">
                        Hypothetical Rerun Compatibility Preview (New Snapshot Inputs)
                      </span>
                      <.status_badge tone={:info}>Preview only · Archive unchanged</.status_badge>
                    </div>
                    <p class="mt-1 text-sky-900">
                      Historical evidence above stays immutable. Under the selected newer snapshot inputs,
                      <strong>{@rerun_compatibility_preview.incompatible_count}</strong>
                      of {@rerun_compatibility_preview.total_count} archived evidence record(s) would require fresh verification in the new run.
                    </p>
                    <ul
                      :if={@rerun_compatibility_preview.rows != []}
                      class="mt-2 space-y-1 border-t border-sky-200 pt-2"
                    >
                      <li
                        :for={hrow <- @rerun_compatibility_preview.rows}
                        class="flex flex-wrap items-center justify-between gap-2"
                      >
                        <span class="font-mono text-[11px] text-sky-950">
                          {hrow.check_name || hrow.evidence.source_ref}
                        </span>
                        <%= if hrow.applicable? do %>
                          <.status_badge tone={:ok}>Compatible with new inputs</.status_badge>
                        <% else %>
                          <span class="inline-flex flex-wrap items-center gap-1.5">
                            <.status_badge tone={:warn}>Would require rerun</.status_badge>
                            <span class="font-mono text-[10px] text-sky-900">
                              {format_blocker_atom(hrow.reason)} ({hrow.reason})
                            </span>
                          </span>
                        <% end %>
                      </li>
                    </ul>
                  </div>
                </div>

                <%!-- Inline Active-Slot Warning Notice --%>
                <div
                  :if={@active_run_summary}
                  id="rerun-active-slot-warning"
                  role="status"
                  class="rounded-lg border border-amber-300 bg-amber-50 px-3.5 py-2.5 text-xs text-amber-950"
                >
                  <span class="font-semibold">Single active run slot currently occupied:</span>
                  Run
                  <.link
                    navigate={"/runs/#{@active_run_summary.id}"}
                    class="font-mono font-semibold underline hover:text-amber-800"
                  >
                    {short_id(@active_run_summary.id)}
                  </.link>
                  ({@active_run_summary.status}) holds the active run slot. Wait for it to finish or cancel it before launching a scoped check rerun.
                </div>

                <div class="flex flex-wrap items-center justify-between gap-3">
                  <.button
                    id="submit-rerun-checks-btn"
                    type="submit"
                    disabled={@selected_checks == []}
                    phx-disable-with="Launching rerun..."
                  >
                    Launch Scoped Check Rerun
                  </.button>
                  <span class="text-xs text-slate-600">
                    Historical run and evidence remain immutable.
                  </span>
                </div>
              </form>
            <% end %>
          </.card>
        </section>

        <%!-- Read-Only Details Grid: Changed Files, Delivery Records, Attempts, Approvals --%>
        <div class="grid gap-6 lg:grid-cols-2">
          <section id="history-changed-files-section">
            <.card>
              <:header>
                <h2 class="text-sm font-semibold text-slate-950">Changed Files</h2>
              </:header>
              <%= if @changed_files == [] do %>
                <p class="text-xs text-slate-600">No changed files recorded for this run.</p>
              <% else %>
                <ul class="divide-y divide-slate-200 font-mono text-xs">
                  <li :for={f <- @changed_files} class="flex items-center gap-3 py-1.5">
                    <span class="w-16 shrink-0 font-semibold text-slate-600">{f.status}</span>
                    <span class="break-all text-slate-900">{f.path}</span>
                  </li>
                </ul>
              <% end %>
            </.card>
          </section>

          <section id="history-delivery-records-section">
            <.card>
              <:header>
                <h2 class="text-sm font-semibold text-slate-950">Delivery Records</h2>
              </:header>
              <%= if @delivery_records == [] do %>
                <p class="text-xs text-slate-600">No local branch deliveries or Draft PRs recorded.</p>
              <% else %>
                <ul class="space-y-2 text-xs">
                  <li
                    :for={{rec, idx} <- Enum.with_index(@delivery_records)}
                    class="rounded-md border border-slate-200 bg-slate-50 p-2.5"
                  >
                    <div class="flex items-center justify-between gap-2">
                      <span class="font-mono font-semibold text-slate-900">
                        {rec.kind}
                        <span :if={rec.pr_number}> · PR #{rec.pr_number}</span>
                      </span>
                      <.status_badge tone={if(rec.status == "succeeded", do: :ok, else: :warn)}>
                        {rec.status}
                      </.status_badge>
                    </div>
                    <div :if={rec.ref} class="mt-1 break-all font-mono text-[11px] text-slate-700">
                      {rec.ref}
                    </div>
                    <div class="mt-1 flex flex-wrap items-center gap-1.5 font-mono text-[11px] text-slate-600">
                      <span>Commit:</span>
                      <.sha_badge id={"history-delivery-sha-#{idx}"} sha={rec.commit_sha} />
                      <span>· {format_utc(rec.timestamp)}</span>
                    </div>
                  </li>
                </ul>
              <% end %>
            </.card>
          </section>
        </div>

        <%!-- Attempts Table --%>
        <section id="history-attempts-section">
          <.card>
            <:header>
              <div class="flex items-center justify-between gap-2">
                <h2 class="text-sm font-semibold text-slate-950">Task Attempts</h2>
                <.status_badge tone={:neutral}>{length(@attempts)} attempt(s)</.status_badge>
              </div>
            </:header>

            <%= if @attempts == [] do %>
              <p class="text-xs text-slate-600">No attempts recorded.</p>
            <% else %>
              <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                  <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                    <tr>
                      <th scope="col" class="px-3 py-2">Task &amp; Attempt</th>
                      <th scope="col" class="px-3 py-2">Model / Effort</th>
                      <th scope="col" class="px-3 py-2">Process Status</th>
                      <th scope="col" class="px-3 py-2">Outcome Status</th>
                      <th scope="col" class="px-3 py-2">Timestamps</th>
                    </tr>
                  </thead>
                  <tbody class="divide-y divide-slate-200 bg-white">
                    <%= for att <- @attempts do %>
                      <% task = Map.get(@tasks_by_id, att.task_id) %>
                      <tr>
                        <td class="px-3 py-2">
                          <div class="font-mono font-medium text-slate-900">
                            {(task && task.logical_key) || short_id(att.task_id)} #{att.attempt_number}
                          </div>
                          <div class="text-[11px] text-slate-600">{task && task.kind}</div>
                        </td>
                        <td class="px-3 py-2 font-mono text-[11px] text-slate-700">
                          {att.model_id || "deterministic"} · {att.verified_effort || att.requested_effort || "default"}
                        </td>
                        <td class="px-3 py-2 font-mono text-[11px] text-slate-700">{att.process_status}</td>
                        <td class="px-3 py-2 font-mono text-[11px] text-slate-700">
                          {att.outcome_status}
                          <span :if={att.reconciliation_status != "none"} class="text-amber-800">
                            ({att.reconciliation_status})
                          </span>
                        </td>
                        <td class="px-3 py-2 font-mono text-[11px] text-slate-600">
                          {format_utc(att.started_at)} &rarr; {format_utc(att.finished_at)}
                        </td>
                      </tr>
                    <% end %>
                  </tbody>
                </table>
              </div>
            <% end %>
          </.card>
        </section>

        <%!-- Historical Approvals Audit --%>
        <section id="history-approvals-section">
          <.card>
            <:header>
              <div class="flex items-center justify-between gap-2">
                <h2 class="text-sm font-semibold text-slate-950">Approvals &amp; Blocked Decisions</h2>
                <.status_badge tone={:neutral}>{length(@pending_decisions)} record(s)</.status_badge>
              </div>
            </:header>

            <%= if @pending_decisions == [] do %>
              <p class="text-xs text-slate-600">No approval requests or policy blocks recorded for this run.</p>
            <% else %>
              <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                  <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                    <tr>
                      <th scope="col" class="px-3 py-2">Kind &amp; Status</th>
                      <th scope="col" class="px-3 py-2">Exact Operation</th>
                      <th scope="col" class="px-3 py-2">Decided By / At</th>
                      <th scope="col" class="px-3 py-2">Fixture SHA-256</th>
                    </tr>
                  </thead>
                  <tbody class="divide-y divide-slate-200 bg-white">
                    <%= for d <- @pending_decisions do %>
                      <% ea = Map.get(@external_actions_by_decision_id, d.id) %>
                      <tr>
                        <td class="px-3 py-2">
                          <div class="font-mono font-medium text-slate-900">{d.decision_kind}</div>
                          <div class="mt-0.5">
                            <.status_badge tone={decision_tone(d.status)}>{d.status}</.status_badge>
                          </div>
                        </td>
                        <td class="max-w-md break-words px-3 py-2 text-slate-700">{d.exact_operation}</td>
                        <td class="whitespace-nowrap px-3 py-2 text-[11px] text-slate-600">
                          <div>{d.decided_by || "system"}</div>
                          <div class="font-mono">{format_utc(d.decided_at || d.updated_at)}</div>
                        </td>
                        <td class="max-w-xs break-all px-3 py-2 font-mono text-[11px] text-slate-700">
                          <%= if ea && ea.payload_digest do %>
                            <.sha_badge
                              id={"history-approval-fixture-sha-#{d.id}"}
                              sha={ea.payload_digest}
                              show_full={true}
                            />
                          <% else %>
                            <span class="text-slate-600">—</span>
                          <% end %>
                        </td>
                      </tr>
                    <% end %>
                  </tbody>
                </table>
              </div>
            <% end %>
          </.card>
        </section>
      </div>
    <% end %>
    """
  end

  def render(assigns) do
    ~H"""
    <.page_header>
      Run History
      <:subtitle>
        Reopen past runs, verify evidence applicability against current project definitions and inputs, and rerun scoped checks.
      </:subtitle>
      <:actions>
        <.link
          navigate={~p"/runs/new"}
          class="inline-flex items-center rounded-md bg-slate-900 px-3 py-1.5 text-sm font-medium text-white hover:bg-slate-800"
        >
          New Run
        </.link>
      </:actions>
    </.page_header>

    <div class="space-y-6">
      <%!-- Filter Bar (URL-synced via push_patch + 250ms debounce) --%>
      <section id="history-filters-section">
        <.card>
          <form
            id="history-filter-form"
            phx-change="filter_runs"
            phx-submit="filter_runs"
            class="grid gap-3 sm:grid-cols-2 lg:grid-cols-5"
          >
            <div>
              <label for="filter-project" class="block text-xs font-medium text-slate-700">
                Project
              </label>
              <select
                id="filter-project"
                name="project_id"
                class="beam-field mt-1 text-xs"
              >
                <option value="">All projects</option>
                <option
                  :for={proj <- @projects}
                  value={proj.id}
                  selected={@filters["project_id"] == proj.id}
                >
                  {proj.name}
                </option>
              </select>
            </div>

            <div>
              <label for="filter-query" class="block text-xs font-medium text-slate-700">
                Goal / PR / Run ID
              </label>
              <input
                id="filter-query"
                type="text"
                name="query"
                value={@filters["query"]}
                phx-debounce="250"
                placeholder="Search goal, PR URL, ref..."
                class="beam-field mt-1 text-xs"
              />
            </div>

            <div>
              <label for="filter-risk" class="block text-xs font-medium text-slate-700">
                Risk Category
              </label>
              <select
                id="filter-risk"
                name="risk_category"
                class="beam-field mt-1 text-xs"
              >
                <option value="">All risks</option>
                <option value="routine" selected={@filters["risk_category"] == "routine"}>routine</option>
                <option value="complex" selected={@filters["risk_category"] == "complex"}>complex</option>
                <option value="critical" selected={@filters["risk_category"] == "critical"}>critical</option>
              </select>
            </div>

            <div>
              <label for="filter-status" class="block text-xs font-medium text-slate-700">
                Status
              </label>
              <select
                id="filter-status"
                name="status"
                class="beam-field mt-1 text-xs"
              >
                <option value="">All statuses</option>
                <option
                  :for={st <- ~w(completed failed cancelled running paused blocked awaiting_review planning initializing)}
                  value={st}
                  selected={@filters["status"] == st}
                >
                  {st}
                </option>
              </select>
            </div>

            <div class="flex items-end gap-2">
              <.button type="submit" variant={:secondary} class="px-3 py-1.5 text-xs">
                Filter
              </.button>
              <.button
                id="clear-history-filters-btn"
                type="button"
                variant={:secondary}
                phx-click="clear_filters"
                class="px-3 py-1.5 text-xs"
              >
                Reset
              </.button>
            </div>
          </form>
        </.card>
      </section>

      <%!-- Run Archive List --%>
      <section id="history-runs-table-section">
        <%= if @runs == [] do %>
          <.card>
            <p class="text-sm text-slate-600">
              <%= if filters_active?(@filters) do %>
                No runs match the current filters.
              <% else %>
                No recorded runs yet.
              <% end %>
            </p>
          </.card>
        <% else %>
          <.card class="overflow-hidden">
            <div class="overflow-x-auto">
              <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                  <tr>
                    <th scope="col" class="px-3 py-2.5">Project &amp; Goal / PR</th>
                    <th scope="col" class="px-3 py-2.5">Status &amp; Risk</th>
                    <th scope="col" class="px-3 py-2.5">Commits</th>
                    <th scope="col" class="px-3 py-2.5">Opus Turns</th>
                    <th scope="col" class="px-3 py-2.5">Reported Credits</th>
                    <th scope="col" class="px-3 py-2.5">Timestamps</th>
                    <th scope="col" class="px-3 py-2.5 text-right">Inspect</th>
                  </tr>
                </thead>
                <tbody class="divide-y divide-slate-200 bg-white">
                  <%= for run <- @runs do %>
                    <% proj = Map.get(@projects_by_id, run.project_id) %>
                    <tr id={"history-run-row-#{run.id}"} class="align-top hover:bg-slate-50/70">
                      <td class="max-w-sm px-3 py-3">
                        <div class="flex flex-wrap items-center gap-1.5">
                          <span class="font-semibold text-slate-950">
                            {(proj && proj.name) || short_id(run.project_id)}
                          </span>
                          <span class="font-mono text-[11px] text-slate-600">
                            {short_id(run.id)} · {run.mode}
                          </span>
                        </div>
                        <p class="mt-0.5 break-words text-slate-800">{run.goal}</p>
                        <p :if={non_blank(run.pr_url) || non_blank(run.pr_ref)} class="mt-0.5 break-all font-mono text-[11px] text-sky-800">
                          {run.pr_ref || run.pr_url}
                        </p>
                      </td>

                      <td class="whitespace-nowrap px-3 py-3 space-y-1">
                        <div>
                          <.status_badge tone={run_status_tone(run.status)}>{run.status}</.status_badge>
                        </div>
                        <div>
                          <.status_badge tone={risk_tone(run.risk_category)}>{run.risk_category}</.status_badge>
                        </div>
                      </td>

                      <td class="whitespace-nowrap px-3 py-3 space-y-1">
                        <div>
                          <.sha_badge
                            id={"history-row-base-sha-#{run.id}"}
                            label="base"
                            sha={run.base_commit_sha}
                          />
                        </div>
                        <div>
                          <.sha_badge
                            id={"history-row-cand-sha-#{run.id}"}
                            label={if(run.candidate_commit_sha, do: "cand", else: "head")}
                            sha={run.candidate_commit_sha || run.head_commit_sha}
                          />
                        </div>
                      </td>

                      <td class="whitespace-nowrap px-3 py-3 font-mono text-[11px] text-slate-800">
                        {run.opus_turns_spent} / {run.opus_turn_allowance}
                        <span :if={run.opus_turns_reserved > 0} class="text-amber-700">
                          (+{run.opus_turns_reserved} res)
                        </span>
                      </td>

                      <td class="whitespace-nowrap px-3 py-3 font-mono text-[11px] text-slate-800">
                        <div>{format_credits(run.credits_reported_total_micros)}</div>
                        <div :if={run.metering_delayed} class="text-amber-700">delayed</div>
                      </td>

                      <td class="whitespace-nowrap px-3 py-3 font-mono text-[11px] text-slate-600">
                        <div>{format_utc(run.started_at || run.inserted_at)}</div>
                        <div :if={run.completed_at}>done {format_utc(run.completed_at)}</div>
                      </td>

                      <td class="whitespace-nowrap px-3 py-3 text-right">
                        <div class="flex flex-col items-end gap-1">
                          <.link
                            navigate={"/history/#{run.id}"}
                            class="font-medium text-slate-900 underline hover:text-slate-700"
                          >
                            Inspect &amp; Rerun
                          </.link>
                          <.link
                            navigate={"/runs/#{run.id}/review"}
                            class="text-[11px] text-slate-600 underline hover:text-slate-900"
                          >
                            Review
                          </.link>
                        </div>
                      </td>
                    </tr>
                  <% end %>
                </tbody>
              </table>
            </div>

            <%!-- Pagination Footer --%>
            <% range_start = (@page - 1) * @per_page + 1 %>
            <% range_end = min(@page * @per_page, @total_runs_count) %>
            <nav
              id="history-pagination"
              aria-label="Run history pagination"
              class="mt-4 flex flex-wrap items-center justify-between gap-3 border-t border-slate-200 pt-3 text-xs text-slate-600"
            >
              <span class="font-mono tabular-nums">
                Showing {range_start}–{range_end} of {@total_runs_count} run(s) · Page {@page} of {@total_pages}
              </span>
              <div class="flex items-center gap-2">
                <%= if @page > 1 do %>
                  <.link
                    id="history-prev-page"
                    patch={history_index_path(@filters, @page - 1)}
                    class="inline-flex items-center rounded-md border border-slate-300 bg-white px-2.5 py-1 text-xs font-medium text-slate-800 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                  >
                    &larr; Prev
                  </.link>
                <% else %>
                  <span
                    id="history-prev-page-disabled"
                    aria-disabled="true"
                    class="inline-flex cursor-not-allowed items-center rounded-md border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs font-medium text-slate-500"
                  >
                    &larr; Prev
                  </span>
                <% end %>

                <%= if @page < @total_pages do %>
                  <.link
                    id="history-next-page"
                    patch={history_index_path(@filters, @page + 1)}
                    class="inline-flex items-center rounded-md border border-slate-300 bg-white px-2.5 py-1 text-xs font-medium text-slate-800 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                  >
                    Next &rarr;
                  </.link>
                <% else %>
                  <span
                    id="history-next-page-disabled"
                    aria-disabled="true"
                    class="inline-flex cursor-not-allowed items-center rounded-md border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs font-medium text-slate-500"
                  >
                    Next &rarr;
                  </span>
                <% end %>
              </div>
            </nav>
          </.card>
        <% end %>
      </section>
    </div>
    """
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp default_filters do
    %{"project_id" => "", "query" => "", "risk_category" => "", "status" => ""}
  end

  defp parse_filters_from_params(params) when is_map(params) do
    %{
      "project_id" => String.trim(to_string(params["project_id"] || "")),
      "query" => String.trim(to_string(params["query"] || "")),
      "risk_category" => String.trim(to_string(params["risk"] || params["risk_category"] || "")),
      "status" => String.trim(to_string(params["status"] || ""))
    }
  end

  defp parse_filters_from_params(_), do: default_filters()

  defp parse_page_param(val) when is_integer(val) and val > 0, do: val

  defp parse_page_param(val) when is_binary(val) do
    case Integer.parse(String.trim(val)) do
      {n, ""} when n > 0 -> n
      _ -> 1
    end
  end

  defp parse_page_param(_), do: 1

  defp history_index_path(filters, page) do
    query_params =
      []
      |> maybe_put_query_param("project_id", filters["project_id"])
      |> maybe_put_query_param("query", filters["query"])
      |> maybe_put_query_param("risk", filters["risk_category"])
      |> maybe_put_query_param("status", filters["status"])
      |> maybe_put_page_param(page)

    case query_params do
      [] -> ~p"/history"
      pairs -> "/history?" <> URI.encode_query(pairs)
    end
  end

  defp maybe_put_query_param(list, _key, nil), do: list

  defp maybe_put_query_param(list, key, val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: list, else: list ++ [{key, trimmed}]
  end

  defp maybe_put_query_param(list, _key, _val), do: list

  defp maybe_put_page_param(list, page) when is_integer(page) and page > 1,
    do: list ++ [{"page", Integer.to_string(page)}]

  defp maybe_put_page_param(list, _page), do: list

  defp filters_active?(filters) do
    Enum.any?(Map.values(filters), &(is_binary(&1) and String.trim(&1) != ""))
  end

  defp run_status_tone("completed"), do: :ok
  defp run_status_tone("running"), do: :info
  defp run_status_tone("planning"), do: :info
  defp run_status_tone("awaiting_review"), do: :warn
  defp run_status_tone("paused"), do: :warn
  defp run_status_tone("blocked"), do: :danger
  defp run_status_tone("failed"), do: :danger
  defp run_status_tone("cancelled"), do: :neutral
  defp run_status_tone(_), do: :neutral

  defp risk_tone("critical"), do: :danger
  defp risk_tone("complex"), do: :warn
  defp risk_tone(_), do: :neutral

  defp decision_tone("approved_consumed"), do: :ok
  defp decision_tone("pending"), do: :warn
  defp decision_tone("denied"), do: :warn
  defp decision_tone("blocked_no_override"), do: :danger
  defp decision_tone("expired"), do: :danger
  defp decision_tone("invalidated"), do: :danger
  defp decision_tone(_), do: :neutral

  defp decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp decode_json_map(_), do: %{}

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  defp non_blank(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_blank(_), do: nil

  defp maybe_put_kw(kw, _key, nil), do: kw
  defp maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  defp maybe_put_non_blank(map, _key, nil), do: map
  defp maybe_put_non_blank(map, _key, ""), do: map
  defp maybe_put_non_blank(map, key, val), do: Map.put(map, key, val)
end
