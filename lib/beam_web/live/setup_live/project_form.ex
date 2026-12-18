defmodule BeamWeb.SetupLive.ProjectForm do
  @moduledoc false

  import Ecto.Query
  alias Beam.Preflight
  alias Beam.Projects
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Preflight.Report
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias BeamWeb.NavHooks
  alias BeamWeb.RunComponents

  @project_form_fields [
    :name,
    :repo_url,
    :default_branch,
    :effort_fallback_policy,
    :pr_automation_reaches_prod,
    :safe_publish_branch_prefix,
    :allowed_companion_repos_json,
    :production_branch_patterns_json,
    :named_checks_json,
    :sandbox_profile_json,
    :risk_rules_json,
    :permitted_connectors_json
  ]
  use BeamWeb, :html
  import Phoenix.LiveView

  def refresh_projects_and_nav(socket) do
    projects = safe_list_projects()
    report = socket.assigns.preflight

    socket
    |> assign(:projects, projects)
    |> assign(:preapproved_checks, collect_preapproved_checks(report, projects))
    |> assign(:permitted_connectors, collect_permitted_connectors(report, projects))
    |> NavHooks.refresh_nav_assigns()
  end

  def maybe_reset_form(socket, true) do
    assign(socket, :form, to_form(Projects.change_project(%Project{}), as: :project))
  end

  def maybe_reset_form(socket, false), do: socket

  def extract_current_form_params(%Ecto.Changeset{} = cs) do
    raw_params = cs.params || %{}

    Map.new(@project_form_fields, fn field ->
      key = Atom.to_string(field)

      value =
        case Map.fetch(raw_params, key) do
          {:ok, v} -> v
          :error -> Ecto.Changeset.get_field(cs, field)
        end

      {key, if(is_nil(value), do: "", else: to_string(value))}
    end)
  end

  def editing_project?(%Project{id: editing_id}, %Project{id: row_id}), do: editing_id == row_id

  def editing_project?(_, _), do: false

  def field_invalid?(%Phoenix.HTML.FormField{errors: errors}), do: errors != []

  def field_describedby(field_id, field, has_hint? \\ false) do
    ids =
      []
      |> then(fn acc -> if has_hint?, do: ["#{field_id}-hint" | acc], else: acc end)
      |> then(fn acc -> if field_invalid?(field), do: ["#{field_id}-error" | acc], else: acc end)
      |> Enum.reverse()

    case ids do
      [] -> nil
      list -> Enum.join(list, " ")
    end
  end

  def count_project_pending_approvals(project_id, policy_version)
      when is_binary(project_id) and is_integer(policy_version) do
    PendingDecision
    |> join(:inner, [d], r in Run, on: r.id == d.run_id)
    |> where(
      [d, r],
      r.project_id == ^project_id and d.status == "pending" and
        d.policy_version <= ^policy_version
    )
    |> Repo.aggregate(:count)
  rescue
    _ -> 0
  end

  def count_project_pending_approvals(_, _), do: 0

  def collect_preapproved_checks(report, projects) do
    from_projects =
      Enum.flat_map(projects, fn project ->
        case Jason.decode(project.named_checks_json || "[]") do
          {:ok, checks} when is_list(checks) ->
            checks
            |> Enum.filter(&(is_map(&1) and Map.get(&1, "preapproved_offline") == true))
            |> Enum.map(fn c ->
              %{
                name: c["name"] || "unnamed",
                project: project.name,
                runner_profile: c["runner_profile"] || "ex_sandbox_bwrap_offline"
              }
            end)

          _ ->
            []
        end
      end)

    (report.preapproved_checks || []) ++ from_projects
  end

  def collect_permitted_connectors(report, projects) do
    from_projects =
      Enum.flat_map(projects, fn project ->
        case Jason.decode(project.permitted_connectors_json || "[]") do
          {:ok, connectors} when is_list(connectors) ->
            connectors
            |> Enum.filter(&is_map/1)
            |> Enum.map(fn c ->
              scope_parts =
                [c["organization"], c["project"], c["repository"], c["scope"]]
                |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))

              %{
                connector: c["connector"] || "read_only_connector",
                project: project.name,
                scope:
                  case scope_parts do
                    [] -> "read_only"
                    parts -> parts |> Enum.join("/") |> Redactor.redact()
                  end
              }
            end)

          _ ->
            []
        end
      end)

    (report.permitted_connectors || []) ++ from_projects
  end

  def git_status_label(:ok), do: "Ready"

  def git_status_label(:not_installed), do: "Not installed"

  def git_status_label(:error), do: "Error"

  def git_status_label(other), do: RunComponents.format_blocker_atom(other)

  def kiro_status_label(:fake_peer), do: "FakePeer (test)"

  def kiro_status_label(:ok), do: "Ready"

  def kiro_status_label(:not_installed), do: "Not installed"

  def kiro_status_label(:degraded), do: "Degraded"

  def kiro_status_label(:error), do: "Error"

  def kiro_status_label(other), do: RunComponents.format_blocker_atom(other)

  def sandbox_status_label(:blocked_fail_closed), do: "Blocked — Fail-Closed (No Linux Worker)"

  def sandbox_status_label(:fake_runner), do: "FakeRunner (test)"

  def sandbox_status_label(:ok), do: "ExSandbox + Bubblewrap Verified"

  def sandbox_status_label(other), do: RunComponents.format_blocker_atom(other)

  def status_tone(:ok), do: :ok

  def status_tone(:fake_peer), do: :info

  def status_tone(:fake_runner), do: :info

  def status_tone(:not_installed), do: :warn

  def status_tone(:degraded), do: :warn

  def status_tone(:blocked_fail_closed), do: :danger

  def status_tone(:error), do: :danger

  def status_tone(_), do: :neutral

  def safe_list_projects do
    Projects.list_projects()
  rescue
    _ -> []
  end

  def maybe_start_acp_preflight(socket, broadcast?) do
    if connected?(socket) do
      start_async(socket, :acp_preflight, fn ->
        Preflight.run(broadcast: broadcast?, probe_acp: true)
      end)
    else
      socket
    end
  end

  def placeholder_preflight do
    %Report{
      checked_at: DateTime.utc_now(),
      environment_digest: String.duplicate("0", 64),
      git: %{
        status: :pending,
        executable: nil,
        version: nil,
        worktree_supported: false,
        message: "Checking Git..."
      },
      kiro: %{
        status: :pending,
        adapter: Beam.ACP.Client.adapter(),
        executable: nil,
        version: nil,
        protocol_version: nil,
        auth_status: :checking,
        models: [],
        efforts: [],
        effort_config_id: nil,
        message: "Probing Kiro ACP..."
      },
      sandbox: %{
        status: :pending,
        profile: "ex_sandbox_bwrap_offline",
        runner: Beam.Sandbox.Runner.adapter(),
        ex_sandbox_version: nil,
        host_fallback_allowed: false,
        reason: nil,
        message: "Checking Linux sandbox worker..."
      },
      preapproved_checks: [],
      permitted_connectors: [],
      host_os: "checking"
    }
  end

  def format_auth_status(nil), do: "unknown"

  def format_auth_status(status) when is_atom(status), do: Atom.to_string(status)

  def format_auth_status(status), do: to_string(status)

  def format_protocol_version(nil, true), do: "Probing…"

  def format_protocol_version(nil, false), do: "n/a"

  def format_protocol_version(v, _probing?) when is_atom(v), do: "ACP #{v}"

  def format_protocol_version(v, _probing?), do: "ACP #{v}"
end
