defmodule BeamWeb.SetupLive.Actions do
  @moduledoc false
  alias BeamWeb.SetupLive.ProjectForm
  alias Beam.Auth
  alias Beam.Preflight
  alias Beam.Projects
  alias Beam.Schemas.Project
  alias BeamWeb.Auth, as: WebAuth
  alias BeamWeb.RunComponents

  @json_policy_templates %{
    "allowed_companion_repos_json" =>
      Jason.encode!(["https://github.com/org/companion-repo.git"], pretty: true),
    "production_branch_patterns_json" =>
      Jason.encode!(["main", "master", "prod/*", "release/*"], pretty: true),
    "named_checks_json" =>
      Jason.encode!(
        [
          %{
            "name" => "unit_tests",
            "command" => "mix test",
            "runner_profile" => "ex_sandbox_bwrap_offline",
            "preapproved_offline" => true,
            "timeout_sec" => 120
          }
        ],
        pretty: true
      ),
    "sandbox_profile_json" =>
      Jason.encode!(
        %{
          "profile" => "ex_sandbox_bwrap_offline",
          "timeout_sec" => 180,
          "max_memory_mb" => 2048,
          "max_pids" => 256
        },
        pretty: true
      ),
    "risk_rules_json" =>
      Jason.encode!(
        %{
          "critical_paths" => ["infra/*alb*", "terraform/*prod*"],
          "complex_paths" => ["priv/repo/migrations/*"],
          "critical_keywords" => ["production routing", "iam policy"]
        },
        pretty: true
      ),
    "permitted_connectors_json" =>
      Jason.encode!(
        [
          %{
            "connector" => "azure_devops",
            "organization" => "my-org",
            "project" => "my-project",
            "repository" => "fixtures",
            "scope" => "read_only",
            "allowed_paths" => ["/fixtures/"]
          }
        ],
        pretty: true
      )
  }
  use BeamWeb, :html
  import Phoenix.LiveView

  def mount(_params, _session, socket) do
    settings? = socket.assigns[:live_action] == :settings
    projects = ProjectForm.safe_list_projects()
    blank_project = %Project{}

    {report, probing?} =
      if connected?(socket) do
        Phoenix.PubSub.subscribe(Beam.PubSub, Preflight.topic())
        {Preflight.run(broadcast: false, probe_acp: false), true}
      else
        {ProjectForm.placeholder_preflight(), true}
      end

    socket =
      socket
      |> assign(:page_title, if(settings?, do: "Settings", else: "Setup & Preflight"))
      |> assign(:active_nav, if(settings?, do: :settings, else: :setup))
      |> assign(:preflight, report)
      |> assign(:preflight_probing?, probing?)
      |> assign(:preflight_expanded?, settings?)
      |> assign(:projects, projects)
      |> assign(:editing_project, nil)
      |> assign(:editing_project_pending_approvals_count, 0)
      |> assign(:form_scroll_trigger, "")
      |> assign(:form, to_form(Projects.change_project(blank_project), as: :project))
      |> assign(
        :preapproved_checks,
        ProjectForm.collect_preapproved_checks(report, projects)
      )
      |> assign(
        :permitted_connectors,
        ProjectForm.collect_permitted_connectors(report, projects)
      )
      |> ProjectForm.maybe_start_acp_preflight(false)

    {:ok, socket}
  end

  def handle_async(:acp_preflight, {:ok, report}, socket) do
    projects = socket.assigns.projects

    {:noreply,
     socket
     |> assign(:preflight_probing?, false)
     |> assign(:preflight, report)
     |> assign(
       :preapproved_checks,
       ProjectForm.collect_preapproved_checks(report, projects)
     )
     |> assign(
       :permitted_connectors,
       ProjectForm.collect_permitted_connectors(report, projects)
     )}
  end

  def handle_async(:acp_preflight, {:exit, _reason}, socket) do
    {:noreply, assign(socket, :preflight_probing?, false)}
  end

  # ---------------------------------------------------------------------------
  # LiveView Events (Server-Authorized)
  # ---------------------------------------------------------------------------

  def handle_event("toggle_preflight_details", _params, socket) do
    {:noreply, assign(socket, :preflight_expanded?, not socket.assigns.preflight_expanded?)}
  end

  def handle_event("rerun_preflight", _params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      Auth.authorize!(socket.assigns.current_operator, :run_preflight, :system)

      {:noreply,
       socket
       |> assign(:preflight_probing?, true)
       |> start_async(:acp_preflight, fn -> Preflight.run(broadcast: true, probe_acp: true) end)}
    end)
  end

  def handle_event("new_project", _params, socket) do
    blank = %Project{}

    {:noreply,
     socket
     |> assign(:editing_project, nil)
     |> assign(:editing_project_pending_approvals_count, 0)
     |> assign(:form_scroll_trigger, "")
     |> assign(:form, to_form(Projects.change_project(blank), as: :project))}
  end

  def handle_event("edit_project", %{"id" => project_id}, socket) do
    case Projects.get_project(project_id) do
      %Project{} = project ->
        pending_count =
          ProjectForm.count_project_pending_approvals(
            project.id,
            project.policy_version
          )

        trigger = "edit-#{project.id}-#{System.unique_integer([:positive, :monotonic])}"

        {:noreply,
         socket
         |> assign(:editing_project, project)
         |> assign(:editing_project_pending_approvals_count, pending_count)
         |> assign(:form_scroll_trigger, trigger)
         |> assign(:form, to_form(Projects.change_project(project), as: :project))}

      nil ->
        {:noreply, put_flash(socket, :error, "Project not found.")}
    end
  end

  def handle_event("insert_policy_template", %{"field" => field}, socket) do
    case Map.fetch(@json_policy_templates, field) do
      {:ok, template_json} ->
        target = socket.assigns.editing_project || %Project{}

        current_params =
          ProjectForm.extract_current_form_params(socket.assigns.form.source)

        updated_params = Map.put(current_params, field, template_json)

        changeset =
          target
          |> Projects.change_project(updated_params)
          |> then(fn cs ->
            if socket.assigns.form.source.action do
              Map.put(cs, :action, :validate)
            else
              cs
            end
          end)

        {:noreply, assign(socket, :form, to_form(changeset, as: :project))}

      :error ->
        {:noreply, socket}
    end
  end

  def handle_event("validate_project", %{"project" => project_params}, socket) do
    target = socket.assigns.editing_project || %Project{}

    changeset =
      target
      |> Projects.change_project(project_params)
      |> Map.put(:action, :validate)

    {:noreply, assign(socket, :form, to_form(changeset, as: :project))}
  end

  def handle_event("save_project", %{"project" => project_params}, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator

      case socket.assigns.editing_project do
        nil ->
          case Projects.create_project(project_params, operator) do
            {:ok, %Project{} = created} ->
              {:noreply,
               socket
               |> ProjectForm.refresh_projects_and_nav()
               |> assign(:editing_project, nil)
               |> assign(:editing_project_pending_approvals_count, 0)
               |> assign(:form_scroll_trigger, "")
               |> assign(:form, to_form(Projects.change_project(%Project{}), as: :project))
               |> put_flash(
                 :info,
                 "Registered project #{created.name} (policy v#{created.policy_version})."
               )}

            {:error, %Ecto.Changeset{} = changeset} ->
              {:noreply, assign(socket, :form, to_form(changeset, as: :project))}
          end

        %Project{} = existing ->
          prev_version = existing.policy_version

          case Projects.update_project(existing, project_params, operator) do
            {:ok, %Project{} = updated} ->
              version_note =
                if updated.policy_version > prev_version do
                  " Policy version bumped to v#{updated.policy_version} (stale pending approvals invalidated)."
                else
                  " (policy v#{updated.policy_version})."
                end

              {:noreply,
               socket
               |> ProjectForm.refresh_projects_and_nav()
               |> assign(:editing_project, nil)
               |> assign(:editing_project_pending_approvals_count, 0)
               |> assign(:form_scroll_trigger, "")
               |> assign(:form, to_form(Projects.change_project(%Project{}), as: :project))
               |> put_flash(:info, "Updated project #{updated.name}.#{version_note}")}

            {:error, %Ecto.Changeset{} = changeset} ->
              {:noreply, assign(socket, :form, to_form(changeset, as: :project))}
          end
      end
    end)
  end

  def handle_event("delete_project", %{"id" => project_id}, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator

      case Projects.get_project(project_id) do
        nil ->
          {:noreply, put_flash(socket, :error, "Project not found.")}

        %Project{} = project ->
          case Projects.delete_project(project, operator) do
            {:ok, _deleted} ->
              cleared_editing? =
                socket.assigns.editing_project != nil and
                  socket.assigns.editing_project.id == project.id

              editing =
                if cleared_editing?, do: nil, else: socket.assigns.editing_project

              pending_count =
                if editing do
                  ProjectForm.count_project_pending_approvals(
                    editing.id,
                    editing.policy_version
                  )
                else
                  0
                end

              socket =
                socket
                |> ProjectForm.refresh_projects_and_nav()
                |> assign(:editing_project, editing)
                |> assign(:editing_project_pending_approvals_count, pending_count)
                |> assign(
                  :form_scroll_trigger,
                  if(cleared_editing?, do: "", else: socket.assigns.form_scroll_trigger)
                )
                |> ProjectForm.maybe_reset_form(cleared_editing?)
                |> put_flash(:info, "Deleted project #{project.name}.")

              {:noreply, socket}

            {:error, :project_has_runs} ->
              {:noreply,
               put_flash(
                 socket,
                 :error,
                 "Cannot delete project #{project.name}: existing runs still reference it."
               )}

            {:error, reason} ->
              {:noreply,
               put_flash(
                 socket,
                 :error,
                 "Failed to delete project #{project.name}: #{RunComponents.format_reason(reason)}"
               )}
          end
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # PubSub Updates
  # ---------------------------------------------------------------------------

  def handle_info({:preflight_updated, report}, socket) do
    projects = socket.assigns.projects

    {:noreply,
     socket
     |> assign(:preflight, report)
     |> assign(
       :preapproved_checks,
       ProjectForm.collect_preapproved_checks(report, projects)
     )
     |> assign(
       :permitted_connectors,
       ProjectForm.collect_permitted_connectors(report, projects)
     )}
  end

  def handle_info({:approvals_updated, _info}, socket) do
    case socket.assigns.editing_project do
      %Project{} = project ->
        count =
          ProjectForm.count_project_pending_approvals(
            project.id,
            project.policy_version
          )

        {:noreply, assign(socket, :editing_project_pending_approvals_count, count)}

      nil ->
        {:noreply, socket}
    end
  end

  def handle_info(_other, socket), do: {:noreply, socket}
end
