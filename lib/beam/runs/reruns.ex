defmodule Beam.Runs.Reruns do
  @moduledoc false
  alias Beam.Runs.Controls
  alias Beam.Runs.Creation
  alias Beam.Runs.Parameters
  alias Beam.Runs.Persistence
  alias Beam.Runs.Snapshots
  import Ecto.Query
  alias Beam.Auth
  alias Beam.Repo
  alias Beam.RunSupervisor
  alias Beam.Schemas.PlanRevision
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Workflow.RevisionEngine

  def rerun_checks(arg1, arg2, arg3, opts \\ [])

  def rerun_checks(%Auth.Operator{} = actor, historical_run_id, params, opts)
      when is_binary(historical_run_id) and is_map(params) do
    do_rerun_checks(historical_run_id, params, actor, opts)
  end

  def rerun_checks(historical_run_id, params, actor, opts)
      when is_binary(historical_run_id) and is_map(params) do
    do_rerun_checks(historical_run_id, params, actor, opts)
  end

  defp do_rerun_checks(historical_run_id, params, actor, opts) do
    Auth.authorize!(actor, :rerun_checks, {:run, historical_run_id})
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.get(Run, historical_run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{} = hist ->
          check_names = Parameters.fetch_list(params, :check_names)
          project = repo.get!(Project, hist.project_id)

          cond do
            check_names == [] ->
              {:error, :no_checks_selected}

            true ->
              with :ok <- validate_registered_check_names(project, check_names) do
                raw_inputs =
                  case Parameters.fetch_val(params, :input_refs) ||
                         Parameters.fetch_val(params, :data_sources) do
                    list when is_list(list) -> list
                    _ -> Jason.decode!(hist.data_sources_json || "[]")
                  end

                inputs = Enum.map(raw_inputs, &Snapshots.normalize_snapshot_entry/1)

                target_sha =
                  Parameters.fetch_str(params, :candidate_commit_sha, nil) ||
                    hist.candidate_commit_sha ||
                    hist.head_commit_sha

                new_run_params = %{
                  project_id: hist.project_id,
                  mode: "goal",
                  read_only_mode: true,
                  goal: "Rerun checks [#{Enum.join(check_names, ", ")}] from run #{hist.id}",
                  base_commit_sha: hist.base_commit_sha,
                  head_commit_sha: target_sha,
                  data_sources: inputs,
                  creation_request_id:
                    Parameters.fetch_str(params, :request_id, nil) ||
                      Parameters.fetch_str(params, :creation_request_id, nil)
                }

                with {:ok, new_run} <-
                       Creation.create_and_start_run(
                         new_run_params,
                         actor,
                         Keyword.put(opts, :start_server, false)
                       ) do
                  if new_run.current_plan_revision > 0 do
                    # Idempotent request_id replay: return existing planned rerun cleanly
                    plan_rev =
                      PlanRevision
                      |> where([p], p.run_id == ^new_run.id and p.status == "accepted")
                      |> order_by([p], desc: p.revision_number)
                      |> limit(1)
                      |> repo.one()

                    existing_tasks =
                      Task
                      |> where([t], t.run_id == ^new_run.id)
                      |> order_by([t], asc: t.inserted_at)
                      |> repo.all()

                    {:ok,
                     %{
                       run: new_run,
                       plan_revision: plan_rev,
                       tasks: existing_tasks,
                       replayed: true
                     }}
                  else
                    tasks_spec =
                      check_names
                      |> Enum.with_index(1)
                      |> Enum.map(fn {name, idx} ->
                        %{
                          "id" => "rerun_#{idx}_#{Persistence.sanitize_key(name)}",
                          "kind" => "verify",
                          "check_name" => name,
                          "objective" => "Rerun registered check #{name} against #{target_sha}",
                          "deliverable" => "Verified check report for #{name}",
                          "input_refs" => inputs
                        }
                      end)

                    proposal = %{
                      "based_on_revision" => 0,
                      "proposal_type" => "initial",
                      "reason" => "Historical check rerun from run #{hist.id}",
                      "tasks" => tasks_spec
                    }

                    case RevisionEngine.apply_proposal(new_run.id, proposal,
                           repo: repo,
                           dynamic_repo: Keyword.get(opts, :dynamic_repo),
                           planner_model: "operator",
                           planner_effort: "default",
                           actor: actor.id,
                           kind: "initial"
                         ) do
                      {:ok, rev_result} ->
                        if Keyword.get(opts, :start_server, true) and
                             Process.whereis(RunSupervisor) != nil do
                          run_server_opts =
                            Keyword.get(opts, :run_server_opts, [])
                            |> Keyword.put_new(:repo, repo)
                            |> Parameters.maybe_put_kw(
                              :dynamic_repo,
                              Keyword.get(opts, :dynamic_repo)
                            )

                          _ = RunSupervisor.ensure_started(new_run.id, run_server_opts)
                        end

                        {:ok,
                         %{
                           run: repo.get!(Run, new_run.id),
                           plan_revision: rev_result.plan_revision,
                           tasks: rev_result.tasks
                         }}

                      {:error, err} ->
                        # Release active_run_slot and cancel the orphaned run cleanly
                        _ =
                          Controls.transition_orchestrator_status(
                            new_run.id,
                            "cancelled",
                            repo: repo,
                            dynamic_repo: Keyword.get(opts, :dynamic_repo),
                            broadcast: false,
                            stop_server: false,
                            reason: "rerun_proposal_failed"
                          )

                        {:error, err}
                    end
                  end
                end
              end
          end
      end
    end)
  end

  defp validate_registered_check_names(%Project{} = project, check_names) do
    registered =
      case Jason.decode(project.named_checks_json || "[]") do
        {:ok, list} when is_list(list) -> MapSet.new(list, & &1["name"])
        _ -> MapSet.new()
      end

    unknown = Enum.reject(check_names, &MapSet.member?(registered, &1))

    if unknown == [] do
      :ok
    else
      {:error,
       %{
         code: :unregistered_check,
         reason:
           "Selected verification checks are not registered in project: #{Enum.join(unknown, ", ")}",
         unknown_checks: unknown
       }}
    end
  end
end
