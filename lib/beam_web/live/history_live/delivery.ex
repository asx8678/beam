defmodule BeamWeb.HistoryLive.Delivery do
  @moduledoc false
  alias BeamWeb.HistoryLive.Filters
  alias Beam.Git.CLI
  use BeamWeb, :html

  def load_historical_changed_files(run, project, artifacts, tasks, evidence_items) do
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
                [status, path] ->
                  [%{status: String.trim(status), path: String.trim(path)}]

                [status, old_p, new_p] ->
                  [%{status: String.trim(status), path: "#{old_p} -> #{new_p}"}]

                _ ->
                  []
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
          payload = Filters.decode_json_map(ev.structured_payload_json)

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
          |> Enum.filter(
            &(&1.artifact_kind == "diff_patch" and is_nil(&1.purged_at) and
                File.regular?(&1.storage_path))
          )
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
            |> Filters.decode_json_list()
            |> Enum.filter(&is_binary/1)
            |> Enum.map(&%{status: "reserved", path: &1})
          end)
        else
          []
        end

      Enum.uniq_by(from_evidence ++ from_artifacts ++ from_edit_tasks, & &1.path)
    end
  end

  def build_delivery_records(external_actions, events) do
    pr_records =
      external_actions
      |> Enum.filter(&(&1.action_kind in ["git_create_pr", "git_push_branch"]))
      |> Enum.map(fn ea ->
        params = Filters.decode_json_map(ea.target_params_json)

        %{
          kind: ea.action_kind,
          status: ea.status,
          ref:
            ea.external_ref || params["pr_url"] || params["remote_branch"] ||
              params["head_branch"],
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
        payload = Filters.decode_json_map(ev.payload_json)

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
end
