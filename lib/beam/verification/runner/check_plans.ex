defmodule Beam.Verification.Runner.CheckPlans do
  @moduledoc false
  alias Beam.Verification.Runner.Definitions
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.ReproducerFiles
  import Ecto.Query
  alias Beam.Git.Mirror
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations

  def resolve_candidate_check_plans(repo, run, project, anchor_task, opts) do
    named_checks =
      Persistence.decode_json_list(project.named_checks_json)

    baseline_meta =
      if run.frozen_reproducer_digest,
        do: ReproducerFiles.load_baseline_reproducer_meta(repo, run.id),
        else: %{}

    repro_check_name = Keyword.get(opts, :reproducer_check_name) || baseline_meta[:check_name]

    verify_tasks =
      Task
      |> where(
        [t],
        t.run_id == ^run.id and t.kind == "verify" and t.status not in ["superseded", "cancelled"]
      )
      |> order_by([t], asc: t.priority, asc: t.inserted_at)
      |> repo.all()

    explicit_names = Keyword.get(opts, :check_names)

    plans =
      cond do
        is_list(explicit_names) and explicit_names != [] ->
          Enum.map(explicit_names, fn name ->
            vt = Enum.find(verify_tasks, &(&1.check_name == name))

            %{
              check_name: name,
              evidence_task: vt || anchor_task,
              input_refs: Persistence.decode_json_list((vt || anchor_task).input_refs_json),
              is_reproducer?: name == repro_check_name
            }
          end)

        true ->
          repro_entries =
            if is_binary(repro_check_name) do
              repro_task =
                Task
                |> where([t], t.run_id == ^run.id and t.kind == "reproduce")
                |> order_by([t], desc: t.inserted_at)
                |> limit(1)
                |> repo.one()

              vt = Enum.find(verify_tasks, &(&1.check_name == repro_check_name))

              [
                %{
                  check_name: repro_check_name,
                  evidence_task: vt || anchor_task,
                  input_refs:
                    Persistence.decode_json_list(
                      (vt || repro_task || anchor_task).input_refs_json
                    ),
                  is_reproducer?: true
                }
              ]
            else
              []
            end

          verify_entries =
            verify_tasks
            |> Enum.reject(&(&1.check_name == repro_check_name or is_nil(&1.check_name)))
            |> Enum.map(fn vt ->
              %{
                check_name: vt.check_name,
                evidence_task: vt,
                input_refs: Persistence.decode_json_list(vt.input_refs_json),
                is_reproducer?: false
              }
            end)

          combined = repro_entries ++ verify_entries

          if combined != [] do
            combined
          else
            # Fallback to project's preapproved offline checks
            named_checks
            |> Enum.filter(fn c -> is_map(c) and c["preapproved_offline"] == true end)
            |> Enum.map(fn c ->
              %{
                check_name: c["name"],
                evidence_task: anchor_task,
                input_refs: Persistence.decode_json_list(anchor_task.input_refs_json),
                is_reproducer?: false
              }
            end)
          end
      end

    Enum.reduce_while(plans, {:ok, []}, fn plan, {:ok, acc} ->
      case Definitions.resolve_check_definition(project, plan.check_name) do
        {:ok, check_def} -> {:cont, {:ok, [Map.put(plan, :check_def, check_def) | acc]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, []} -> {:error, :no_registered_checks_to_verify}
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, reason} -> {:error, reason}
    end
  end

  def resolve_verification_anchor(repo, run_id, opts) do
    task_id = Keyword.get(opts, :task_id)
    attempt_id = Keyword.get(opts, :attempt_id)

    cond do
      is_binary(task_id) and is_binary(attempt_id) ->
        with %Task{run_id: ^run_id} = task <- repo.get(Task, task_id),
             %TaskAttempt{run_id: ^run_id} = attempt <- repo.get(TaskAttempt, attempt_id) do
          {:ok, task, attempt}
        else
          _ -> {:error, :anchor_task_or_attempt_not_found}
        end

      true ->
        attempt =
          TaskAttempt
          |> where([a], a.run_id == ^run_id)
          |> order_by([a], desc: a.started_at)
          |> limit(1)
          |> repo.one()

        case attempt do
          %TaskAttempt{} = a ->
            {:ok, repo.get!(Task, a.task_id), a}

          nil ->
            {:error, :no_task_attempt_for_evidence}
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Source Snapshot, Fixtures, Locks & DB Helpers
  # ---------------------------------------------------------------------------

  def with_readonly_source(mirror_path, commit_sha, opts, fun) do
    explicit = Keyword.get(opts, :source_path)

    cond do
      is_binary(explicit) ->
        fun.(explicit)

      is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) ->
        dest_dir =
          Path.join(
            System.tmp_dir!(),
            "beam_verify_src_#{System.unique_integer([:positive, :monotonic])}"
          )

        case Mirror.export_readonly_snapshot(mirror_path, commit_sha, dest_dir) do
          {:ok, %{path: path}} ->
            try do
              fun.(path)
            after
              _ = Mirror.cleanup_readonly_snapshot(path)
            end

          {:error, reason} ->
            {:error, reason}
        end

      true ->
        fun.(nil)
    end
  end

  def extract_and_verify_fixtures(input_refs) when is_list(input_refs) do
    Enum.reduce_while(input_refs, {:ok, []}, fn ref, {:ok, acc} ->
      host_path = resolve_fixture_host_path(ref)

      if is_binary(host_path) and host_path != "" do
        expected_sha = ref["sha256"] || ref[:sha256]

        mount_as =
          ref["mount_as"] || ref[:mount_as] || "/work/fixtures/" <> Path.basename(host_path)

        case verify_fixture_file(host_path, expected_sha) do
          {:ok, actual_sha} ->
            fixture = %{host_path: host_path, mount_as: mount_as, sha256: actual_sha}
            {:cont, {:ok, [fixture | acc]}}

          {:error, reason} ->
            {:halt, {:error, reason}}
        end
      else
        {:cont, {:ok, acc}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, reason} -> {:error, reason}
    end
  end

  def resolve_fixture_host_path(ref) when is_map(ref) do
    cond do
      path = non_blank_str(ref["host_path"] || ref[:host_path]) ->
        path

      path = non_blank_str(ref["path"] || ref[:path]) ->
        path

      src = non_blank_str(ref["source_ref"] || ref[:source_ref]) ->
        if local_file_path_ref?(src), do: src, else: nil

      true ->
        nil
    end
  end

  def resolve_fixture_host_path(_), do: nil

  defp local_file_path_ref?(ref) when is_binary(ref) do
    not String.contains?(ref, "://") and
      not String.starts_with?(ref, "check:") and
      (File.regular?(ref) or String.starts_with?(ref, "/"))
  end

  defp non_blank_str(s) when is_binary(s) do
    trimmed = String.trim(s)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_blank_str(_), do: nil

  defp verify_fixture_file(host_path, expected_sha) do
    case File.lstat(host_path) do
      {:ok, %File.Stat{type: :regular}} ->
        case File.read(host_path) do
          {:ok, bytes} ->
            actual_sha = Validations.sha256_hex(bytes)

            if is_binary(expected_sha) and expected_sha != "" and actual_sha != expected_sha do
              {:error, {:fixture_integrity_mismatch, host_path}}
            else
              {:ok, actual_sha}
            end

          {:error, reason} ->
            {:error, {:fixture_unreadable, host_path, reason}}
        end

      {:ok, %File.Stat{type: other}} ->
        {:error, {:fixture_invalid_file_type, host_path, other}}

      {:error, reason} ->
        {:error, {:fixture_unreadable, host_path, reason}}
    end
  end
end
