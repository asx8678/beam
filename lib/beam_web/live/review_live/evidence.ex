defmodule BeamWeb.ReviewLive.Evidence do
  @moduledoc false
  alias BeamWeb.ReviewLive.Findings
  alias BeamWeb.ReviewLive.Presentation
  import Ecto.Query
  import BeamWeb.RunComponents, only: [short_id: 1, format_blocker_atom: 1]
  alias Beam.Publishing
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Runs
  alias Beam.Git.CLI
  alias Beam.Git.Safety
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.TaskWriteReservation
  @max_diff_bytes 65_536
  @local_gate_blocker_atoms MapSet.new([
                              :read_only_mode,
                              :read_only_review_run,
                              :no_candidate_commit,
                              :candidate_commit_mismatch,
                              :missing_valid_verification_checks,
                              :required_verify_tasks_incomplete,
                              :frozen_reproducer_not_verified_on_candidate,
                              :verification_checks_not_valid,
                              :critical_review_required
                            ])
  use BeamWeb, :html

  def load_review_state(socket, opts \\ []) do
    run_id = socket.assigns.run_id

    reset_defaults? =
      Keyword.get(opts, :reset_defaults?, Keyword.get(opts, :reset_branch_defaults?, false))

    case Runs.get_run_state(run_id) do
      {:error, :run_not_found} ->
        socket
        |> assign(:run_not_found?, true)
        |> assign(:run, nil)
        |> assign(:published_pr, nil)
        |> assign(:local_branch_delivery, nil)

      {:ok, state} ->
        run = state.run
        project = state.project
        active_sha = run.candidate_commit_sha || run.head_commit_sha
        now_utc = DateTime.utc_now()

        default_target_branch =
          "#{project.safe_publish_branch_prefix || "beam/"}run-#{short_id(run.id)}"

        target_branch =
          if reset_defaults? do
            default_target_branch
          else
            socket.assigns.target_branch
          end

        base_branch =
          if reset_defaults? do
            project.default_branch || "main"
          else
            socket.assigns.base_branch
          end

        pr_title =
          if reset_defaults? do
            "Beam: #{String.slice(run.goal || "", 0, 72)}"
          else
            socket.assigns.pr_title
          end

        {local_branch_slug, local_branch_preview} =
          compute_local_branch_target(run, project, target_branch)

        {:ok, gates} =
          Publishing.publish_gates(run.id, target_branch: target_branch, now_utc: now_utc)

        gate_blocker_groups = group_gate_blockers(gates)

        artifacts =
          Repo.all(
            from a in ArtifactRecord,
              where: a.run_id == ^run.id,
              order_by: [desc: a.created_at]
          )

        reservations =
          Repo.all(
            from r in TaskWriteReservation,
              where: r.run_id == ^run.id,
              order_by: [asc: r.path_norm]
          )

        reserved_paths =
          BeamWeb.ReviewLive.Compliance.compute_reserved_paths(reservations, state.tasks)

        diff_cache_key =
          build_diff_cache_key(run, project, active_sha, artifacts, state.evidence_items)

        {changed_files, diff_preview} =
          if diff_cache_key == socket.assigns[:diff_cache_key] and
               not is_nil(socket.assigns[:diff_cache_key]) do
            {socket.assigns.changed_files, socket.assigns.diff_preview}
          else
            load_diff_and_changed_files(run, project, artifacts, state.evidence_items)
          end

        write_path_compliance =
          BeamWeb.ReviewLive.Compliance.evaluate_write_path_compliance(
            run,
            changed_files,
            reserved_paths,
            state.events
          )

        evidence_rows =
          Findings.build_evidence_rows(
            state.evidence_items,
            state.tasks,
            run,
            project,
            active_sha,
            now_utc
          )

        reproducer_transition =
          Findings.build_reproducer_transition(evidence_rows, run)

        composite_binding_digest =
          Findings.compute_review_composite_digest(
            evidence_rows,
            run.candidate_commit_sha
          )

        risk_citations = Findings.build_risk_citations(state.evidence_items)

        open_unknowns =
          Findings.build_open_unknowns(state.tasks, state.evidence_items)

        unverified_checks =
          Findings.build_unverified_checks(
            state.tasks,
            state.pending_decisions
          )

        restored_pr_id = if reset_defaults?, do: nil, else: socket.assigns.restored_pr_id

        published_pr =
          Findings.find_published_pr(
            state.external_actions,
            run.candidate_commit_sha,
            restored_pr_id
          )

        local_branch_delivery =
          Findings.find_local_branch_delivery(
            state.events,
            run.candidate_commit_sha
          )

        socket
        |> assign(:run_not_found?, false)
        |> assign(:page_title, "Review · #{project.name}")
        |> assign(:run, run)
        |> assign(:project, project)
        |> assign(:tasks, state.tasks)
        |> assign(:attempts, state.attempts)
        |> assign(:evidence_items, state.evidence_items)
        |> assign(:pending_decisions, state.pending_decisions)
        |> assign(:external_actions, state.external_actions)
        |> assign(:events, state.events)
        |> assign(:budget_summary, state.budget_summary)
        |> assign(:gates, gates)
        |> assign(:gate_blocker_groups, gate_blocker_groups)
        |> assign(:evidence_rows, evidence_rows)
        |> assign(:reproducer_transition, reproducer_transition)
        |> assign(:changed_files, changed_files)
        |> assign(:reserved_paths, reserved_paths)
        |> assign(:write_path_compliance, write_path_compliance)
        |> assign(:diff_preview, diff_preview)
        |> assign(:diff_cache_key, diff_cache_key)
        |> assign(:risk_citations, risk_citations)
        |> assign(:open_unknowns, open_unknowns)
        |> assign(:unverified_checks, unverified_checks)
        |> assign(:composite_binding_digest, composite_binding_digest)
        |> assign(:published_pr, published_pr)
        |> assign(:restored_pr_id, restored_pr_id)
        |> assign(:local_branch_delivery, local_branch_delivery)
        |> assign(:branch_defaults_initialized?, true)
        |> assign(:target_branch, target_branch)
        |> assign(:base_branch, base_branch)
        |> assign(:pr_title, pr_title)
        |> assign(:local_branch_slug, local_branch_slug)
        |> assign(:local_branch_preview, local_branch_preview)
        |> then(fn s ->
          if reset_defaults? do
            s
            |> assign(:human_review_note, "")
            |> assign(:show_publish_modal, false)
          else
            s
          end
        end)
    end
  end

  def maybe_apply_publish_form_params(socket, params) when is_map(params) do
    if Enum.any?(~w(target_branch base_branch pr_title), &Map.has_key?(params, &1)) do
      apply_publish_form_params(socket, params)
    else
      socket
    end
  end

  def maybe_apply_publish_form_params(socket, _params), do: socket

  def apply_publish_form_params(socket, params) do
    target_branch =
      params
      |> Map.get("target_branch", socket.assigns.target_branch)
      |> to_string()
      |> String.trim()

    base_branch =
      params
      |> Map.get("base_branch", socket.assigns.base_branch)
      |> to_string()
      |> String.trim()

    pr_title =
      params
      |> Map.get("pr_title", socket.assigns.pr_title)
      |> to_string()

    {local_branch_slug, local_branch_preview} =
      if socket.assigns.run && socket.assigns.project do
        compute_local_branch_target(socket.assigns.run, socket.assigns.project, target_branch)
      else
        {socket.assigns.local_branch_slug, socket.assigns.local_branch_preview}
      end

    socket
    |> assign(:target_branch, target_branch)
    |> assign(:base_branch, base_branch)
    |> assign(:pr_title, pr_title)
    |> assign(:local_branch_slug, local_branch_slug)
    |> assign(:local_branch_preview, local_branch_preview)
  end

  def refresh_publish_gates(socket) do
    case socket.assigns.run do
      %{id: run_id} ->
        case Publishing.publish_gates(run_id, target_branch: socket.assigns.target_branch) do
          {:ok, gates} ->
            socket
            |> assign(:gates, gates)
            |> assign(:gate_blocker_groups, group_gate_blockers(gates))

          _ ->
            socket
        end

      _ ->
        socket
    end
  end

  defp compute_local_branch_target(run, project, target_branch) do
    prefix = project.safe_publish_branch_prefix || "beam/"
    default_slug = "run-#{short_id(run.id)}"

    stripped =
      (target_branch || "")
      |> String.trim()
      |> String.replace_prefix("refs/heads/", "")

    slug =
      cond do
        stripped == "" ->
          default_slug

        String.starts_with?(stripped, prefix) ->
          rest = stripped |> String.replace_prefix(prefix, "") |> String.trim()
          if rest == "", do: default_slug, else: rest

        true ->
          stripped
      end

    {slug, Safety.safe_local_branch(prefix, slug)}
  end

  defp group_gate_blockers(gates) do
    blockers = gates.blockers || []

    {local_atoms, remote_atoms} =
      Enum.split_with(blockers, fn code ->
        MapSet.member?(@local_gate_blocker_atoms, code)
      end)

    %{
      local: Enum.map(local_atoms, &format_blocker_atom/1),
      remote_only: Enum.map(remote_atoms, &format_blocker_atom/1)
    }
  end

  # ---------------------------------------------------------------------------
  # Diff, Changed Files & Write-Path Compliance Helpers
  # ---------------------------------------------------------------------------

  defp build_diff_cache_key(run, project, active_sha, artifacts, evidence_items) do
    diff_artifact_id =
      Enum.find_value(artifacts, fn a ->
        if a.artifact_kind == "diff_patch" and is_nil(a.purged_at), do: a.id
      end)

    diff_evidence_ids =
      evidence_items
      |> Enum.filter(&(&1.evidence_kind == "diff_measurement"))
      |> Enum.map(& &1.id)

    {project.local_mirror_path, run.base_commit_sha, active_sha, diff_artifact_id,
     diff_evidence_ids}
  end

  defp load_diff_and_changed_files(run, project, artifacts, evidence_items) do
    target_sha = run.candidate_commit_sha || run.head_commit_sha
    mirror_path = project.local_mirror_path

    mirror_diff =
      if is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) and
           is_binary(target_sha) and target_sha != run.base_commit_sha do
        load_diff_from_mirror(mirror_path, run.base_commit_sha, target_sha)
      else
        nil
      end

    case mirror_diff do
      {:ok, files, diff_map} ->
        {files, diff_map}

      _ ->
        load_diff_from_artifacts_and_evidence(artifacts, evidence_items)
    end
  end

  defp load_diff_from_mirror(mirror_path, base_sha, target_sha) do
    with {:ok, names_out} <-
           CLI.run_in_repo(
             mirror_path,
             ["diff", "--name-status", base_sha, target_sha],
             bare: true,
             read_only: true
           ),
         {:ok, patch_out} <-
           CLI.run_in_repo(
             mirror_path,
             ["diff", "--no-color", base_sha, target_sha],
             bare: true,
             read_only: true
           ) do
      files = parse_name_status(names_out)
      capped = Redactor.redact_and_truncate(patch_out, @max_diff_bytes)

      {:ok, files,
       %{
         content: if(String.trim(capped.content) == "", do: nil, else: capped.content),
         was_truncated: capped.was_truncated,
         source: :local_mirror
       }}
    else
      _ -> :error
    end
  end

  defp parse_name_status(output) when is_binary(output) do
    output
    |> String.split("\n", trim: true)
    |> Enum.flat_map(fn line ->
      case String.split(line, "\t") do
        [status, path] ->
          [%{status: String.trim(status), path: String.trim(path)}]

        [status, old_path, new_path] ->
          old_clean = String.trim(old_path)
          new_clean = String.trim(new_path)

          [
            %{
              status: String.trim(status),
              path: "#{old_clean} -> #{new_clean}",
              raw_paths: [old_clean, new_clean]
            }
          ]

        _ ->
          []
      end
    end)
  end

  defp load_diff_from_artifacts_and_evidence(artifacts, evidence_items) do
    diff_artifact =
      Enum.find(artifacts, fn a ->
        a.artifact_kind == "diff_patch" and is_nil(a.purged_at) and File.regular?(a.storage_path)
      end)

    diff_preview =
      case diff_artifact do
        %ArtifactRecord{storage_path: path} ->
          case File.read(path) do
            {:ok, raw} ->
              capped = Redactor.redact_and_truncate(raw, @max_diff_bytes)

              %{
                content: if(String.trim(capped.content) == "", do: nil, else: capped.content),
                was_truncated: capped.was_truncated or diff_artifact.was_truncated,
                source: :artifact
              }

            _ ->
              %{content: nil, was_truncated: false, source: nil}
          end

        nil ->
          %{content: nil, was_truncated: false, source: nil}
      end

    files_from_evidence =
      evidence_items
      |> Enum.filter(&(&1.evidence_kind == "diff_measurement"))
      |> Enum.flat_map(fn ev ->
        payload = Presentation.decode_json_map(ev.structured_payload_json)

        case payload["changed_files"] || payload["files"] do
          list when is_list(list) ->
            Enum.map(list, fn
              %{"path" => p} = m ->
                entry = %{status: m["status"] || "M", path: p}

                case m["raw_paths"] do
                  raw when is_list(raw) and raw != [] -> Map.put(entry, :raw_paths, raw)
                  _ -> entry
                end

              p when is_binary(p) ->
                %{status: "M", path: p}

              _ ->
                nil
            end)
            |> Enum.reject(&is_nil/1)

          _ ->
            []
        end
      end)

    files_from_patch =
      if files_from_evidence == [] and is_binary(diff_preview.content) do
        extract_files_from_unified_diff(diff_preview.content)
      else
        []
      end

    {Enum.uniq_by(files_from_evidence ++ files_from_patch, & &1.path), diff_preview}
  end

  defp extract_files_from_unified_diff(patch) do
    ~r/^\+\+\+\s+b\/(.+)$/m
    |> Regex.scan(patch)
    |> Enum.map(fn [_, path] -> %{status: "M", path: String.trim(path)} end)
    |> Enum.uniq_by(& &1.path)
  end
end
