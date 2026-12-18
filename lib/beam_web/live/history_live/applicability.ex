defmodule BeamWeb.HistoryLive.Applicability do
  @moduledoc false
  alias BeamWeb.HistoryLive.Filters
  alias Beam.Sandbox.Policy
  alias Beam.Verification.Runner, as: VerificationRunner
  use BeamWeb, :html

  def recompute_show_applicability_and_preview(%{assigns: %{run: nil}} = socket), do: socket

  def recompute_show_applicability_and_preview(socket) do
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
      payload = Filters.decode_json_map(ev.structured_payload_json)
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

  def build_effective_inputs(assigns) do
    if assigns.input_mode == "new_snapshot" do
      name = String.trim(assigns.snapshot_name || "")
      path = String.trim(assigns.snapshot_path || "")
      sha256 = String.trim(assigns.snapshot_sha256 || "")
      notes = String.trim(assigns.snapshot_notes || "")

      snapshot_entry =
        %{
          "kind" => "named_snapshot",
          "name" => if(name == "", do: "unnamed_snapshot", else: name),
          "host_path" => path,
          "path" => path,
          "notes" => notes
        }
        |> Filters.maybe_put_non_blank("sha256", sha256)

      assigns.original_inputs ++ [snapshot_entry]
    else
      assigns.original_inputs
    end
  end

  def default_selected_checks(registered_checks, tasks, evidence_items) do
    registered_names = Enum.map(registered_checks, & &1["name"]) |> Enum.reject(&is_nil/1)
    registered_set = MapSet.new(registered_names)

    used_from_tasks =
      tasks
      |> Enum.map(& &1.check_name)
      |> Enum.reject(&is_nil/1)

    used_from_ev =
      evidence_items
      |> Enum.map(fn ev ->
        Filters.decode_json_map(ev.structured_payload_json)["check_name"]
      end)
      |> Enum.reject(&is_nil/1)

    used =
      (used_from_tasks ++ used_from_ev)
      |> Enum.uniq()
      |> Enum.filter(&MapSet.member?(registered_set, &1))

    if used != [], do: used, else: registered_names
  end

  def extract_selected_checks(params, current_selected) do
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
end
