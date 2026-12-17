defmodule BeamWeb.ReviewLive do
  @moduledoc """
  Run Review & Delivery LiveView (`/runs/:id/review`).

  Implements `IMPLEMENTATION_PLAN.md` §6.3 #5, M7, and M8:
  - Surfaces candidate drift and unmet/expired Critical review alerts immediately
    below the page header (`role="alert"`), and flags any Draft PR or local
    branch delivered for an older commit as outdated.
  - Compares immutable baseline vs. candidate full & short commit SHAs (with
    1-click copy via `RunComponents.sha_badge/1`), shows the run branch
    (`refs/beam/runs/<run_id>`), and displays an explicit
    **`Read-only PR Review — Publish disabled`** banner when `read_only_mode` is
    enabled.
  - Shows changed files summary, accurate per-file write-path compliance
    (handling renames via `raw_paths` and warning when zero write paths are
    reserved), and a bounded redacted diff viewer.
  - Displays the Checks & Evidence Applicability Matrix (highlighting frozen
    reproducer baseline FAIL -> candidate PASS) with live **`Valid`** vs
    **`Invalidated`** badges computed via `Beam.Verification.Runner.evidence_applicability/3`.
  - Surfaces unresolved risks (severity-ordered citations, open
    `accepted_unknown` items, denied/unverified checks) and mandatory
    publication gates from `Beam.Publishing.publish_gates/2`, including
    server-authorized *Record human review* (`Beam.Budget.record_human_critical_review/4`)
    and *Increase Opus budget (+1 turn)* (`Beam.Budget.increase_opus_budget/4`).
  - Offers *Deliver Local Branch* (`Beam.Publishing.deliver_local_branch/4`)
    aligned with the displayed local branch ref and separately authorized
    *Publish Draft PR* (`Beam.Publishing.publish_draft_pr/4`) via a
    focus-trapped confirmation modal (`FocusModal`) bound to `(run_id,
    candidate_commit_sha, composite_binding_digest, target_branch, title,
    request_id)`.
  """

  use BeamWeb, :live_view

  import Ecto.Query

  import BeamWeb.RunComponents,
    only: [
      sha_badge: 1,
      short_sha: 1,
      short_id: 1,
      format_blocker_atom: 1,
      format_reason: 1
    ]

  alias Beam.{Budget, Events, Publishing, Redactor, Repo, Runs}
  alias Beam.Git.{CLI, Safety}
  alias Beam.Schemas.{ArtifactRecord, TaskWriteReservation, Validations}
  alias Beam.Verification.Runner, as: VerificationRunner
  alias BeamWeb.NavHooks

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

  @impl true
  def mount(_params, _session, socket) do
    {:ok,
     socket
     |> assign(:page_title, "Review")
     |> assign(:active_nav, :review)
     |> assign(:run_id, nil)
     |> assign(:run_not_found?, false)
     |> assign(:subscribed_topics, MapSet.new())
     |> assign(:run, nil)
     |> assign(:project, nil)
     |> assign(:tasks, [])
     |> assign(:attempts, [])
     |> assign(:evidence_items, [])
     |> assign(:pending_decisions, [])
     |> assign(:external_actions, [])
     |> assign(:events, [])
     |> assign(:budget_summary, nil)
     |> assign(:gates, nil)
     |> assign(:gate_blocker_groups, %{local: [], remote_only: []})
     |> assign(:evidence_rows, [])
     |> assign(:reproducer_transition, nil)
     |> assign(:changed_files, [])
     |> assign(:reserved_paths, [])
     |> assign(:write_path_compliance, %{
       status: :none,
       label: "No candidate diff",
       violations: [],
       file_statuses: %{}
     })
     |> assign(:diff_preview, %{content: nil, was_truncated: false, source: nil})
     |> assign(:risk_citations, [])
     |> assign(:open_unknowns, [])
     |> assign(:unverified_checks, [])
     |> assign(:composite_binding_digest, nil)
     |> assign(:published_pr, nil)
     |> assign(:restored_pr_id, nil)
     |> assign(:local_branch_delivery, nil)
     |> assign(:branch_defaults_initialized?, false)
     |> assign(:target_branch, "")
     |> assign(:base_branch, "main")
     |> assign(:pr_title, "")
     |> assign(:local_branch_slug, "")
     |> assign(:local_branch_preview, "")
     |> assign(:human_review_note, "")
     |> assign(:show_publish_modal, false)
     |> assign(:human_review_request_id, Validations.uuid7())
     |> assign(:budget_increase_request_id, Validations.uuid7())
     |> assign(:local_branch_request_id, Validations.uuid7())
     |> assign(:publish_pr_request_id, Validations.uuid7())}
  end

  @impl true
  def handle_params(%{"id" => run_id}, _uri, socket) when is_binary(run_id) and run_id != "" do
    reset_defaults? = socket.assigns.run_id != run_id or not socket.assigns.branch_defaults_initialized?

    socket =
      socket
      |> assign(:run_id, run_id)
      |> ensure_run_subscription(run_id)
      |> load_review_state(reset_defaults?: reset_defaults?)

    {:noreply, socket}
  end

  def handle_params(_params, _uri, socket) do
    {:noreply, assign(socket, :run_not_found?, true)}
  end

  # ---------------------------------------------------------------------------
  # Server-Authorized Events
  # ---------------------------------------------------------------------------

  @impl true
  def handle_event("update_publish_form", params, socket) do
    socket =
      socket
      |> apply_publish_form_params(params)
      |> refresh_publish_gates()

    {:noreply, socket}
  end

  def handle_event("update_human_review_note", params, socket) do
    note = Map.get(params, "note", socket.assigns.human_review_note)
    {:noreply, assign(socket, :human_review_note, note)}
  end

  def handle_event("record_human_critical_review", params, socket) do
    operator = socket.assigns.current_operator
    run = socket.assigns.run

    if is_nil(run) do
      {:noreply, put_flash(socket, :error, "Run not found.")}
    else
      candidate_sha =
        non_blank(params["candidate_commit_sha"]) ||
          run.candidate_commit_sha ||
          run.head_commit_sha

      request_id = non_blank(params["request_id"]) || socket.assigns.human_review_request_id
      note = non_blank(params["note"]) || non_blank(socket.assigns.human_review_note) || "Human critical review approved"

      case Budget.record_human_critical_review(
             operator,
             run.id,
             %{
               candidate_commit_sha: candidate_sha,
               request_id: request_id,
               note: note
             }
           ) do
        {:ok, _updated_run} ->
          {:noreply,
           socket
           |> assign(:human_review_request_id, Validations.uuid7())
           |> assign(:human_review_note, "")
           |> put_flash(
             :info,
             "Recorded human Critical review approval for candidate #{short_sha(candidate_sha)}."
           )
           |> load_review_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, reason} ->
          {:noreply,
           socket
           |> put_flash(:error, "Unable to record human Critical review: #{format_reason(reason)}")
           |> load_review_state()
           |> NavHooks.refresh_nav_assigns()}
      end
    end
  end

  def handle_event("increase_opus_budget", params, socket) do
    operator = socket.assigns.current_operator
    run = socket.assigns.run

    if is_nil(run) do
      {:noreply, put_flash(socket, :error, "Run not found.")}
    else
      delta = parse_pos_int(params["delta"], 1)
      request_id = non_blank(params["request_id"]) || socket.assigns.budget_increase_request_id
      reason = non_blank(params["reason"]) || "Operator approved +#{delta} Opus turn from Review"

      case Budget.increase_opus_budget(
             operator,
             run.id,
             %{delta: delta, request_id: request_id, reason: reason}
           ) do
        {:ok, updated_run} ->
          {:noreply,
           socket
           |> assign(:budget_increase_request_id, Validations.uuid7())
           |> put_flash(
             :info,
             "Increased Opus turn allowance by +#{delta} (total allowance: #{updated_run.opus_turn_allowance})."
           )
           |> load_review_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, reason} ->
          {:noreply,
           socket
           |> put_flash(:error, "Unable to increase Opus budget: #{format_reason(reason)}")
           |> load_review_state()
           |> NavHooks.refresh_nav_assigns()}
      end
    end
  end

  def handle_event("deliver_local_branch", params, socket) do
    operator = socket.assigns.current_operator
    run = socket.assigns.run

    if is_nil(run) do
      {:noreply, put_flash(socket, :error, "Run not found.")}
    else
      request_id = non_blank(params["request_id"]) || socket.assigns.local_branch_request_id
      candidate_sha = non_blank(params["candidate_commit_sha"]) || run.candidate_commit_sha

      branch_slug =
        non_blank(params["branch_slug"]) ||
          non_blank(socket.assigns.local_branch_slug) ||
          "run-#{short_id(run.id)}"

      deliver_params = %{
        request_id: request_id,
        candidate_commit_sha: candidate_sha,
        branch_slug: branch_slug
      }

      case Publishing.deliver_local_branch(operator, run.id, deliver_params) do
        {:ok, result} ->
          {:noreply,
           socket
           |> assign(:local_branch_request_id, Validations.uuid7())
           |> put_flash(
             :info,
             "Delivered verified candidate #{short_sha(result.candidate_commit_sha)} to local branch #{result.local_branch}."
           )
           |> load_review_state()
           |> NavHooks.refresh_nav_assigns()}

        {:error, reason} ->
          {:noreply,
           socket
           |> put_flash(:error, "Local branch delivery blocked: #{format_publish_error(reason)}")
           |> load_review_state()
           |> NavHooks.refresh_nav_assigns()}
      end
    end
  end

  def handle_event("open_publish_modal", params, socket) do
    socket =
      socket
      |> maybe_apply_publish_form_params(params)
      |> load_review_state()

    if socket.assigns.gates && socket.assigns.gates.can_publish_draft_pr? do
      {:noreply, assign(socket, :show_publish_modal, true)}
    else
      reason_text =
        case socket.assigns.gates do
          %{writable?: false} ->
            "Publish disabled: this is a read-only PR review run."

          %{checks_valid?: false} ->
            "Publish blocked: verification checks are missing or invalidated for the current candidate commit."

          %{critical_review_satisfied?: false} ->
            "Publish blocked: Critical final review is required for this exact candidate commit."

          %{safety_allowed?: false, safety_decision: sd} ->
            "Remote push blocked by Git.Safety (#{sd.blocker_code}): #{sd.message} Deliver locally to #{socket.assigns.local_branch_preview || sd.local_branch}."

          _ ->
            "Publish gates are not satisfied."
        end

      {:noreply, put_flash(socket, :error, reason_text)}
    end
  end

  def handle_event("close_publish_modal", _params, socket) do
    {:noreply, assign(socket, :show_publish_modal, false)}
  end

  def handle_event("confirm_publish_draft_pr", params, socket) do
    operator = socket.assigns.current_operator
    run = socket.assigns.run

    if is_nil(run) do
      {:noreply, put_flash(socket, :error, "Run not found.")}
    else
      # Always re-read fresh DB state to verify composite_binding_digest before dispatch
      fresh_socket = load_review_state(socket)
      live_digest = fresh_socket.assigns.composite_binding_digest
      submitted_digest = non_blank(params["composite_binding_digest"])

      cond do
        is_binary(submitted_digest) and is_binary(live_digest) and submitted_digest != live_digest ->
          {:noreply,
           fresh_socket
           |> assign(:show_publish_modal, false)
           |> put_flash(
             :error,
             "Publish rejected: evidence composite binding digest drifted since confirmation was opened."
           )}

        true ->
          request_id = non_blank(params["request_id"]) || fresh_socket.assigns.publish_pr_request_id
          target_branch = non_blank(params["target_branch"]) || fresh_socket.assigns.target_branch
          base_branch = non_blank(params["base_branch"]) || fresh_socket.assigns.base_branch
          candidate_sha = non_blank(params["candidate_commit_sha"]) || fresh_socket.assigns.run.candidate_commit_sha
          title = non_blank(params["title"]) || fresh_socket.assigns.pr_title

          publish_params = %{
            request_id: request_id,
            target_branch: target_branch,
            base_branch: base_branch,
            candidate_commit_sha: candidate_sha,
            title: title,
            draft: true
          }

          case Publishing.publish_draft_pr(operator, run.id, publish_params) do
            {:ok, result} ->
              pr = result.pr
              restored? = result[:restored?] == true
              verb = if restored?, do: "Restored existing Draft PR", else: "Published Draft PR"

              {:noreply,
               fresh_socket
               |> assign(:show_publish_modal, false)
               |> assign(:publish_pr_request_id, Validations.uuid7())
               |> assign(:restored_pr_id, if(restored?, do: pr.id, else: nil))
               |> put_flash(:info, "#{verb} ##{pr.number} (#{pr.url}).")
               |> load_review_state()
               |> NavHooks.refresh_nav_assigns()}

            {:error, {:local_branch_only, safety_decision}} ->
              {:noreply,
               fresh_socket
               |> assign(:show_publish_modal, false)
               |> put_flash(
                 :error,
                 "Remote push blocked by safety policy (#{safety_decision.blocker_code}): #{safety_decision.message} Use local branch delivery (#{fresh_socket.assigns.local_branch_preview || safety_decision.local_branch})."
               )
               |> load_review_state()
               |> NavHooks.refresh_nav_assigns()}

            {:error, reason} ->
              {:noreply,
               fresh_socket
               |> assign(:show_publish_modal, false)
               |> put_flash(:error, "Draft PR publication rejected: #{format_publish_error(reason)}")
               |> load_review_state()
               |> NavHooks.refresh_nav_assigns()}
          end
      end
    end
  end

  @impl true
  def handle_info({:run_event, _event}, socket) do
    {:noreply, load_review_state(socket)}
  end

  def handle_info(_other, socket) do
    {:noreply, socket}
  end

  # ---------------------------------------------------------------------------
  # Authoritative State Loading & Gate Computation
  # ---------------------------------------------------------------------------

  defp ensure_run_subscription(socket, run_id) do
    # NavHooks already subscribes connected sockets to Events.approvals_topic/0
    # and Events.runs_index_topic/0; subscribe here only to the scoped run topic.
    if connected?(socket) do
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

  defp load_review_state(socket, opts \\ []) do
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

        {:ok, gates} = Publishing.publish_gates(run.id, target_branch: target_branch, now_utc: now_utc)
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

        reserved_paths = compute_reserved_paths(reservations, state.tasks)

        {changed_files, diff_preview} =
          load_diff_and_changed_files(run, project, artifacts, state.evidence_items)

        write_path_compliance =
          evaluate_write_path_compliance(run, changed_files, reserved_paths, state.events)

        evidence_rows = build_evidence_rows(state.evidence_items, state.tasks, run, project, active_sha, now_utc)
        reproducer_transition = build_reproducer_transition(evidence_rows, run)
        composite_binding_digest = compute_review_composite_digest(evidence_rows, run.candidate_commit_sha)

        risk_citations = build_risk_citations(state.evidence_items)
        open_unknowns = build_open_unknowns(state.tasks, state.evidence_items)
        unverified_checks = build_unverified_checks(state.tasks, state.pending_decisions)

        restored_pr_id = if reset_defaults?, do: nil, else: socket.assigns.restored_pr_id
        published_pr = find_published_pr(state.external_actions, run.candidate_commit_sha, restored_pr_id)
        local_branch_delivery = find_local_branch_delivery(state.events, run.candidate_commit_sha)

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

  defp maybe_apply_publish_form_params(socket, params) when is_map(params) do
    if Enum.any?(~w(target_branch base_branch pr_title), &Map.has_key?(params, &1)) do
      apply_publish_form_params(socket, params)
    else
      socket
    end
  end

  defp maybe_apply_publish_form_params(socket, _params), do: socket

  defp apply_publish_form_params(socket, params) do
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

  defp refresh_publish_gates(socket) do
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
          [%{status: String.trim(status), path: "#{old_clean} -> #{new_clean}", raw_paths: [old_clean, new_clean]}]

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
        payload = decode_json_map(ev.structured_payload_json)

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

  defp compute_reserved_paths(reservations, tasks) do
    from_res = Enum.map(reservations, & &1.path_norm)

    from_tasks =
      tasks
      |> Enum.filter(&(&1.kind == "edit"))
      |> Enum.flat_map(fn t -> decode_json_list(t.write_paths_json) end)
      |> Enum.filter(&is_binary/1)

    (from_res ++ from_tasks)
    |> Enum.uniq()
    |> Enum.sort()
  end

  defp evaluate_write_path_compliance(run, changed_files, reserved_paths, events) do
    violation_events =
      Enum.filter(events, fn ev ->
        ev.event_type in ["path_reservation_violation", "reproducer_tampered"]
      end)

    file_statuses =
      Map.new(changed_files, fn file ->
        paths_to_check = Map.get(file, :raw_paths, [file.path])

        status =
          cond do
            run.read_only_mode ->
              :read_only

            reserved_paths == [] ->
              :unreserved

            Enum.all?(paths_to_check, &path_within_reservations?(&1, reserved_paths)) ->
              :reserved

            true ->
              :out_of_bounds
          end

        {file.path, status}
      end)

    out_of_bounds_files =
      changed_files
      |> Enum.filter(&(Map.get(file_statuses, &1.path) == :out_of_bounds))
      |> Enum.map(& &1.path)

    cond do
      run.read_only_mode ->
        %{
          status: :read_only,
          label: "Read-only review (0 writable paths)",
          violations: [],
          file_statuses: file_statuses
        }

      violation_events != [] or out_of_bounds_files != [] ->
        event_notes = Enum.map(violation_events, &"event: #{&1.event_type}")

        %{
          status: :violation,
          label: "Write-path violation detected",
          violations: out_of_bounds_files ++ event_notes,
          file_statuses: file_statuses
        }

      changed_files == [] ->
        %{
          status: :none,
          label: "No candidate edits yet",
          violations: [],
          file_statuses: file_statuses
        }

      reserved_paths == [] ->
        %{
          status: :warn,
          label: "No write reservations",
          violations: [],
          file_statuses: file_statuses
        }

      true ->
        %{
          status: :compliant,
          label: "All changed files within reserved write paths",
          violations: [],
          file_statuses: file_statuses
        }
    end
  end

  defp path_within_reservations?(path, reserved_paths) do
    norm = String.trim_leading(path, "./")

    Enum.any?(reserved_paths, fn res ->
      res == "." or norm == res or String.starts_with?(norm, res <> "/")
    end)
  end

  # ---------------------------------------------------------------------------
  # Evidence Matrix, Reproducer Highlight & Unresolved Risks Helpers
  # ---------------------------------------------------------------------------

  defp build_evidence_rows(evidence_items, tasks, run, project, active_sha, now_utc) do
    tasks_by_id = Map.new(tasks, &{&1.id, &1})

    evidence_items
    |> Enum.filter(fn ev ->
      ev.evidence_kind in ["reproduction_failure", "verification_check", "reviewer_verdict", "diff_measurement"]
    end)
    |> Enum.map(fn ev ->
      task = Map.get(tasks_by_id, ev.task_id)
      payload = decode_json_map(ev.structured_payload_json)
      check_name = payload["check_name"] || (task && task.check_name) || ev.source_ref

      applicability =
        VerificationRunner.evidence_applicability(ev, project,
          run: run,
          commit_sha: active_sha,
          now_utc: now_utc,
          check_name: check_name
        )

      {applicable?, invalidation_reason} =
        case applicability do
          :applicable -> {true, nil}
          {:invalidated, reason} -> {false, Atom.to_string(reason)}
        end

      stage =
        cond do
          ev.evidence_kind == "reproduction_failure" -> :baseline
          ev.commit_sha == run.base_commit_sha and run.candidate_commit_sha != run.base_commit_sha -> :baseline
          true -> :candidate
        end

      %{
        evidence: ev,
        task: task,
        check_name: check_name,
        stage: stage,
        applicable?: applicable?,
        invalidation_reason: invalidation_reason,
        is_reproducer?:
          ev.evidence_kind == "reproduction_failure" or
            (is_binary(run.frozen_reproducer_digest) and
               ev.frozen_reproducer_digest == run.frozen_reproducer_digest)
      }
    end)
  end

  defp build_reproducer_transition(evidence_rows, run) do
    baseline =
      Enum.find(evidence_rows, fn row ->
        row.evidence.evidence_kind == "reproduction_failure" and row.evidence.commit_sha == run.base_commit_sha
      end)

    candidate =
      evidence_rows
      |> Enum.reverse()
      |> Enum.find(fn row ->
        row.evidence.evidence_kind == "verification_check" and
          is_binary(run.candidate_commit_sha) and
          row.evidence.commit_sha == run.candidate_commit_sha and
          (is_nil(run.frozen_reproducer_digest) or
             row.evidence.frozen_reproducer_digest == run.frozen_reproducer_digest)
      end)

    if baseline || candidate do
      %{
        frozen_digest: run.frozen_reproducer_digest,
        baseline: baseline,
        candidate: candidate,
        verified_fix?:
          baseline != nil and candidate != nil and
            baseline.evidence.assertions_passed == false and
            candidate.evidence.assertions_passed == true and
            candidate.applicable?
      }
    else
      nil
    end
  end

  defp compute_review_composite_digest(_rows, nil), do: nil

  defp compute_review_composite_digest(evidence_rows, candidate_sha) do
    valid_digests =
      evidence_rows
      |> Enum.filter(fn row ->
        row.evidence.evidence_kind == "verification_check" and
          row.evidence.commit_sha == candidate_sha and
          row.evidence.assertions_passed == true and
          row.applicable?
      end)
      |> Enum.map(& &1.evidence.composite_binding_digest)
      |> Enum.uniq()
      |> Enum.sort()

    case valid_digests do
      [] -> nil
      [single] -> single
      many -> Validations.sha256_hex(Enum.join(many, ":"))
    end
  end

  defp build_risk_citations(evidence_items) do
    evidence_items
    |> Enum.filter(fn ev ->
      ev.evidence_kind in ["investigation_finding", "reviewer_verdict", "diff_measurement"]
    end)
    |> Enum.map(fn ev ->
      payload = decode_json_map(ev.structured_payload_json)
      severity = resolve_severity(payload["severity"], ev.certainty)

      %{
        evidence: ev,
        severity: severity,
        rank: severity_rank(severity)
      }
    end)
    |> Enum.sort_by(fn item -> {item.rank, item.evidence.source_ref} end)
  end

  defp resolve_severity(raw, certainty) do
    case raw && String.downcase(to_string(raw)) do
      s when s in ["critical", "high", "medium", "low", "info"] ->
        s

      _ ->
        case certainty do
          "disputed" -> "high"
          "unknown" -> "medium"
          _ -> "low"
        end
    end
  end

  defp severity_rank("critical"), do: 0
  defp severity_rank("high"), do: 1
  defp severity_rank("medium"), do: 2
  defp severity_rank("low"), do: 3
  defp severity_rank(_), do: 4

  defp build_open_unknowns(tasks, evidence_items) do
    task_unknowns =
      tasks
      |> Enum.filter(&(&1.finding_status == "accepted_unknown"))
      |> Enum.map(fn t ->
        %{
          kind: :task,
          title: t.logical_key,
          detail: t.objective,
          status: t.finding_status
        }
      end)

    ev_unknowns =
      evidence_items
      |> Enum.filter(&(&1.certainty == "unknown"))
      |> Enum.map(fn ev ->
        %{
          kind: :evidence,
          title: ev.source_ref,
          detail: ev.uncertainty_notes || ev.summary_redacted,
          status: "unknown"
        }
      end)

    task_unknowns ++ ev_unknowns
  end

  defp build_unverified_checks(tasks, pending_decisions) do
    unverified_tasks =
      tasks
      |> Enum.filter(fn t ->
        t.finding_status == "unverified" or t.status in ["blocked", "awaiting_approval", "failed"]
      end)
      |> Enum.map(fn t ->
        %{
          source: :task,
          label: t.check_name || t.logical_key,
          status: "#{t.status} / #{t.finding_status}",
          detail: t.objective
        }
      end)

    blocked_or_denied_decisions =
      pending_decisions
      |> Enum.filter(&(&1.status in ["denied", "expired", "blocked_no_override", "pending"]))
      |> Enum.map(fn d ->
        %{
          source: :decision,
          label: d.check_name || d.decision_kind,
          status: d.status,
          detail: d.blocker_remediation || d.exact_operation
        }
      end)

    unverified_tasks ++ blocked_or_denied_decisions
  end

  defp find_published_pr(external_actions, candidate_sha, restored_pr_id) do
    matching =
      external_actions
      |> Enum.filter(&(&1.action_kind == "git_create_pr" and &1.status == "succeeded"))
      |> Enum.sort_by(
        fn ea ->
          ts = ea.completed_at || ea.updated_at || ea.inserted_at
          if match?(%DateTime{}, ts), do: DateTime.to_unix(ts, :microsecond), else: 0
        end,
        :desc
      )

    selected =
      (is_binary(candidate_sha) and Enum.find(matching, &(&1.candidate_commit_sha == candidate_sha))) ||
        List.first(matching)

    case selected do
      nil ->
        nil

      ea ->
        params = decode_json_map(ea.target_params_json)
        head_sha = params["head_sha"] || ea.candidate_commit_sha
        outdated? = is_binary(candidate_sha) and is_binary(head_sha) and head_sha != candidate_sha

        %{
          id: params["pr_id"],
          number: params["pr_number"],
          url: ea.external_ref || params["pr_url"],
          head_branch: params["remote_branch"] || params["head_branch"],
          base_branch: params["base_branch"],
          head_sha: head_sha,
          outdated?: outdated?,
          restored?:
            not is_nil(ea.reconciled_at) or
              (is_binary(restored_pr_id) and params["pr_id"] == restored_pr_id),
          idempotency_key: ea.idempotency_key
        }
    end
  end

  defp find_local_branch_delivery(events, candidate_sha) do
    events
    |> Enum.reverse()
    |> Enum.find(&(&1.event_type == "local_branch_delivered"))
    |> case do
      nil ->
        nil

      ev ->
        payload = decode_json_map(ev.payload_json)
        delivered_sha = payload["candidate_commit_sha"]
        outdated? = is_binary(candidate_sha) and is_binary(delivered_sha) and delivered_sha != candidate_sha

        %{
          local_branch: payload["local_branch"],
          run_branch: payload["run_branch"],
          candidate_commit_sha: delivered_sha,
          outdated?: outdated?
        }
    end
  end

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  @impl true
  def render(assigns) do
    ~H"""
    <.page_header>
      Run Review &amp; Delivery
      <:subtitle>
        <%= if @run && @project do %>
          {@project.name} · Run <span class="font-mono text-slate-900">{short_id(@run.id)}</span> · {@run.goal}
        <% else %>
          Compare baseline vs. candidate commits, verify evidence applicability, and authorize delivery.
        <% end %>
      </:subtitle>
      <:actions>
        <%= if @run do %>
          <.link
            navigate={"/runs/#{@run.id}"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            Current Run
          </.link>
          <.link
            navigate={"/runs/#{@run.id}/permissions"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            Permissions
          </.link>
          <.link
            navigate={"/history/#{@run.id}"}
            class="inline-flex items-center rounded-md border border-slate-300 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50"
          >
            History
          </.link>
        <% end %>
      </:actions>
    </.page_header>

    <%= if @run_not_found? or is_nil(@run) do %>
      <.card>
        <p class="text-sm font-medium text-rose-800">
          Run <span class="font-mono">{@run_id}</span> was not found.
        </p>
        <p class="mt-2 text-sm text-slate-600">
          <.link navigate={~p"/history"} class="underline hover:text-slate-900">
            Browse Run History
          </.link>
        </p>
      </.card>
    <% else %>
      <% invalidated_evidence? = Enum.any?(@evidence_rows, &(not &1.applicable?)) %>
      <% checks_blocked_alert? = (not @run.read_only_mode and not @gates.checks_valid?) or (@run.read_only_mode and invalidated_evidence?) %>
      <% critical_review_unmet? = @gates.critical_review_required? and not @gates.critical_review_satisfied? %>
      <% show_top_gate_alert? = checks_blocked_alert? or critical_review_unmet? %>

      <div class="space-y-6">
        <%!-- High-Contrast Top Alert for Candidate Drift or Unmet/Expired Critical Review --%>
        <div
          :if={show_top_gate_alert?}
          id="review-gate-alert-banner"
          role="alert"
          class="rounded-xl border border-rose-300 bg-rose-50 px-5 py-4 text-sm text-rose-950 shadow-xs"
        >
          <div class="flex flex-wrap items-start justify-between gap-3">
            <div class="space-y-1">
              <div class="flex flex-wrap items-center gap-2">
                <span class="font-semibold">
                  <%= cond do %>
                    <% invalidated_evidence? and critical_review_unmet? -> %>
                      Candidate drift &amp; unmet Critical review — publication blocked
                    <% invalidated_evidence? -> %>
                      Candidate commit drift detected — verification checks invalidated
                    <% critical_review_unmet? -> %>
                      Critical final review required before delivery
                    <% true -> %>
                      Verification checks incomplete — delivery gated
                  <% end %>
                </span>
                <.status_badge tone={:danger}>Action required</.status_badge>
              </div>
              <p :if={checks_blocked_alert?} class="text-xs text-rose-900">
                <%= cond do %>
                  <% invalidated_evidence? -> %>
                    Recorded verification evidence no longer matches active commit
                    <code class="font-mono font-semibold">{short_sha(@run.candidate_commit_sha || @run.head_commit_sha)}</code>
                    or current project policy. Re-run required checks before delivering.
                  <% not @gates.has_candidate? -> %>
                    No candidate commit has been promoted yet. Delivery actions stay disabled until verification passes on a candidate commit.
                  <% true -> %>
                    Required verification checks are missing or failing for candidate
                    <code class="font-mono font-semibold">{short_sha(@run.candidate_commit_sha)}</code>.
                <% end %>
              </p>
              <p :if={critical_review_unmet?} class="text-xs text-rose-900">
                <%= if @budget_summary && @budget_summary.opus_turns_remaining == 0 do %>
                  Critical review is unmet or expired with <strong>0 Opus turns remaining</strong> for candidate
                  <code class="font-mono font-semibold">{short_sha(@run.candidate_commit_sha || @run.head_commit_sha)}</code>.
                  Record an explicit human Critical review or grant +1 Opus turn below.
                <% else %>
                  Critical final review is required for exact candidate
                  <code class="font-mono font-semibold">{short_sha(@run.candidate_commit_sha || @run.head_commit_sha)}</code>
                  before delivery.
                <% end %>
              </p>
            </div>
            <a
              href="#publish-gates-section"
              class="inline-flex shrink-0 items-center rounded-md border border-rose-300 bg-white px-3 py-1.5 text-xs font-medium text-rose-900 transition-[background-color,transform] duration-150 ease-out hover:bg-rose-100 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-rose-900"
            >
              Jump to Publication Gates &darr;
            </a>
          </div>
        </div>

        <%!-- Read-Only PR Review Banner --%>
        <div
          :if={@run.read_only_mode}
          id="read-only-pr-banner"
          role="status"
          class="rounded-xl border border-sky-300 bg-sky-50 px-5 py-3.5 text-sm text-sky-950"
        >
          <div class="flex flex-wrap items-center justify-between gap-2">
            <span class="font-semibold">Read-only PR Review — Publish disabled</span>
            <.status_badge tone={:info}>read_only_mode</.status_badge>
          </div>
          <p class="mt-1 text-xs text-sky-900">
            This run inspects pinned PR commits read-only. Local branch delivery, remote pushes, and Draft PR publication are disabled.
          </p>
        </div>

        <%!-- Published / Restored / Outdated Draft PR Identity Banner --%>
        <div
          :if={@published_pr}
          id="published-pr-banner"
          class={[
            "rounded-xl border px-5 py-4 text-sm",
            @published_pr.outdated? && "border-amber-300 bg-amber-50 text-amber-950",
            not @published_pr.outdated? && "border-emerald-300 bg-emerald-50 text-emerald-950"
          ]}
        >
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex flex-wrap items-center gap-2">
              <span class="font-semibold">
                Draft PR #{@published_pr.number}
              </span>
              <%= if @published_pr.outdated? do %>
                <.status_badge tone={:warn}>
                  Outdated — published for older commit {short_sha(@published_pr.head_sha)}
                </.status_badge>
              <% else %>
                <.status_badge tone={:ok}>
                  <%= if @published_pr.restored? do %>
                    Restored idempotently
                  <% else %>
                    Published
                  <% end %>
                </.status_badge>
              <% end %>
            </div>
            <a
              id="published-pr-link"
              href={@published_pr.url}
              target="_blank"
              rel="noopener noreferrer"
              class={[
                "font-mono text-xs font-medium underline",
                @published_pr.outdated? && "text-amber-950 hover:text-amber-800",
                not @published_pr.outdated? && "text-emerald-900 hover:text-emerald-700"
              ]}
            >
              {@published_pr.url}
            </a>
          </div>
          <p :if={@published_pr.outdated?} class="mt-1.5 text-xs text-amber-900">
            This Draft PR reflects older commit
            <code class="font-mono font-semibold">{short_sha(@published_pr.head_sha)}</code>,
            not the active candidate
            <code class="font-mono font-semibold">{short_sha(@run.candidate_commit_sha)}</code>.
          </p>
          <div class="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1.5 font-mono text-xs">
            <span>Branch: {@published_pr.head_branch}</span>
            <span class="inline-flex items-center gap-1.5">
              <span>Published commit:</span>
              <.sha_badge id="published-pr-head-sha" sha={@published_pr.head_sha} />
            </span>
          </div>
        </div>

        <%!-- Local Branch Delivery Banner --%>
        <div
          :if={@local_branch_delivery}
          id="local-branch-delivered-banner"
          class={[
            "rounded-xl border px-5 py-3.5 text-sm",
            @local_branch_delivery.outdated? && "border-amber-300 bg-amber-50 text-amber-950",
            not @local_branch_delivery.outdated? && "border-slate-300 bg-slate-50 text-slate-900"
          ]}
        >
          <div class="flex flex-wrap items-center justify-between gap-2">
            <span class="font-semibold">Local Branch Delivered</span>
            <%= if @local_branch_delivery.outdated? do %>
              <.status_badge tone={:warn}>
                Outdated — delivered for older commit {short_sha(@local_branch_delivery.candidate_commit_sha)}
              </.status_badge>
            <% else %>
              <.status_badge tone={:ok}>local_branch</.status_badge>
            <% end %>
          </div>
          <div class="mt-1.5 flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-xs text-slate-700">
            <span>Local ref: {@local_branch_delivery.local_branch}</span>
            <span class="inline-flex items-center gap-1.5">
              <span>Candidate SHA:</span>
              <.sha_badge
                id="local-branch-delivered-sha"
                sha={@local_branch_delivery.candidate_commit_sha}
              />
            </span>
          </div>
        </div>

        <%!-- Baseline vs. Candidate Summary Card --%>
        <div id="commit-comparison-card">
          <.card>
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <h2 class="text-sm font-semibold text-slate-950">Baseline vs. Candidate Commits</h2>
                <div class="flex flex-wrap items-center gap-2">
                  <.status_badge tone={risk_tone(@run.risk_category)}>
                    Risk: {@run.risk_category}
                  </.status_badge>
                  <.status_badge tone={:neutral}>
                    Mode: {@run.mode}
                  </.status_badge>
                </div>
              </div>
            </:header>

            <dl class="grid gap-4 text-xs sm:grid-cols-3">
              <div class="rounded-lg border border-slate-200 bg-slate-50/70 p-3">
                <dt class="font-medium text-slate-600">Baseline Commit</dt>
                <dd class="mt-1.5">
                  <.sha_badge
                    id={"review-base-sha-#{@run.id}"}
                    sha={@run.base_commit_sha}
                    show_full={true}
                  />
                </dd>
              </div>

              <div class="rounded-lg border border-slate-200 bg-slate-50/70 p-3">
                <dt class="font-medium text-slate-600">
                  <%= if @run.read_only_mode, do: "PR Head Commit", else: "Candidate Commit" %>
                </dt>
                <% display_cand = @run.candidate_commit_sha || if(@run.read_only_mode, do: @run.head_commit_sha, else: nil) %>
                <%= if display_cand do %>
                  <dd class="mt-1.5">
                    <.sha_badge
                      id={"review-cand-sha-#{@run.id}"}
                      sha={display_cand}
                      show_full={true}
                    />
                  </dd>
                <% else %>
                  <dd class="mt-1 text-sm font-medium text-amber-800">No candidate promoted yet</dd>
                <% end %>
              </div>

              <div class="rounded-lg border border-slate-200 bg-slate-50/70 p-3">
                <dt class="font-medium text-slate-600">Run Branch</dt>
                <dd class="mt-1 break-all font-mono text-xs font-semibold text-slate-900">
                  {@run.run_branch || "None (read-only PR review)"}
                </dd>
                <dd :if={@run.frozen_reproducer_digest} class="mt-2 flex flex-wrap items-center gap-1.5 text-[11px] text-slate-600">
                  <span class="font-medium">Frozen reproducer:</span>
                  <.sha_badge
                    id={"review-frozen-reproducer-#{@run.id}"}
                    sha={@run.frozen_reproducer_digest}
                  />
                </dd>
              </div>
            </dl>
          </.card>
        </div>

        <%!-- Checks & Evidence Applicability Matrix --%>
        <section id="checks-matrix-section" class="space-y-3">
          <.card>
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 class="text-sm font-semibold text-slate-950">
                    Checks &amp; Evidence Applicability Matrix
                  </h2>
                  <p class="text-xs text-slate-600">
                    Compares baseline vs. candidate verification runs and flags drift against the active candidate commit, inputs, check definition, environment, and policy version.
                  </p>
                </div>
                <.status_badge tone={if(@gates.checks_valid?, do: :ok, else: :danger)}>
                  <%= if @gates.checks_valid?, do: "Candidate checks Valid", else: "Checks Invalidated / Incomplete" %>
                </.status_badge>
              </div>
            </:header>

            <%!-- Frozen Reproducer Baseline FAIL -> Candidate PASS Highlight --%>
            <div
              :if={@reproducer_transition}
              id="frozen-reproducer-banner"
              class={[
                "mb-4 rounded-lg border p-3.5 text-sm",
                @reproducer_transition.verified_fix? && "border-emerald-300 bg-emerald-50/70 text-emerald-950",
                not @reproducer_transition.verified_fix? && "border-amber-300 bg-amber-50/70 text-amber-950"
              ]}
            >
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="font-semibold">
                  Frozen Reproducer Verification
                  <span class="ml-2 font-mono text-xs">
                    <%= if @reproducer_transition.baseline && @reproducer_transition.baseline.evidence.assertions_passed == false do %>
                      Baseline FAIL
                    <% else %>
                      Baseline recorded
                    <% end %>
                    &rarr;
                    <%= cond do %>
                      <% @reproducer_transition.candidate && @reproducer_transition.candidate.evidence.assertions_passed == true -> %>
                        Candidate PASS
                      <% @reproducer_transition.candidate && @reproducer_transition.candidate.evidence.assertions_passed == false -> %>
                        Candidate FAIL
                      <% true -> %>
                        Candidate Pending
                    <% end %>
                  </span>
                </div>
                <.status_badge tone={if(@reproducer_transition.verified_fix?, do: :ok, else: :warn)}>
                  <%= if @reproducer_transition.verified_fix?, do: "Valid", else: "Unverified / Invalidated" %>
                </.status_badge>
              </div>
              <p :if={@reproducer_transition.frozen_digest} class="mt-1 break-all font-mono text-[11px] opacity-85">
                frozen_reproducer_digest: {@reproducer_transition.frozen_digest}
              </p>
            </div>

            <%= if @evidence_rows == [] do %>
              <p class="text-sm text-slate-600">No verification or reproducer evidence recorded yet.</p>
            <% else %>
              <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                  <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                    <tr>
                      <th scope="col" class="px-3 py-2">Check / Kind</th>
                      <th scope="col" class="px-3 py-2">Stage</th>
                      <th scope="col" class="px-3 py-2">Commit SHA</th>
                      <th scope="col" class="px-3 py-2">Result</th>
                      <th scope="col" class="px-3 py-2">Applicability</th>
                      <th scope="col" class="px-3 py-2">Summary</th>
                    </tr>
                  </thead>
                  <tbody class="divide-y divide-slate-200 bg-white">
                    <%= for row <- @evidence_rows do %>
                      <tr id={"evidence-row-#{row.evidence.id}"} class="align-top">
                        <td class="px-3 py-2.5">
                          <div class="font-medium text-slate-900">{row.check_name}</div>
                          <div class="font-mono text-[11px] text-slate-600">
                            {row.evidence.evidence_kind}
                          </div>
                        </td>
                        <td class="whitespace-nowrap px-3 py-2.5">
                          <.status_badge tone={if(row.stage == :baseline, do: :neutral, else: :info)}>
                            {row.stage}
                          </.status_badge>
                        </td>
                        <td class="px-3 py-2.5">
                          <.sha_badge
                            id={"review-evidence-sha-#{row.evidence.id}"}
                            sha={row.evidence.commit_sha}
                          />
                        </td>
                        <td class="whitespace-nowrap px-3 py-2.5">
                          <%= case row.evidence.assertions_passed do %>
                            <% true -> %>
                              <.status_badge tone={:ok}>PASS</.status_badge>
                            <% false -> %>
                              <.status_badge tone={:danger}>FAIL</.status_badge>
                            <% nil -> %>
                              <.status_badge tone={:neutral}>{row.evidence.certainty}</.status_badge>
                          <% end %>
                        </td>
                        <td class="px-3 py-2.5">
                          <%= if row.applicable? do %>
                            <.status_badge tone={:ok}>Valid</.status_badge>
                          <% else %>
                            <div class="space-y-1">
                              <.status_badge tone={:danger}>Invalidated</.status_badge>
                              <div class="text-[11px] font-medium text-rose-800">
                                {format_blocker_atom(row.invalidation_reason)}
                              </div>
                              <div class="font-mono text-[10px] text-rose-700">
                                {row.invalidation_reason}
                              </div>
                            </div>
                          <% end %>
                        </td>
                        <td class="max-w-sm px-3 py-2.5 text-slate-700">
                          <p class="break-words">{row.evidence.summary_redacted}</p>
                        </td>
                      </tr>
                    <% end %>
                  </tbody>
                </table>
              </div>
            <% end %>
          </.card>
        </section>

        <%!-- Changed Files, Write-Path Compliance & Bounded Redacted Diff --%>
        <section id="diff-section" class="space-y-3">
          <.card>
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 class="text-sm font-semibold text-slate-950">
                    Changed Files &amp; Bounded Redacted Diff
                  </h2>
                  <p class="text-xs text-slate-600">
                    Write-path compliance verified against
                    <code class="font-mono text-[11px] text-slate-800">task_write_reservations</code>.
                  </p>
                </div>
                <.status_badge tone={compliance_tone(@write_path_compliance.status)}>
                  {@write_path_compliance.label}
                </.status_badge>
              </div>
            </:header>

            <div class="space-y-4">
              <div
                :if={@write_path_compliance.violations != []}
                class="rounded-md border border-rose-300 bg-rose-50 p-3 text-xs text-rose-900"
              >
                <span class="font-semibold">Violations:</span>
                {Enum.join(@write_path_compliance.violations, ", ")}
              </div>

              <div
                :if={@write_path_compliance.status == :warn}
                id="unreserved-write-paths-warning"
                class="rounded-md border border-amber-300 bg-amber-50 p-3 text-xs text-amber-950"
              >
                <span class="font-semibold">No write reservations recorded:</span>
                Changed files were detected without matching edit-task path reservations. Inspect each modified file carefully before delivery.
              </div>

              <div :if={@reserved_paths != []} class="text-xs text-slate-600">
                <span class="font-medium text-slate-700">Reserved write paths:</span>
                <span class="ml-1 break-all font-mono">{Enum.join(@reserved_paths, ", ")}</span>
              </div>

              <%= if @changed_files == [] do %>
                <p class="text-sm text-slate-600">No changed files detected between baseline and candidate.</p>
              <% else %>
                <div class="overflow-x-auto rounded-lg border border-slate-200">
                  <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                    <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wider text-slate-600">
                      <tr>
                        <th scope="col" class="px-3 py-2">Change</th>
                        <th scope="col" class="px-3 py-2">Path</th>
                        <th scope="col" class="px-3 py-2">Write Reservation</th>
                      </tr>
                    </thead>
                    <tbody class="divide-y divide-slate-200 bg-white">
                      <%= for file <- @changed_files do %>
                        <% file_compliance = Map.get(@write_path_compliance.file_statuses, file.path, :unreserved) %>
                        <tr>
                          <td class="whitespace-nowrap px-3 py-2 font-mono font-semibold text-slate-800">
                            {file.status}
                          </td>
                          <td class="break-all px-3 py-2 font-mono text-slate-900">{file.path}</td>
                          <td class="whitespace-nowrap px-3 py-2">
                            <%= case file_compliance do %>
                              <% :read_only -> %>
                                <.status_badge tone={:info}>read-only PR</.status_badge>
                              <% :reserved -> %>
                                <.status_badge tone={:ok}>Reserved</.status_badge>
                              <% :unreserved -> %>
                                <.status_badge tone={:warn}>Unreserved</.status_badge>
                              <% :out_of_bounds -> %>
                                <.status_badge tone={:danger}>Out of bounds</.status_badge>
                            <% end %>
                          </td>
                        </tr>
                      <% end %>
                    </tbody>
                  </table>
                </div>
              <% end %>

              <div :if={@diff_preview.content} class="space-y-1.5">
                <div class="flex items-center justify-between text-xs text-slate-600">
                  <span class="font-medium text-slate-700">Bounded Redacted Diff</span>
                  <span :if={@diff_preview.was_truncated} class="font-mono text-amber-800">
                    Truncated to bounded preview limit
                  </span>
                </div>
                <pre
                  id="bounded-diff-viewer"
                  class="max-h-96 overflow-auto rounded-lg border border-slate-200 bg-slate-950 p-3.5 font-mono text-xs leading-relaxed text-slate-100"
                >{@diff_preview.content}</pre>
              </div>
            </div>
          </.card>
        </section>

        <%!-- Unresolved Risks & Mandatory Publication Gates --%>
        <div class="grid gap-6 lg:grid-cols-2">
          <%!-- Unresolved Risks --%>
          <section id="unresolved-risks-section">
            <.card>
              <:header>
                <div class="flex items-center justify-between gap-2">
                  <h2 class="text-sm font-semibold text-slate-950">Unresolved Risks &amp; Citations</h2>
                  <.status_badge tone={if(@open_unknowns == [] and @unverified_checks == [], do: :ok, else: :warn)}>
                    {length(@open_unknowns)} unknown · {length(@unverified_checks)} unverified
                  </.status_badge>
                </div>
              </:header>

              <div class="space-y-4 text-xs">
                <div>
                  <h3 class="font-semibold uppercase tracking-wide text-slate-600">
                    Severity-Ordered Citations
                  </h3>
                  <%= if @risk_citations == [] do %>
                    <p class="mt-1 text-slate-600">No investigation findings or reviewer citations recorded.</p>
                  <% else %>
                    <ul class="mt-2 space-y-2">
                      <%= for item <- @risk_citations do %>
                        <li class="rounded-md border border-slate-200 bg-slate-50 p-2.5">
                          <div class="flex flex-wrap items-center justify-between gap-2">
                            <span class="break-all font-mono font-semibold text-slate-900">
                              {item.evidence.source_ref}
                            </span>
                            <.status_badge tone={severity_tone(item.severity)}>
                              {item.severity} · {item.evidence.certainty}
                            </.status_badge>
                          </div>
                          <p class="mt-1 break-words text-slate-800">{item.evidence.summary_redacted}</p>
                          <p :if={non_blank(item.evidence.uncertainty_notes)} class="mt-1 break-words text-amber-900">
                            Uncertainty: {item.evidence.uncertainty_notes}
                          </p>
                        </li>
                      <% end %>
                    </ul>
                  <% end %>
                </div>

                <div>
                  <h3 class="font-semibold uppercase tracking-wide text-slate-600">
                    Open Unknown Items (<code class="font-mono text-[11px] normal-case">accepted_unknown</code>)
                  </h3>
                  <%= if @open_unknowns == [] do %>
                    <p class="mt-1 text-slate-600">None.</p>
                  <% else %>
                    <ul class="mt-2 space-y-1.5">
                      <%= for item <- @open_unknowns do %>
                        <li class="rounded-md border border-amber-200 bg-amber-50/70 p-2 text-amber-950">
                          <span class="font-mono font-semibold">{item.title}</span>: {item.detail}
                        </li>
                      <% end %>
                    </ul>
                  <% end %>
                </div>

                <div>
                  <h3 class="font-semibold uppercase tracking-wide text-slate-600">
                    Denied / Blocked / Unverified Checks
                  </h3>
                  <%= if @unverified_checks == [] do %>
                    <p class="mt-1 text-slate-600">None.</p>
                  <% else %>
                    <ul class="mt-2 space-y-1.5">
                      <%= for item <- @unverified_checks do %>
                        <li class="rounded-md border border-rose-200 bg-rose-50/70 p-2 text-rose-950">
                          <span class="font-mono font-semibold">{item.label}</span>
                          <span class="ml-1 font-mono text-[11px]">({item.status})</span>
                          <p class="mt-0.5 text-rose-900">{item.detail}</p>
                        </li>
                      <% end %>
                    </ul>
                  <% end %>
                </div>
              </div>
            </.card>
          </section>

          <%!-- Mandatory Publication Gates & Critical Review Controls --%>
          <section id="publish-gates-section">
            <.card>
              <:header>
                <div class="flex items-center justify-between gap-2">
                  <h2 class="text-sm font-semibold text-slate-950">Mandatory Publication Gates</h2>
                  <.status_badge tone={if(@gates.can_publish_draft_pr?, do: :ok, else: :warn)}>
                    <%= if @gates.can_publish_draft_pr?, do: "All Draft PR Gates Passed", else: "Gated" %>
                  </.status_badge>
                </div>
              </:header>

              <ul class="divide-y divide-slate-200 text-xs">
                <li class="flex items-center justify-between gap-3 py-2.5">
                  <div>
                    <div class="font-medium text-slate-900">1. Writable Run Mode</div>
                    <div class="text-slate-600">PR reviews stay strictly read-only.</div>
                  </div>
                  <.status_badge tone={if(@gates.writable?, do: :ok, else: :danger)}>
                    <%= if @gates.writable?, do: "Writable", else: "Read-only" %>
                  </.status_badge>
                </li>

                <li class="flex items-center justify-between gap-3 py-2.5">
                  <div>
                    <div class="font-medium text-slate-900">2. Required Checks Valid for Exact Candidate</div>
                    <div class="text-slate-600">
                      <%= if @gates.checks_valid? do %>
                        {length(@gates.valid_evidence_ids)} valid check(s) bound to {short_sha(@gates.candidate_commit_sha)}.
                      <% else %>
                        Valid candidate verification required before delivery or publish.
                      <% end %>
                    </div>
                  </div>
                  <.status_badge tone={if(@gates.checks_valid?, do: :ok, else: :danger)}>
                    <%= if @gates.checks_valid?, do: "Valid", else: "Invalidated" %>
                  </.status_badge>
                </li>

                <li class="space-y-2.5 py-2.5">
                  <div class="flex items-center justify-between gap-3">
                    <div>
                      <div class="font-medium text-slate-900">3. Critical Final Review Gate</div>
                      <div class="text-slate-600">
                        <%= cond do %>
                          <% not @gates.critical_review_required? -> %>
                            Not required for {@run.risk_category} risk tier.
                          <% @run.opus_final_review_candidate_sha == @run.candidate_commit_sha and is_binary(@run.candidate_commit_sha) -> %>
                            Opus final review verified for exact candidate {short_sha(@run.candidate_commit_sha)}.
                          <% @run.human_critical_review_candidate_sha == @run.candidate_commit_sha and is_binary(@run.candidate_commit_sha) -> %>
                            Human Critical review recorded for exact candidate {short_sha(@run.candidate_commit_sha)}.
                          <% true -> %>
                            Required for exact candidate commit.
                            <%= if @budget_summary do %>
                              Opus turns: {@budget_summary.opus_turns_spent} spent / {@budget_summary.opus_turn_allowance} allowance ({@budget_summary.opus_turns_remaining} remaining).
                            <% end %>
                        <% end %>
                      </div>
                    </div>
                    <.status_badge tone={if(@gates.critical_review_satisfied?, do: :ok, else: :danger)}>
                      <%= if @gates.critical_review_satisfied?, do: "Satisfied", else: "Required" %>
                    </.status_badge>
                  </div>

                  <%!-- Server-Authorized Critical Review Actions --%>
                  <div
                    :if={@gates.critical_review_required? and not @gates.critical_review_satisfied?}
                    id="critical-review-controls"
                    class="space-y-2.5 rounded-lg border border-amber-300 bg-amber-50/70 p-3"
                  >
                    <p class="text-xs text-amber-950">
                      <%= if @budget_summary && @budget_summary.opus_turns_remaining == 0 do %>
                        Opus review expired or unavailable with <strong>0 Opus turns remaining</strong>. Record an explicit human Critical review for this candidate or increase Opus budget (+1 turn).
                      <% else %>
                        Critical review is pending for exact candidate commit. You may record an explicit human Critical review or grant +1 Opus turn.
                      <% end %>
                    </p>

                    <form
                      id="human-critical-review-form"
                      phx-change="update_human_review_note"
                      phx-submit="record_human_critical_review"
                      class="space-y-2"
                    >
                      <input
                        type="hidden"
                        name="candidate_commit_sha"
                        value={@run.candidate_commit_sha || @run.head_commit_sha || ""}
                      />
                      <input type="hidden" name="request_id" value={@human_review_request_id} />

                      <div>
                        <label
                          for="human-review-note"
                          class="block text-xs font-medium text-slate-700"
                        >
                          Human Critical review note (optional)
                        </label>
                        <input
                          id="human-review-note"
                          type="text"
                          name="note"
                          value={@human_review_note}
                          phx-debounce="200"
                          placeholder="Verified diff, checks, and risk citations"
                          class="beam-field mt-1 text-xs"
                        />
                      </div>

                      <div class="flex flex-wrap items-center gap-2">
                        <.button
                          id="record-human-review-btn"
                          type="submit"
                          phx-disable-with="Recording..."
                          class="px-3 py-1.5 text-xs"
                        >
                          Record human review
                        </.button>

                        <.button
                          id="increase-opus-budget-btn"
                          type="button"
                          variant={:secondary}
                          phx-click="increase_opus_budget"
                          phx-disable-with="Updating..."
                          phx-value-delta="1"
                          phx-value-request_id={@budget_increase_request_id}
                          class="px-3 py-1.5 text-xs"
                        >
                          Increase Opus budget (+1 turn)
                        </.button>
                      </div>
                    </form>
                  </div>
                </li>

                <li class="space-y-2 py-2.5">
                  <div class="flex items-center justify-between gap-3">
                    <div>
                      <div class="font-medium text-slate-900">
                        4. Pre-Push Production Safety (<code class="font-mono text-[11px]">Git.Safety</code>)
                      </div>
                      <div class="text-slate-600">
                        pr_automation_reaches_prod =
                        <code class="font-mono font-semibold text-slate-900">
                          {@gates.safety_decision.pr_automation_reaches_prod}
                        </code>
                      </div>
                    </div>
                    <.status_badge tone={if(@gates.safety_allowed?, do: :ok, else: :warn)}>
                      <%= if @gates.safety_allowed?, do: "Remote Draft PR Allowed", else: "Local Branch Only" %>
                    </.status_badge>
                  </div>

                  <div
                    :if={not @gates.safety_allowed?}
                    id="safety-local-fallback-banner"
                    class="rounded-md border border-amber-300 bg-amber-50 p-2.5 text-xs text-amber-950"
                  >
                    <div class="font-semibold">
                      Remote push blocked ({@gates.safety_decision.blocker_code}) — Local branch fallback active
                    </div>
                    <p class="mt-0.5">{@gates.safety_decision.message}</p>
                    <p :if={@gates.safety_decision.remediation} class="mt-1 text-amber-900">
                      {@gates.safety_decision.remediation}
                    </p>
                    <p :if={@local_branch_preview != ""} class="mt-1 break-all font-mono text-[11px]">
                      Safe local branch: {@local_branch_preview}
                    </p>
                  </div>
                </li>
              </ul>
            </.card>
          </section>
        </div>

        <%!-- Delivery Actions: Local Branch & Separately Authorized Draft PR --%>
        <section id="delivery-actions-section">
          <.card>
            <:header>
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 class="text-sm font-semibold text-slate-950">Delivery Actions</h2>
                  <p class="text-xs text-slate-600">
                    Deliver locally to a safe Git branch or separately authorize one idempotent Draft Pull Request.
                  </p>
                </div>
                <div :if={@composite_binding_digest} class="flex items-center gap-1.5 text-xs text-slate-600">
                  <span>Composite digest:</span>
                  <.sha_badge id="review-composite-digest" sha={@composite_binding_digest} />
                </div>
              </div>
            </:header>

            <div class="space-y-4">
              <%= if @run.read_only_mode do %>
                <p id="read-only-delivery-note" class="text-xs text-slate-600">
                  Draft PR creation fields are hidden because this run is a read-only PR review. No local or remote branch mutations are permitted.
                </p>
              <% else %>
                <form
                  id="publish-draft-pr-form"
                  phx-change="update_publish_form"
                  phx-submit="open_publish_modal"
                  class="grid gap-3 sm:grid-cols-3"
                >
                  <div>
                    <label for="publish-target-branch" class="block text-xs font-medium text-slate-700">
                      Target draft branch
                    </label>
                    <input
                      id="publish-target-branch"
                      type="text"
                      name="target_branch"
                      value={@target_branch}
                      phx-debounce="250"
                      class="beam-field beam-field-mono mt-1"
                    />
                  </div>
                  <div>
                    <label for="publish-base-branch" class="block text-xs font-medium text-slate-700">
                      Base branch
                    </label>
                    <input
                      id="publish-base-branch"
                      type="text"
                      name="base_branch"
                      value={@base_branch}
                      phx-debounce="250"
                      class="beam-field beam-field-mono mt-1"
                    />
                  </div>
                  <div>
                    <label for="publish-pr-title" class="block text-xs font-medium text-slate-700">
                      Draft PR title
                    </label>
                    <input
                      id="publish-pr-title"
                      type="text"
                      name="pr_title"
                      value={@pr_title}
                      phx-debounce="250"
                      class="beam-field mt-1 text-xs"
                    />
                  </div>
                </form>

                <p class="text-xs text-slate-600">
                  Local branch delivery target:
                  <code id="local-branch-target-preview" class="break-all font-mono font-medium text-slate-900">
                    {@local_branch_preview}
                  </code>
                </p>
              <% end %>

              <div class="space-y-2.5 border-t border-slate-200 pt-3">
                <div class="flex flex-wrap items-center gap-3">
                  <.button
                    id="deliver-local-branch-btn"
                    variant={:secondary}
                    disabled={not @gates.can_deliver_local_branch?}
                    phx-click="deliver_local_branch"
                    phx-disable-with="Delivering..."
                    phx-value-candidate_commit_sha={@run.candidate_commit_sha || ""}
                    phx-value-branch_slug={@local_branch_slug}
                    phx-value-request_id={@local_branch_request_id}
                  >
                    Deliver Local Branch
                  </.button>

                  <.button
                    id="open-publish-modal-btn"
                    disabled={not @gates.can_publish_draft_pr?}
                    phx-click="open_publish_modal"
                    phx-disable-with="Opening..."
                  >
                    Publish Draft PR
                  </.button>
                </div>

                <div
                  :if={@gate_blocker_groups.local != [] or @gate_blocker_groups.remote_only != []}
                  id="delivery-gate-blockers"
                  class="space-y-1 text-xs text-slate-600"
                >
                  <div :if={@gate_blocker_groups.local != []}>
                    <span class="font-semibold text-slate-800">Local Branch &amp; Draft PR blocked:</span>
                    <span>{Enum.join(@gate_blocker_groups.local, "; ")}</span>
                  </div>
                  <div :if={@gate_blocker_groups.remote_only != []}>
                    <span class="font-semibold text-slate-800">
                      <%= if @gate_blocker_groups.local == [] do %>
                        Local Branch ready · Draft PR blocked:
                      <% else %>
                        Draft PR additionally blocked:
                      <% end %>
                    </span>
                    <span>{Enum.join(@gate_blocker_groups.remote_only, "; ")}</span>
                  </div>
                </div>
              </div>
            </div>
          </.card>
        </section>

        <%!-- Explicit Draft PR Confirmation Modal (FocusModal + .beam-modal-panel) --%>
        <div
          :if={@show_publish_modal}
          id="publish-pr-modal"
          phx-hook="FocusModal"
          data-close-event="close_publish_modal"
          role="dialog"
          aria-modal="true"
          aria-labelledby="publish-pr-modal-title"
          class="fixed inset-0 z-50 flex items-center justify-center p-4"
        >
          <div
            id="publish-pr-modal-backdrop"
            phx-click="close_publish_modal"
            class="fixed inset-0 bg-slate-950/50"
            aria-hidden="true"
          />

          <div class="beam-modal-panel relative z-10 w-full max-w-xl rounded-xl border border-slate-200 bg-white p-6 shadow-xl">
            <div class="flex items-start justify-between gap-3">
              <div>
                <h3 id="publish-pr-modal-title" class="text-base font-semibold text-slate-950">
                  Authorize Draft PR Publication
                </h3>
                <p class="mt-1 text-xs text-slate-600">
                  This separate confirmation binds publication to the exact Draft PR title, candidate commit, verification digest, target branch, and request ID below.
                </p>
              </div>
              <button
                id="publish-pr-modal-close-btn"
                type="button"
                data-modal-close
                phx-click="close_publish_modal"
                aria-label="Close modal"
                class="rounded-md p-1 text-slate-600 transition-[background-color,color] duration-150 hover:bg-slate-100 hover:text-slate-950 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
              >
                <svg class="h-4 w-4" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
                  <path stroke-linecap="round" d="M4 4l8 8M12 4l-8 8" />
                </svg>
              </button>
            </div>

            <dl class="mt-4 space-y-2.5 rounded-lg border border-slate-200 bg-slate-50 p-3.5 text-xs">
              <div>
                <dt class="font-medium text-slate-600">Draft PR Title</dt>
                <dd id="publish-pr-modal-pr-title" class="mt-0.5 break-words text-sm font-semibold text-slate-950">
                  {non_blank(@pr_title) || "—"}
                </dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Run ID</dt>
                <dd class="font-mono text-slate-900">{@run.id}</dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Candidate Commit SHA</dt>
                <dd class="select-all break-all font-mono text-slate-900">
                  {@run.candidate_commit_sha}
                </dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Composite Binding Digest</dt>
                <dd class="select-all break-all font-mono text-slate-900">
                  {@composite_binding_digest || "—"}
                </dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Target Branch &rarr; Base Branch</dt>
                <dd class="break-all font-mono text-slate-900">{@target_branch} &rarr; {@base_branch}</dd>
              </div>
              <div>
                <dt class="font-medium text-slate-600">Request ID (Idempotent Dedup)</dt>
                <dd class="break-all font-mono text-slate-700">{@publish_pr_request_id}</dd>
              </div>
            </dl>

            <div class="mt-5 flex items-center justify-end gap-2">
              <.button
                id="publish-pr-modal-cancel-btn"
                variant={:secondary}
                phx-click="close_publish_modal"
                data-autofocus
              >
                Cancel
              </.button>
              <.button
                id="confirm-publish-draft-pr-btn"
                phx-click="confirm_publish_draft_pr"
                phx-disable-with="Publishing..."
                phx-value-run_id={@run.id}
                phx-value-candidate_commit_sha={@run.candidate_commit_sha || ""}
                phx-value-composite_binding_digest={@composite_binding_digest || ""}
                phx-value-target_branch={@target_branch}
                phx-value-base_branch={@base_branch}
                phx-value-title={@pr_title}
                phx-value-request_id={@publish_pr_request_id}
              >
                Confirm &amp; Publish Draft PR
              </.button>
            </div>
          </div>
        </div>
      </div>
    <% end %>
    """
  end

  # ---------------------------------------------------------------------------
  # Formatting Helpers
  # ---------------------------------------------------------------------------

  defp risk_tone("critical"), do: :danger
  defp risk_tone("complex"), do: :warn
  defp risk_tone(_), do: :neutral

  defp severity_tone("critical"), do: :danger
  defp severity_tone("high"), do: :danger
  defp severity_tone("medium"), do: :warn
  defp severity_tone(_), do: :neutral

  defp compliance_tone(:compliant), do: :ok
  defp compliance_tone(:read_only), do: :info
  defp compliance_tone(:warn), do: :warn
  defp compliance_tone(:violation), do: :danger
  defp compliance_tone(_), do: :neutral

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

  defp parse_pos_int(val, _default) when is_integer(val) and val > 0, do: val

  defp parse_pos_int(val, default) when is_binary(val) do
    case Integer.parse(String.trim(val)) do
      {n, ""} when n > 0 -> n
      _ -> default
    end
  end

  defp parse_pos_int(_, default), do: default

  defp format_publish_error(:read_only_review_run),
    do: "Run is in read-only PR review mode (publish disabled)."

  defp format_publish_error(:no_candidate_commit),
    do: "No promoted candidate commit exists yet."

  defp format_publish_error(:candidate_commit_mismatch),
    do: "Candidate commit changed since this view loaded."

  defp format_publish_error(:verification_checks_not_valid),
    do: "Required verification checks are missing or invalidated for the active candidate commit."

  defp format_publish_error(:critical_review_required),
    do: "Critical final review (Opus or explicit human sign-off) is required for this exact candidate."

  defp format_publish_error({:local_branch_only, safety_decision}),
    do: "Remote push blocked (#{safety_decision.blocker_code}); deliver locally to #{safety_decision.local_branch}."

  defp format_publish_error(other), do: format_reason(other)
end
