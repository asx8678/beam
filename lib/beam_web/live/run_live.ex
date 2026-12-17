defmodule BeamWeb.RunLive do
  @moduledoc """
  Current Run LiveView (`/runs/:id`, §6.3 #3).

  Implements:
  - Subscribe-first PubSub mount (`"run:\#{run_id}"`, `"approvals:pending"`,
    `"runs:index"`) with monotonic `last_applied_seq` tracking and missed-event
    catch-up via `Beam.Runs.list_events_since/3` (full DB snapshot reload
    when gap > 100 or on remount).
  - Pinned Blocker & Next-Action Banner fixed above BOTH `?view=list` and
    `?view=graph` views with concrete blockers, direct actions, and
    Independent Checks Continuing While Waiting.
  - Live Telemetry & Budget Strip (active planner, requested vs. active effort,
    Effort Mismatch Alert with zero silent Opus spend, worker pool / scaling /
    backpressure, risk & Opus turn budget with escalation reasons, reported
    credits by model + outstanding estimates + Delayed-Metering Uncertainty).
  - Task List (`?view=list`) with dedicated `Dependencies` column + additive
    topological DAG Graph toggle (`?view=graph`).
  - Task Inspector Drawer (`?task=:task_id`) displaying objective, deliverable,
    `input_refs`, write reservations or `read-only · 0 writable paths`,
    attempts (`superseded` tag), structured evidence citations, and bounded
    redacted artifacts.
  - Server-authorized, `(run_id, request_id)`-deduplicated run controls.
  """

  use BeamWeb, :live_view

  import Ecto.Query

  alias Beam.{Approvals, Auth, Budget, Events, Redactor, Repo, Runs, Scheduler}

  alias Beam.Schemas.{
    ArtifactRecord,
    CreditLedgerEntry,
    Run,
    RunEvent,
    TaskWriteReservation,
    Validations
  }

  alias BeamWeb.{NavHooks, RunComponents}

  @max_incremental_gap 100
  @artifact_preview_bytes 4_096
  @default_events_limit 50

  # ---------------------------------------------------------------------------
  # Mount & URL Params
  # ---------------------------------------------------------------------------

  @impl true
  def mount(%{"id" => run_id}, _session, socket) do
    # Subscribe BEFORE reading SQLite snapshot so events emitted during the read
    # window are never missed (§2.3). NavHooks already manages approvals/runs_index topics.
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run_id))
    end

    case load_full_run_assigns(run_id) do
      {:ok, run_assigns} ->
        socket =
          socket
          |> assign(:page_title, "Run #{RunComponents.short_sha(run_id)}")
          |> assign(:active_nav, :current_run)
          |> assign(:view_mode, "list")
          |> assign(:selected_task_id, nil)
          |> assign(:selected_task, nil)
          |> assign(:selected_task_artifacts, [])
          |> assign(:show_snapshot_form, false)
          |> assign(:show_all_events, false)
          |> assign(:correction_note, "")
          |> assign(:snapshot_form, %{"name" => "", "source_ref" => "", "notes" => ""})
          |> assign(:control_request_ids, fresh_control_request_ids())
          |> apply_run_assigns(run_assigns)

        {:ok, socket}

      {:error, :run_not_found} ->
        {:ok,
         socket
         |> put_flash(:error, "Run not found.")
         |> push_navigate(to: ~p"/runs/new")}
    end
  end

  @impl true
  def handle_params(params, _uri, socket) do
    view_mode = if Map.get(params, "view") == "graph", do: "graph", else: "list"
    task_param = Map.get(params, "task")

    {:noreply,
     socket
     |> assign(:view_mode, view_mode)
     |> select_task_by_param(task_param)}
  end

  # ---------------------------------------------------------------------------
  # PubSub Handlers & Reconnect / Missed-Event Catch-Up (§2.3)
  # ---------------------------------------------------------------------------

  @impl true
  def handle_info({:run_event, %RunEvent{run_id: event_run_id, seq: seq} = event}, socket) do
    run_id = socket.assigns.run.id
    last_seq = socket.assigns.last_applied_seq

    cond do
      event_run_id != run_id ->
        {:noreply, socket}

      seq <= last_seq ->
        # Already reflected in snapshot or applied — drop cleanly with 0 duplicates.
        {:noreply, socket}

      seq == last_seq + 1 ->
        {:noreply, apply_incremental_events(socket, [event])}

      seq - last_seq <= @max_incremental_gap ->
        missed = Runs.list_events_since(run_id, last_seq, 200)
        events_to_apply = merge_unique_events(missed, [event])
        {:noreply, apply_incremental_events(socket, events_to_apply)}

      true ->
        # Gap > 100: perform authoritative full snapshot reload from SQLite.
        {:noreply, reload_full_snapshot(socket)}
    end
  end

  def handle_info({:approvals_updated, info}, socket) do
    if is_map(info) and info[:run_id] == socket.assigns.run.id do
      {:noreply, reload_full_snapshot(socket)}
    else
      {:noreply, socket}
    end
  end

  def handle_info(_other, socket), do: {:noreply, socket}

  # ---------------------------------------------------------------------------
  # Server-Authorized Run Control Events (Deduplicated by (run_id, request_id))
  # ---------------------------------------------------------------------------

  @impl true
  def handle_event("update_correction_form", params, socket) do
    corr = Map.get(params, "correction", params)
    note = corr |> Map.get("note", "") |> to_string()
    {:noreply, assign(socket, :correction_note, note)}
  end

  def handle_event("update_snapshot_form", params, socket) do
    snap = Map.get(params, "snapshot", params)

    updated = %{
      "name" => snap |> Map.get("name", "") |> to_string(),
      "source_ref" => snap |> Map.get("source_ref", "") |> to_string(),
      "notes" => snap |> Map.get("notes", "") |> to_string()
    }

    {:noreply, assign(socket, :snapshot_form, updated)}
  end

  def handle_event("toggle_all_events", _params, socket) do
    {:noreply, assign(socket, :show_all_events, not socket.assigns.show_all_events)}
  end

  def handle_event("queue_correction", params, socket) do
    run = socket.assigns.run
    corr = Map.get(params, "correction", params)
    raw_note = corr |> Map.get("note", "") |> to_string()
    note = String.trim(raw_note)
    req_id = extract_request_id(corr, socket, :queue_correction)

    if note == "" do
      {:noreply,
       socket
       |> assign(:correction_note, raw_note)
       |> put_flash(:error, "Enter a correction note before queueing.")}
    else
      cmd_params = %{
        based_on_revision: run.current_plan_revision,
        note: note,
        request_id: req_id
      }

      case Runs.queue_correction(run.id, cmd_params, socket.assigns.current_operator) do
        {:ok, _res} ->
          {:noreply,
           socket
           |> rotate_request_id(:queue_correction)
           |> assign(:correction_note, "")
           |> reload_full_snapshot()
           |> put_flash(
             :info,
             "Correction queued against plan revision r#{run.current_plan_revision} for the next planner boundary."
           )}

        {:error, {:stale_plan_revision, info}} ->
          {:noreply,
           socket
           |> assign(:correction_note, raw_note)
           |> reload_full_snapshot()
           |> put_flash(
             :error,
             "Plan revision advanced (expected r#{info.expected}, submitted r#{info.provided}). Reloaded latest revision."
           )}

        {:error, reason} ->
          {:noreply,
           socket
           |> assign(:correction_note, raw_note)
           |> put_flash(:error, "Could not queue correction: #{RunComponents.format_reason(reason)}")}
      end
    end
  end

  def handle_event("pause_run", params, socket) do
    run = socket.assigns.run
    req_id = extract_request_id(params, socket, :pause_run)

    case Runs.pause_run(run.id, %{request_id: req_id}, socket.assigns.current_operator) do
      {:ok, _updated} ->
        {:noreply,
         socket
         |> rotate_request_id(:pause_run)
         |> reload_full_snapshot()
         |> put_flash(:info, "Paused new task claims. In-flight workers will finish cleanly.")}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Could not pause run: #{RunComponents.format_reason(reason)}")}
    end
  end

  def handle_event("resume_run", params, socket) do
    run = socket.assigns.run
    req_id = extract_request_id(params, socket, :resume_run)

    case Runs.resume_run(run.id, %{request_id: req_id}, socket.assigns.current_operator) do
      {:ok, _updated} ->
        {:noreply,
         socket
         |> rotate_request_id(:resume_run)
         |> reload_full_snapshot()
         |> put_flash(:info, "Resumed run task admissions.")}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Could not resume run: #{RunComponents.format_reason(reason)}")}
    end
  end

  def handle_event("cancel_run", params, socket) do
    run = socket.assigns.run
    req_id = extract_request_id(params, socket, :cancel_run)

    case Runs.cancel_run(
           run.id,
           %{request_id: req_id, reason: "Cancelled by operator from RunLive"},
           socket.assigns.current_operator
         ) do
      {:ok, _updated} ->
        {:noreply,
         socket
         |> rotate_request_id(:cancel_run)
         |> reload_full_snapshot()
         |> put_flash(:info, "Run cancelled and active run slot released.")}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Could not cancel run: #{RunComponents.format_reason(reason)}")}
    end
  end

  def handle_event("toggle_snapshot_form", _params, socket) do
    {:noreply, assign(socket, :show_snapshot_form, not socket.assigns.show_snapshot_form)}
  end

  def handle_event("attach_snapshot", params, socket) do
    run = socket.assigns.run
    snap = Map.get(params, "snapshot", params)
    raw_name = snap |> Map.get("name", "") |> to_string()
    raw_ref = snap |> Map.get("source_ref", "") |> to_string()
    raw_notes = snap |> Map.get("notes", "") |> to_string()
    name = String.trim(raw_name)
    source_ref = String.trim(raw_ref)
    notes = String.trim(raw_notes)
    req_id = extract_request_id(snap, socket, :attach_snapshot)
    submitted_form = %{"name" => raw_name, "source_ref" => raw_ref, "notes" => raw_notes}

    if name == "" and source_ref == "" do
      {:noreply,
       socket
       |> assign(:snapshot_form, submitted_form)
       |> put_flash(:error, "Provide a snapshot name or reference path.")}
    else
      payload = %{
        "kind" => "imported_snapshot",
        "name" => if(name == "", do: "sanitized-snapshot", else: name),
        "source_ref" => if(source_ref == "", do: "snapshot://local/#{name}", else: source_ref),
        "notes" => notes,
        "request_id" => req_id
      }

      case Runs.attach_snapshot(run.id, payload, socket.assigns.current_operator) do
        {:ok, _updated} ->
          {:noreply,
           socket
           |> rotate_request_id(:attach_snapshot)
           |> assign(:show_snapshot_form, false)
           |> assign(:snapshot_form, %{"name" => "", "source_ref" => "", "notes" => ""})
           |> reload_full_snapshot()
           |> put_flash(:info, "Attached sanitized snapshot to run data sources.")}

        {:error, reason} ->
          {:noreply,
           socket
           |> assign(:snapshot_form, submitted_form)
           |> put_flash(:error, "Could not attach snapshot: #{RunComponents.format_reason(reason)}")}
      end
    end
  end

  def handle_event("record_human_critical_review", params, socket) do
    run = socket.assigns.run
    candidate_sha = run.candidate_commit_sha
    confirmed_sha = Map.get(params, "candidate_commit_sha") || Map.get(params, "confirm_candidate_sha")
    req_id = extract_request_id(params, socket, :human_critical_review)
    note = params |> Map.get("note", "") |> to_string() |> String.trim()

    cond do
      not is_binary(candidate_sha) or candidate_sha == "" ->
        {:noreply,
         put_flash(
           socket,
           :error,
           "No candidate commit is ready for Critical sign-off yet. Open Review & Deliver to inspect changes and checks."
         )}

      confirmed_sha != candidate_sha ->
        {:noreply,
         put_flash(
           socket,
           :error,
           "Critical review sign-off requires inspecting diffs and confirming commit #{RunComponents.short_sha(candidate_sha)} on Review & Deliver."
         )}

      true ->
        final_note =
          if note == "",
            do: "Human critical review confirmed for #{RunComponents.short_sha(candidate_sha)}",
            else: note

        case Budget.record_human_critical_review(
               run.id,
               %{candidate_commit_sha: candidate_sha, request_id: req_id, note: final_note},
               socket.assigns.current_operator
             ) do
          {:ok, _updated} ->
            {:noreply,
             socket
             |> rotate_request_id(:human_critical_review)
             |> reload_full_snapshot()
             |> put_flash(
               :info,
               "Recorded human Critical review bound to commit #{RunComponents.short_sha(candidate_sha)}."
             )}

          {:error, reason} ->
            {:noreply,
             put_flash(socket, :error, "Could not record human review: #{RunComponents.format_reason(reason)}")}
        end
    end
  end

  def handle_event("increase_opus_budget", params, socket) do
    run = socket.assigns.run
    req_id = extract_request_id(params, socket, :increase_opus_budget)

    case Budget.increase_opus_budget(
           run.id,
           %{delta: 1, request_id: req_id, reason: "Operator approved +1 Opus turn from RunLive"},
           socket.assigns.current_operator
         ) do
      {:ok, updated} ->
        {:noreply,
         socket
         |> rotate_request_id(:increase_opus_budget)
         |> reload_full_snapshot()
         |> put_flash(
           :info,
           "Increased Opus turn allowance to #{updated.opus_turn_allowance} (+1 turn)."
         )}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Could not increase Opus budget: #{RunComponents.format_reason(reason)}")}
    end
  end

  def handle_event("resolve_effort_mismatch", params, socket) do
    run = socket.assigns.run
    operator = socket.assigns.current_operator
    req_id = extract_request_id(params, socket, :resolve_effort_mismatch)

    pending_effort_decision =
      Enum.find(socket.assigns.pending_decisions, fn d ->
        d.status == "pending" and d.decision_kind == "effort_mismatch_fallback"
      end)

    result =
      if pending_effort_decision do
        Approvals.decide(
          operator,
          pending_effort_decision.id,
          :approve_once,
          %{
            request_id: req_id,
            expected_binding_digest: pending_effort_decision.request_binding_digest,
            expected_policy_version: pending_effort_decision.policy_version,
            decision_note: "Resolved effort mismatch without silent Opus spend"
          }
        )
      else
        Auth.authorize!(operator, :resolve_effort_mismatch, {:run, run.id})

        Runs.queue_correction(
          run.id,
          %{
            based_on_revision: run.current_plan_revision,
            note: "Operator acknowledged ACP effort mismatch; continue under verified Haiku standard policy (0 silent Opus spend).",
            request_id: req_id
          },
          operator
        )
      end

    case result do
      {:ok, _} ->
        {:noreply,
         socket
         |> rotate_request_id(:resolve_effort_mismatch)
         |> reload_full_snapshot()
         |> put_flash(:info, "Effort mismatch resolution recorded (zero silent Opus spend).")}

      {:error, reason} ->
        {:noreply,
         put_flash(socket, :error, "Could not resolve effort mismatch: #{RunComponents.format_reason(reason)}")}
    end
  end

  # ---------------------------------------------------------------------------
  # Render
  # ---------------------------------------------------------------------------

  @impl true
  def render(assigns) do
    ~H"""
    <div id="run-live-root" data-run-id={@run.id} data-last-applied-seq={@last_applied_seq}>
      <.page_header>
        <div class="flex flex-wrap items-center gap-2.5">
          <span>{@project.name}</span>
          <RunComponents.status_badge status={@run.status} kind={:run} />
          <RunComponents.risk_badge
            risk={@run.risk_category}
            reason={clean_backticks(@run.risk_reason)}
            reclassified={@risk_reclassified?}
          />
          <span
            :if={@run.read_only_mode}
            class="rounded-full border border-sky-300 bg-sky-50 px-2.5 py-0.5 font-mono text-[11px] font-semibold text-sky-900"
          >
            Read-only PR Review
          </span>
        </div>
        <:subtitle>
          <span class="text-slate-800">{@run.goal}</span>
          <span class="mt-1.5 flex flex-wrap items-center gap-2 text-xs text-slate-600">
            <RunComponents.sha_badge id="run-header-base-sha" sha={@run.base_commit_sha} label="base" />
            <RunComponents.sha_badge id="run-header-head-sha" sha={@run.head_commit_sha} label="head" />
            <RunComponents.sha_badge
              :if={@run.candidate_commit_sha}
              id="run-header-candidate-sha"
              sha={@run.candidate_commit_sha}
              label="candidate"
            />
            <span class="font-mono text-[11px] text-slate-600 tabular-nums">
              rev r{@run.current_plan_revision} · seq #{@last_applied_seq}
            </span>
            <span
              :if={is_integer(@run.time_limit_sec) or not is_nil(@run.deadline_at)}
              id="run-deadline-meta"
              class="font-mono text-[11px] text-slate-600 tabular-nums"
            >
              Limit: {format_duration_sec(@run.time_limit_sec)}
              <span :if={@run.deadline_at}>
                · Deadline: {RunComponents.format_utc(@run.deadline_at)}
              </span>
            </span>
          </span>
          <span
            :if={(is_binary(@run.pr_url) and @run.pr_url != "") or (is_binary(@run.pr_ref) and @run.pr_ref != "")}
            id="run-pr-meta"
            class="mt-1.5 flex flex-wrap items-center gap-2 text-xs text-slate-600"
          >
            <span :if={is_binary(@run.pr_url) and @run.pr_url != ""} class="inline-flex flex-wrap items-center gap-1">
              <span class="font-semibold text-slate-700">PR:</span>
              <%= if safe_http_url?(@run.pr_url) do %>
                <a
                  href={@run.pr_url}
                  target="_blank"
                  rel="noopener noreferrer"
                  class="break-all font-mono text-[11px] text-sky-900 underline decoration-sky-300 underline-offset-2 hover:text-sky-950"
                >
                  {@run.pr_url}
                </a>
              <% else %>
                <code class="break-all rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-800">
                  {@run.pr_url}
                </code>
              <% end %>
            </span>
            <span :if={is_binary(@run.pr_ref) and @run.pr_ref != ""} class="inline-flex items-center gap-1">
              <span class="font-semibold text-slate-700">PR ref:</span>
              <code class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-800">
                {@run.pr_ref}
              </code>
            </span>
          </span>
        </:subtitle>
        <:actions>
          <.link
            navigate={~p"/runs/#{@run.id}/permissions"}
            class="rounded-md border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-800 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
          >
            Permissions ({@run_pending_decisions_count})
          </.link>
          <.link
            navigate={~p"/runs/#{@run.id}/review"}
            class="rounded-md bg-slate-950 px-3 py-1.5 text-xs font-medium text-white transition-[background-color,transform] duration-150 ease-out hover:bg-slate-800 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
          >
            Review &amp; Deliver &rarr;
          </.link>
        </:actions>
      </.page_header>

      <!-- Pinned Blocker & Next-Action Banner: ALWAYS fixed above BOTH ?view=list and ?view=graph -->
      <RunComponents.blocker_banner
        id="pinned-blocker-banner"
        blockers={@blockers}
        continuing_tasks={@continuing_tasks}
        run_id={@run.id}
        view_mode={@view_mode}
        run_terminal?={@run_terminal?}
        has_permission_blockers?={@has_permission_blockers?}
        class="mb-5"
      />

      <!-- Live Telemetry & Budget Strip -->
      <section
        id="telemetry-budget-strip"
        aria-label="Live telemetry and budget"
        class="mb-5 grid gap-3.5 md:grid-cols-2 xl:grid-cols-4"
      >
        <!-- 1. Planner & Effort -->
        <div class="rounded-xl border border-slate-200 bg-white p-4 shadow-xs">
          <div class="flex items-center justify-between gap-2">
            <span class="text-[11px] font-semibold uppercase tracking-wide text-slate-600">
              Active Planner
            </span>
            <span class="rounded bg-slate-100 px-2 py-0.5 font-mono text-xs font-semibold text-slate-900">
              {RunComponents.planner_label(@run.active_planner)}
            </span>
          </div>

          <dl class="mt-2.5 space-y-1 text-xs">
            <div class="flex items-center justify-between gap-2">
              <dt class="text-slate-600">Effort (req &rarr; active)</dt>
              <dd class="font-mono font-medium text-slate-900">
                {@run.requested_effort} &rarr; {@run.active_effort}
              </dd>
            </div>
            <div class="flex items-center justify-between gap-2">
              <dt class="text-slate-600">Fallback Policy</dt>
              <dd class="font-mono text-[11px] text-slate-700">{@run.effort_fallback_policy}</dd>
            </div>
          </dl>

          <div
            :if={@effort_mismatch}
            id="effort-mismatch-alert"
            role="alert"
            class="mt-3 rounded-lg border border-amber-300 bg-amber-50 p-2.5 text-xs text-amber-950"
          >
            <div class="font-semibold">Effort Mismatch Alert · Zero silent Opus spend</div>
            <p class="mt-0.5 leading-snug text-amber-900">
              <%= if @has_pending_effort_decision? do %>
                Action required in pinned blocker banner above. Zero silent Opus spend occurred.
              <% else %>
                {@effort_mismatch["message"] ||
                  "Requested effort (#{@effort_mismatch["requested_effort"] || @run.requested_effort}) could not be verified on active ACP session. Zero silent Opus spend occurred."}
              <% end %>
            </p>
            <p
              :if={is_binary(@effort_mismatch["badge"]) and @effort_mismatch["badge"] != ""}
              class="mt-1 inline-block rounded bg-amber-200/80 px-1.5 py-0.5 font-mono text-[11px] font-semibold text-amber-950"
            >
              {@effort_mismatch["badge"]}
            </p>
          </div>
        </div>

        <!-- 2. Worker Pool & Adaptive Scaling -->
        <div class="rounded-xl border border-slate-200 bg-white p-4 shadow-xs">
          <div class="flex items-center justify-between gap-2">
            <span class="text-[11px] font-semibold uppercase tracking-wide text-slate-600">
              Workers &amp; Scaling
            </span>
            <RunComponents.status_badge
              status={if @run.pause_new_work, do: "paused", else: to_string(@scheduler_status.backpressure_state)}
              kind={:generic}
            />
          </div>

          <div class="mt-2.5 flex items-baseline gap-1.5 font-mono tabular-nums">
            <span class="text-lg font-bold text-slate-950">{@worker_metrics.active}</span>
            <span class="text-xs text-slate-600" aria-hidden="true">/</span>
            <span class="text-sm font-semibold text-slate-700">{@worker_metrics.requested}</span>
            <span class="text-xs text-slate-600">
              (cap {@scheduler_status.admission_limit})
            </span>
          </div>
          <p class="text-[11px] text-slate-600">Active / Requested (Admission Cap)</p>

          <dl class="mt-2.5 space-y-1 border-t border-slate-100 pt-2 text-xs">
            <div class="flex items-center justify-between">
              <dt class="text-slate-600">Queued tasks</dt>
              <dd class="font-mono font-semibold text-slate-900 tabular-nums">
                {@worker_metrics.queued}
              </dd>
            </div>
            <div class="flex items-center justify-between">
              <dt class="text-slate-600">Verify slot reserved</dt>
              <dd class="font-mono text-slate-700 tabular-nums">
                {@scheduler_status.reserved_verify_slots}
              </dd>
            </div>
          </dl>
        </div>

        <!-- 3. Risk & Opus Turn Budget -->
        <div class="rounded-xl border border-slate-200 bg-white p-4 shadow-xs">
          <div class="flex items-center justify-between gap-2">
            <span class="text-[11px] font-semibold uppercase tracking-wide text-slate-600">
              Opus Turn Budget
            </span>
            <RunComponents.risk_badge
              risk={@run.risk_category}
              reason={clean_backticks(@run.risk_reason)}
              reclassified={@risk_reclassified?}
            />
          </div>

          <div class="mt-2.5 font-mono text-xs text-slate-900 tabular-nums">
            <span class="font-semibold">Opus turns:</span>
            <span>{@budget_summary.opus_turns_spent} spent</span>
            <span class="text-slate-600" aria-hidden="true">/</span>
            <span>{@budget_summary.opus_turns_reserved} reserved</span>
            <span class="text-slate-600" aria-hidden="true">/</span>
            <span class="font-semibold text-slate-950">{@budget_summary.opus_turns_remaining} remaining</span>
            <span class="text-slate-600">(allowance {@budget_summary.opus_turn_allowance})</span>
          </div>

          <p
            :if={@budget_summary.opus_final_review_required}
            class="mt-1.5 text-[11px] text-slate-700"
          >
            Critical final review:
            <%= if @budget_summary.final_review_satisfied? do %>
              <span class="font-semibold text-emerald-800">Satisfied</span>
            <% else %>
              <span class="font-semibold text-rose-800">Required before publish</span>
            <% end %>
          </p>

          <details class="mt-2 border-t border-slate-100 pt-2 text-xs">
            <summary class="font-medium text-slate-700 hover:text-slate-950">
              Escalation reasons ({length(@escalation_reasons)})
            </summary>
            <%= if @escalation_reasons == [] do %>
              <p class="mt-1 text-[11px] text-slate-600">Zero Opus escalations recorded.</p>
            <% else %>
              <ul class="mt-1.5 space-y-1 text-[11px] text-slate-700">
                <li :for={reason <- @escalation_reasons} class="rounded bg-slate-50 px-2 py-1">
                  <span class="font-mono font-semibold">{reason.label}</span>: {reason.detail}
                </li>
              </ul>
            <% end %>
          </details>
        </div>

        <!-- 4. Reported Credits & Delayed-Metering Uncertainty -->
        <div class="rounded-xl border border-slate-200 bg-white p-4 shadow-xs">
          <div class="flex items-center justify-between gap-2">
            <span class="text-[11px] font-semibold uppercase tracking-wide text-slate-600">
              Credits &amp; Metering
            </span>
            <span class="font-mono text-[11px] text-slate-600 tabular-nums">
              cap {RunComponents.format_bps_pct(@budget_summary.credit_stop_threshold_bps)}
            </span>
          </div>

          <dl class="mt-2 space-y-1 text-xs tabular-nums">
            <div class="flex items-center justify-between">
              <dt class="text-slate-600">Reported total</dt>
              <dd class="font-mono font-semibold text-slate-950">
                {RunComponents.format_credits(@budget_summary.credits_reported_total_micros)}
              </dd>
            </div>
            <div class="flex items-center justify-between">
              <dt class="text-slate-600">Outstanding est.</dt>
              <dd class="font-mono text-slate-800">
                {RunComponents.format_credits(@budget_summary.credits_estimated_outstanding_micros)}
              </dd>
            </div>
            <div class="flex items-center justify-between">
              <dt class="text-slate-600">Spending target</dt>
              <dd class="font-mono text-slate-700">
                {RunComponents.format_credits(@budget_summary.credit_limit_micros)}
              </dd>
            </div>
          </dl>

          <%= if @reported_credits_by_model != [] do %>
            <div class="mt-2 flex flex-wrap gap-1.5 border-t border-slate-100 pt-2 font-mono text-[10px] text-slate-700 tabular-nums">
              <span
                :for={{model_id, micros} <- @reported_credits_by_model}
                class="rounded bg-slate-100 px-1.5 py-0.5"
              >
                {RunComponents.planner_label(model_id)}: {RunComponents.format_credits(micros)}
              </span>
            </div>
          <% else %>
            <p class="mt-2 border-t border-slate-100 pt-2 font-mono text-[11px] text-slate-600 tabular-nums">
              0.0000 cr reported yet
            </p>
          <% end %>

          <div
            :if={@run.metering_delayed or @budget_summary.metering_delayed}
            id="delayed-metering-warning"
            role="alert"
            class="mt-2.5 rounded-lg border border-amber-300 bg-amber-50 p-2 text-xs text-amber-950"
          >
            <div class="font-semibold">Delayed-Metering Uncertainty</div>
            <p class="mt-0.5 text-[11px] leading-snug text-amber-900">
              Provider usage metering is delayed. New paid dispatches stop at {RunComponents.format_bps_pct(@budget_summary.credit_stop_threshold_bps)} ({RunComponents.format_credits(@budget_summary.effective_credit_stop_cap_micros)}).
            </p>
            <p
              :if={@budget_summary.credit_threshold_reached?}
              class="mt-1 font-mono text-[11px] font-semibold text-rose-800"
            >
              Paid-dispatch halt active at threshold.
            </p>
          </div>
        </div>
      </section>

      <!-- Server-Authorized Run Controls Bar -->
      <section
        id="run-controls-bar"
        aria-label="Run controls"
        class="mb-5 rounded-xl border border-slate-200 bg-white p-3.5 shadow-xs"
      >
        <div class="flex flex-wrap items-center justify-between gap-3">
          <form
            id="queue-correction-form"
            phx-change="update_correction_form"
            phx-submit="queue_correction"
            class="flex min-w-[260px] flex-1 flex-wrap items-center gap-2"
          >
            <input
              type="hidden"
              name="correction[request_id]"
              value={@control_request_ids.queue_correction}
            />
            <label for="correction_note_input" class="sr-only">
              Correction note for plan revision r{@run.current_plan_revision}
            </label>
            <input
              type="text"
              id="correction_note_input"
              name="correction[note]"
              value={@correction_note}
              phx-debounce="200"
              placeholder={"Queue correction for plan rev r#{@run.current_plan_revision}..."}
              disabled={@run_terminal?}
              class="beam-field min-w-[220px] flex-1"
            />
            <.button
              type="submit"
              variant={:secondary}
              disabled={@run_terminal?}
              phx-disable-with="Queueing..."
            >
              Queue Correction (r{@run.current_plan_revision})
            </.button>
          </form>

          <div class="flex flex-wrap items-center gap-2">
            <.button
              type="button"
              id="toggle-snapshot-btn"
              phx-click="toggle_snapshot_form"
              variant={:secondary}
              disabled={@run_terminal?}
            >
              Attach Snapshot
            </.button>

            <.link
              :if={@run.opus_final_review_required and not @budget_summary.final_review_satisfied?}
              id="review-critical-signoff-link"
              navigate={~p"/runs/#{@run.id}/review#publish-gates-section"}
              class="inline-flex items-center justify-center gap-1.5 rounded-md border border-amber-300 bg-amber-50 px-3.5 py-2 text-sm font-medium text-amber-950 transition-[background-color,border-color,transform] duration-150 ease-out hover:bg-amber-100 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
            >
              Review &amp; Sign Off &rarr;
            </.link>

            <.button
              type="button"
              id="increase-opus-budget-btn"
              phx-click="increase_opus_budget"
              phx-disable-with="Adding turn..."
              data-confirm={"Approve +1 additional Opus turn (allowance #{@budget_summary.opus_turn_allowance} → #{@budget_summary.opus_turn_allowance + 1})?"}
              variant={:secondary}
              disabled={@run_terminal?}
            >
              +1 Opus Turn
            </.button>

            <%= if @run.status == "paused" or @run.pause_new_work do %>
              <.button
                type="button"
                id="resume-run-btn"
                phx-click="resume_run"
                phx-disable-with="Resuming..."
                variant={:primary}
                disabled={@run_terminal?}
              >
                Resume
              </.button>
            <% else %>
              <.button
                type="button"
                id="pause-run-btn"
                phx-click="pause_run"
                phx-disable-with="Pausing..."
                variant={:secondary}
                disabled={@run_terminal?}
              >
                Pause New Work
              </.button>
            <% end %>

            <.button
              type="button"
              id="cancel-run-btn"
              phx-click="cancel_run"
              phx-disable-with="Cancelling..."
              data-confirm="Cancel this run and release the active run slot? In-flight work will be stopped and cannot be resumed."
              variant={:danger}
              disabled={@run_terminal?}
            >
              Cancel Run
            </.button>
          </div>
        </div>

        <form
          :if={@show_snapshot_form}
          id="attach-snapshot-form"
          phx-change="update_snapshot_form"
          phx-submit="attach_snapshot"
          class="mt-3 grid items-end gap-2.5 border-t border-slate-100 pt-3 sm:grid-cols-4"
        >
          <input
            type="hidden"
            name="snapshot[request_id]"
            value={@control_request_ids.attach_snapshot}
          />
          <div>
            <label for="run_snapshot_name" class="block text-[11px] font-semibold text-slate-700">
              Snapshot Name
            </label>
            <input
              id="run_snapshot_name"
              type="text"
              name="snapshot[name]"
              value={@snapshot_form["name"]}
              phx-debounce="200"
              placeholder="dns-export-sanitized.json"
              class="beam-field beam-field-mono mt-1"
            />
          </div>
          <div>
            <label for="run_snapshot_source_ref" class="block text-[11px] font-semibold text-slate-700">
              Source Reference / Path
            </label>
            <input
              id="run_snapshot_source_ref"
              type="text"
              name="snapshot[source_ref]"
              value={@snapshot_form["source_ref"]}
              phx-debounce="200"
              placeholder="snapshot://local/dns-2026-12-17"
              class="beam-field beam-field-mono mt-1"
            />
          </div>
          <div>
            <label for="run_snapshot_notes" class="block text-[11px] font-semibold text-slate-700">
              Sanitization Notes
            </label>
            <input
              id="run_snapshot_notes"
              type="text"
              name="snapshot[notes]"
              value={@snapshot_form["notes"]}
              phx-debounce="200"
              placeholder="Sanitized export notes"
              class="beam-field mt-1"
            />
          </div>
          <div>
            <.button
              type="submit"
              id="save-snapshot-btn"
              variant={:primary}
              phx-disable-with="Attaching..."
              class="w-full"
            >
              Save Snapshot
            </.button>
          </div>
        </form>
      </section>

      <!-- View Switcher (?view=list default | ?view=graph additive toggle) -->
      <div class="mb-4 flex flex-wrap items-center justify-between gap-2">
        <nav
          aria-label="Task view mode"
          class="inline-flex rounded-lg border border-slate-200 bg-white p-0.5 shadow-2xs"
        >
          <.link
            id="view-toggle-list"
            patch={view_patch_path(@run.id, "list", @selected_task_id)}
            aria-current={@view_mode == "list" && "page"}
            class={[
              "rounded-md px-3 py-1.5 text-xs font-semibold transition-colors focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900",
              @view_mode == "list" && "bg-slate-950 text-white",
              @view_mode != "list" && "text-slate-700 hover:bg-slate-100"
            ]}
          >
            List View ({length(@tasks)})
          </.link>
          <.link
            id="view-toggle-graph"
            patch={view_patch_path(@run.id, "graph", @selected_task_id)}
            aria-current={@view_mode == "graph" && "page"}
            class={[
              "rounded-md px-3 py-1.5 text-xs font-semibold transition-colors focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900",
              @view_mode == "graph" && "bg-slate-950 text-white",
              @view_mode != "graph" && "text-slate-700 hover:bg-slate-100"
            ]}
          >
            Graph View
          </.link>
        </nav>

        <span class="font-mono text-xs text-slate-600 tabular-nums">
          {length(@tasks)} tasks · {length(@attempts)} attempts · {length(@evidence_items)} evidence items
        </span>
      </div>

      <!-- Main Workspace: List or Graph + Task Inspector Drawer -->
      <div class={[
        "grid gap-5",
        @selected_task && "lg:grid-cols-12"
      ]}>
        <div class={if @selected_task, do: "lg:col-span-7 min-w-0", else: "min-w-0"}>
          <%= if @view_mode == "graph" do %>
            <RunComponents.dag_graph
              run_id={@run.id}
              tasks={@tasks}
              dependencies={@dependencies}
              dep_states={@dep_states}
              selected_task_id={@selected_task_id}
            />
          <% else %>
            <div id="run-task-list" class="overflow-hidden rounded-xl border border-slate-200 bg-white shadow-xs">
              <%= if @tasks == [] do %>
                <div class="p-8 text-center text-sm text-slate-500">
                  No tasks planned yet. Waiting for initial planner turn or operator correction.
                </div>
              <% else %>
                <div class="overflow-x-auto">
                  <table class="min-w-full divide-y divide-slate-200 text-left text-xs">
                    <thead class="bg-slate-50 text-[11px] font-semibold uppercase tracking-wide text-slate-600">
                      <tr>
                        <th scope="col" class="px-3.5 py-2.5">Task &amp; Kind</th>
                        <th scope="col" class="px-3.5 py-2.5">Dependencies</th>
                        <th scope="col" class="px-3.5 py-2.5">Status</th>
                        <th scope="col" class="px-3.5 py-2.5">Worker / Attempt</th>
                        <th scope="col" class="px-3.5 py-2.5">Summary / Blocker</th>
                      </tr>
                    </thead>
                    <tbody class="divide-y divide-slate-100 bg-white">
                      <tr
                        :for={row <- @task_rows}
                        id={"task-row-#{row.task.id}"}
                        class={[
                          "align-top transition-colors hover:bg-slate-50/80",
                          @selected_task_id == row.task.id && "bg-sky-50/50"
                        ]}
                      >
                        <td class="px-3.5 py-3">
                          <.link
                            patch={~p"/runs/#{@run.id}?view=list&task=#{row.task.id}"}
                            aria-current={@selected_task_id == row.task.id && "true"}
                            class="group block rounded focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
                          >
                            <div class="flex flex-wrap items-center gap-1.5">
                              <span class="font-mono font-semibold text-slate-950 group-hover:underline">
                                {row.task.logical_key}
                              </span>
                              <span class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[10px] font-medium text-slate-700">
                                {row.task.kind}
                              </span>
                            </div>
                            <p class="mt-1 line-clamp-2 text-xs text-slate-600">
                              {row.task.objective}
                            </p>
                          </.link>
                        </td>

                        <td class="px-3.5 py-3">
                          <%= if row.dependencies == [] do %>
                            <span class="font-mono text-[11px] text-slate-600">None</span>
                          <% else %>
                            <ul class="space-y-1">
                              <li
                                :for={dep <- row.dependencies}
                                class="flex flex-wrap items-center gap-1.5"
                              >
                                <span class="font-mono text-[11px] font-medium text-slate-800">
                                  {dep.upstream_key}
                                </span>
                                <span class="font-mono text-[10px] text-slate-600">
                                  ({dep.satisfaction_mode})
                                </span>
                                <RunComponents.status_badge status={dep.state} kind={:dependency} />
                              </li>
                            </ul>
                          <% end %>
                        </td>

                        <td class="px-3.5 py-3">
                          <div class="flex flex-col items-start gap-1">
                            <div class="flex items-center gap-1">
                              <span class="text-[10px] font-medium text-slate-600">task</span>
                              <RunComponents.status_badge status={row.task.status} kind={:task} />
                            </div>
                            <div
                              :if={row.latest_attempt}
                              class="flex items-center gap-1"
                            >
                              <span class="text-[10px] font-medium text-slate-600">proc</span>
                              <RunComponents.status_badge
                                status={row.latest_attempt.process_status}
                                kind={:process}
                              />
                            </div>
                            <div
                              :if={row.task.finding_status != "none"}
                              class="flex items-center gap-1"
                            >
                              <span class="text-[10px] font-medium text-slate-600">find</span>
                              <RunComponents.status_badge
                                status={row.task.finding_status}
                                kind={:finding}
                              />
                            </div>
                          </div>
                        </td>

                        <td class="px-3.5 py-3 font-mono text-[11px] text-slate-700 tabular-nums">
                          <div>{row.task.worker_profile}</div>
                          <div class="mt-0.5 text-slate-600">
                            attempt {row.task.attempt_count}/{row.task.max_attempts}
                          </div>
                          <div
                            :if={row.latest_attempt && row.latest_attempt.model_id}
                            class="mt-0.5 text-[10px] text-slate-600"
                          >
                            {row.latest_attempt.model_id} · {row.latest_attempt.verified_effort || row.latest_attempt.requested_effort || "default"}
                          </div>
                          <span
                            :if={row.has_superseded_attempt?}
                            class="mt-1 inline-block rounded border border-slate-300 bg-slate-100 px-1.5 py-0.5 text-[10px] text-slate-700"
                          >
                            superseded
                          </span>
                        </td>

                        <td class="px-3.5 py-3 text-xs text-slate-700">
                          <%= cond do %>
                            <% row.active_decision != nil -> %>
                              <div class="font-medium text-amber-950">
                                {clean_backticks(row.active_decision.exact_operation)}
                              </div>
                              <p
                                :if={row.active_decision.blocker_remediation}
                                class="mt-0.5 text-[11px] text-slate-600"
                              >
                                {clean_backticks(row.active_decision.blocker_remediation)}
                              </p>

                            <% row.latest_evidence != nil -> %>
                              <div>{row.latest_evidence.summary_redacted}</div>
                              <div class="mt-1 font-mono text-[11px] text-slate-600">
                                {row.latest_evidence.source_ref}
                              </div>

                            <% row.latest_attempt && is_binary(row.latest_attempt.error_summary) -> %>
                              <div class="text-rose-800">{row.latest_attempt.error_summary}</div>

                            <% true -> %>
                              <span class="text-slate-600">Awaiting execution</span>
                          <% end %>
                        </td>
                      </tr>
                    </tbody>
                  </table>
                </div>
              <% end %>
            </div>
          <% end %>
        </div>

        <!-- Task Inspector Drawer (?task=:task_id): slide-over overlay on < lg, sticky sidebar on >= lg -->
        <.link
          :if={@selected_task}
          patch={~p"/runs/#{@run.id}?view=#{@view_mode}"}
          aria-hidden="true"
          tabindex="-1"
          class="fixed inset-0 z-40 bg-slate-950/40 lg:hidden"
        >
          <span class="sr-only">Close task inspector</span>
        </.link>

        <aside
          :if={@selected_task}
          id="task-inspector-drawer"
          phx-hook="FocusDrawer"
          data-drawer-task-id={@selected_task.id}
          role="region"
          aria-label="Task inspector"
          class="beam-drawer-panel fixed inset-y-0 right-0 z-50 w-full max-w-lg overflow-y-auto border-l border-slate-300 bg-white p-4 shadow-xl space-y-4 lg:sticky lg:inset-auto lg:top-20 lg:z-auto lg:col-span-5 lg:w-auto lg:max-w-none lg:max-h-[calc(100vh-6rem)] lg:self-start lg:rounded-xl lg:border lg:shadow-sm"
        >
          <div class="flex items-start justify-between gap-3 border-b border-slate-200 pb-3">
            <div class="min-w-0">
              <div class="flex flex-wrap items-center gap-2">
                <h2 class="font-mono text-sm font-bold text-slate-950">
                  {@selected_task.logical_key}
                </h2>
                <span class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] font-semibold text-slate-700">
                  {@selected_task.kind}
                </span>
                <RunComponents.status_badge status={@selected_task.status} kind={:task} />
              </div>
              <p class="mt-1 text-xs text-slate-600">
                Profile: <span class="font-mono text-slate-800">{@selected_task.worker_profile}</span>
                <span :if={@selected_task.check_name}>
                  · Check: <span class="font-mono text-slate-800">{@selected_task.check_name}</span>
                </span>
              </p>
            </div>

            <.link
              id="close-inspector-btn"
              data-drawer-close
              aria-label="Close task inspector"
              patch={~p"/runs/#{@run.id}?view=#{@view_mode}"}
              class="rounded-md border border-slate-300 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
            >
              Close
            </.link>
          </div>

          <dl class="space-y-3 text-xs">
            <div>
              <dt class="font-semibold uppercase tracking-wide text-slate-600">Objective</dt>
              <dd class="mt-1 text-sm text-slate-900">{@selected_task.objective}</dd>
            </div>

            <div>
              <dt class="font-semibold uppercase tracking-wide text-slate-600">
                Expected Deliverable
              </dt>
              <dd class="mt-1 text-slate-800">{@selected_task.expected_deliverable}</dd>
            </div>

            <div>
              <dt class="font-semibold uppercase tracking-wide text-slate-600">
                Write Reservations
              </dt>
              <dd class="mt-1">
                <%= if @selected_task.kind == "edit" and @selected_task_write_paths != [] do %>
                  <ul class="flex flex-wrap gap-1.5">
                    <li
                      :for={wp <- @selected_task_write_paths}
                      class="rounded border border-amber-300 bg-amber-50 px-2 py-0.5 font-mono text-[11px] text-amber-950"
                    >
                      {wp}
                    </li>
                  </ul>
                <% else %>
                  <span
                    id="inspector-readonly-badge"
                    class="inline-flex items-center gap-1.5 rounded-md border border-emerald-300 bg-emerald-50 px-2.5 py-1 font-mono text-xs font-semibold text-emerald-950"
                  >
                    read-only · 0 writable paths
                  </span>
                <% end %>
              </dd>
            </div>

            <div>
              <dt class="font-semibold uppercase tracking-wide text-slate-600">Input Refs</dt>
              <dd class="mt-1">
                <%= if @selected_task_input_refs == [] do %>
                  <span class="font-mono text-slate-600">None (pinned commit snapshot only)</span>
                <% else %>
                  <ul class="space-y-1">
                    <li
                      :for={ref <- @selected_task_input_refs}
                      class="rounded bg-slate-50 px-2 py-1 font-mono text-[11px] text-slate-800 break-all"
                    >
                      {format_input_ref(ref)}
                    </li>
                  </ul>
                <% end %>
              </dd>
            </div>
          </dl>

          <!-- Attempts -->
          <div class="border-t border-slate-200 pt-3">
            <h3 class="text-xs font-semibold uppercase tracking-wide text-slate-600">
              Attempts ({length(@selected_task_attempts)})
            </h3>
            <%= if @selected_task_attempts == [] do %>
              <p class="mt-1.5 text-xs text-slate-600">No execution attempts yet.</p>
            <% else %>
              <ul class="mt-2 space-y-2">
                <li
                  :for={att <- @selected_task_attempts}
                  class="rounded-lg border border-slate-200 bg-slate-50/70 p-2.5 text-xs"
                >
                  <div class="flex flex-wrap items-center justify-between gap-2">
                    <div class="flex flex-wrap items-center gap-1.5">
                      <span class="font-mono font-semibold text-slate-950">
                        Attempt #{att.attempt_number}
                      </span>
                      <span
                        :if={att.outcome_status == "superseded" or not is_nil(att.superseded_at)}
                        class="rounded border border-amber-300 bg-amber-100 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase text-amber-950"
                      >
                        superseded
                      </span>
                      <span
                        :if={att.outcome_status == "late_ignored"}
                        class="rounded border border-slate-300 bg-slate-200 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-slate-700"
                      >
                        late_ignored
                      </span>
                    </div>
                    <span class="font-mono text-[11px] text-slate-600">rev r{att.plan_revision}</span>
                  </div>
                  <div class="mt-1.5 flex flex-wrap items-center gap-1.5">
                    <RunComponents.status_badge status={att.process_status} kind={:process} />
                    <RunComponents.status_badge status={att.outcome_status} kind={:outcome} />
                    <RunComponents.status_badge
                      :if={att.reconciliation_status != "none"}
                      status={att.reconciliation_status}
                      kind={:generic}
                    />
                  </div>
                  <div class="mt-1.5 flex flex-wrap items-center gap-2 font-mono text-[11px] text-slate-600">
                    <span :if={att.model_id}>
                      {att.model_id} ({att.verified_effort || att.requested_effort || "default"})
                    </span>
                    <RunComponents.sha_badge
                      id={"attempt-#{att.id}-base-sha"}
                      sha={att.base_commit_sha}
                      label="base"
                    />
                    <RunComponents.sha_badge
                      :if={att.result_commit_sha}
                      id={"attempt-#{att.id}-result-sha"}
                      sha={att.result_commit_sha}
                      label="result"
                    />
                  </div>
                  <p :if={att.error_summary} class="mt-1 text-rose-800">{att.error_summary}</p>
                </li>
              </ul>
            <% end %>
          </div>

          <!-- Structured Evidence Citations -->
          <div class="border-t border-slate-200 pt-3">
            <h3 class="text-xs font-semibold uppercase tracking-wide text-slate-600">
              Structured Evidence Citations ({length(@selected_task_evidence)})
            </h3>
            <%= if @selected_task_evidence == [] do %>
              <p class="mt-1.5 text-xs text-slate-600">No evidence recorded for this task yet.</p>
            <% else %>
              <ul class="mt-2 space-y-2.5">
                <li
                  :for={ev <- @selected_task_evidence}
                  class="rounded-lg border border-slate-200 bg-white p-2.5 text-xs shadow-2xs"
                >
                  <div class="flex flex-wrap items-center justify-between gap-1.5">
                    <div class="flex flex-wrap items-center gap-1.5">
                      <span class="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-slate-700">
                        {ev.evidence_kind}
                      </span>
                      <RunComponents.status_badge status={ev.certainty} kind={:finding} />
                      <RunComponents.status_badge status={ev.applicability_status} kind={:generic} />
                    </div>
                    <RunComponents.sha_badge id={"evidence-#{ev.id}-commit-sha"} sha={ev.commit_sha} />
                  </div>

                  <p class="mt-1.5 text-xs leading-relaxed text-slate-900">
                    {ev.summary_redacted}
                  </p>

                  <dl class="mt-2 space-y-1 border-t border-slate-100 pt-2 text-[11px]">
                    <div class="flex flex-wrap gap-1">
                      <dt class="font-semibold text-slate-600">source_ref:</dt>
                      <dd class="break-all font-mono text-slate-900">{ev.source_ref}</dd>
                    </div>
                    <div class="flex flex-wrap gap-1">
                      <dt class="font-semibold text-slate-600">observed_at:</dt>
                      <dd class="font-mono text-slate-700">{RunComponents.format_utc(ev.observed_at)}</dd>
                    </div>
                    <div class="flex flex-wrap gap-1">
                      <dt class="font-semibold text-slate-600">scope:</dt>
                      <dd class="text-slate-700">{ev.scope_description}</dd>
                    </div>
                    <div :if={is_binary(ev.uncertainty_notes) and ev.uncertainty_notes != ""} class="flex flex-wrap gap-1">
                      <dt class="font-semibold text-amber-800">uncertainty:</dt>
                      <dd class="text-amber-950">{ev.uncertainty_notes}</dd>
                    </div>
                  </dl>
                </li>
              </ul>
            <% end %>
          </div>

          <!-- Bounded Redacted Artifacts -->
          <div class="border-t border-slate-200 pt-3">
            <h3 class="text-xs font-semibold uppercase tracking-wide text-slate-600">
              Bounded Redacted Artifacts ({length(@selected_task_artifacts)})
            </h3>
            <%= if @selected_task_artifacts == [] do %>
              <p class="mt-1.5 text-xs text-slate-600">No artifacts attached to this task.</p>
            <% else %>
              <ul class="mt-2 space-y-2">
                <li
                  :for={art <- @selected_task_artifacts}
                  class="rounded-lg border border-slate-200 bg-slate-50 p-2.5 text-xs"
                >
                  <div class="flex flex-wrap items-center justify-between gap-1.5">
                    <span class="font-mono font-semibold text-slate-900">{art.record.artifact_kind}</span>
                    <span class="font-mono text-[11px] text-slate-600 tabular-nums">
                      {art.record.byte_size} / {art.record.max_bytes_limit} B
                      {if art.record.was_truncated, do: "· truncated", else: ""}
                    </span>
                  </div>
                  <div class="mt-1 flex flex-wrap items-center gap-2 font-mono text-[10px] text-slate-600">
                    <span>{art.record.redaction_status}</span>
                    <RunComponents.sha_badge
                      id={"artifact-#{art.record.id}-sha256"}
                      sha={art.record.sha256_digest}
                      label="sha256"
                    />
                  </div>
                  <pre
                    :if={is_binary(art.preview) and art.preview != ""}
                    class="mt-2 max-h-40 overflow-auto rounded bg-slate-900 p-2 font-mono text-[11px] text-slate-100 whitespace-pre-wrap break-all"
                  >{art.preview}</pre>
                </li>
              </ul>
            <% end %>
          </div>
        </aside>
      </div>

      <!-- Append-Only Event Stream (Monotonic seq audit & catch-up visibility) -->
      <% displayed_events = visible_events(@events, @show_all_events) %>
      <% hidden_events_count = max(0, length(@events) - length(displayed_events)) %>
      <section class="mt-6 rounded-xl border border-slate-200 bg-white p-4 shadow-xs">
        <details id="run-events-details">
          <summary class="flex flex-wrap items-center justify-between gap-2 text-xs font-semibold uppercase tracking-wide text-slate-700 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900">
            <span>
              Committed Run Events ({length(@events)})
              <span :if={hidden_events_count > 0} class="ml-1 font-normal normal-case text-slate-600">
                (showing latest {length(displayed_events)})
              </span>
            </span>
            <span class="font-mono text-[11px] text-slate-600 tabular-nums">
              last_applied_seq = {@last_applied_seq}
            </span>
          </summary>

          <div
            :if={length(@events) > default_events_limit()}
            class="mt-2.5 flex items-center justify-between gap-2 border-b border-slate-100 pb-2 text-xs text-slate-600"
          >
            <span>
              <%= if @show_all_events do %>
                Showing all {length(@events)} committed events.
              <% else %>
                Showing latest {length(displayed_events)} of {length(@events)} events ({hidden_events_count} older hidden).
              <% end %>
            </span>
            <button
              id="toggle-all-events-btn"
              type="button"
              phx-click="toggle_all_events"
              class="rounded-md border border-slate-300 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 transition-[background-color,transform] duration-150 ease-out hover:bg-slate-50 active:scale-[0.97] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-slate-900"
            >
              {if @show_all_events, do: "Show latest #{default_events_limit()}", else: "Show all #{length(@events)} events"}
            </button>
          </div>

          <ul id="run-events-list" class="mt-3 divide-y divide-slate-100 font-mono text-xs">
            <li
              :for={ev <- displayed_events}
              id={"run-event-seq-#{ev.seq}"}
              data-event-seq={ev.seq}
              class="flex flex-wrap items-baseline justify-between gap-2 py-1.5"
            >
              <div class="flex min-w-0 flex-wrap items-baseline gap-2">
                <span class="rounded bg-slate-100 px-1.5 py-0.5 text-[11px] font-semibold text-slate-700 tabular-nums">
                  #{ev.seq}
                </span>
                <span class="font-semibold text-slate-950">{ev.event_type}</span>
                <span class="text-[11px] text-slate-600">by {ev.actor}</span>
                <% payload_summary = format_event_payload_summary(ev.payload_json) %>
                <span
                  :if={payload_summary != ""}
                  class="truncate text-[11px] text-slate-600"
                  title={payload_summary}
                >
                  {payload_summary}
                </span>
              </div>
              <span class="shrink-0 text-[11px] text-slate-600 tabular-nums">
                {RunComponents.format_utc(ev.occurred_at)}
              </span>
            </li>
          </ul>
        </details>
      </section>
    </div>
    """
  end

  # ---------------------------------------------------------------------------
  # State Loading & Catch-Up Helpers
  # ---------------------------------------------------------------------------

  defp load_full_run_assigns(run_id) do
    case Runs.get_run_snapshot(run_id) do
      {:ok, {snapshot, snapshot_seq}} ->
        write_reservations =
          TaskWriteReservation
          |> where([r], r.run_id == ^run_id)
          |> order_by([r], asc: r.path_norm)
          |> Repo.all()
          |> Enum.group_by(& &1.task_id)

        reported_by_model = load_reported_credits_by_model(run_id)
        scheduler_status = safe_scheduler_status()

        {:ok,
         %{
           snapshot: snapshot,
           last_applied_seq: snapshot_seq,
           write_reservations_by_task: write_reservations,
           reported_credits_by_model: reported_by_model,
           scheduler_status: scheduler_status
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp reload_full_snapshot(socket) do
    case load_full_run_assigns(socket.assigns.run.id) do
      {:ok, run_assigns} ->
        socket
        |> apply_run_assigns(run_assigns)
        |> select_task_by_param(socket.assigns.selected_task_id)
        |> NavHooks.refresh_nav_assigns(socket.assigns.run.id)

      {:error, _} ->
        socket
    end
  end

  defp apply_incremental_events(socket, incoming_events) do
    # Merge incoming ordered events uniquely by seq, then reload authoritative
    # SQLite projections so task/attempt/evidence/budget state stays exact.
    merged_events = merge_unique_events(socket.assigns.events, incoming_events)

    max_incoming_seq =
      incoming_events
      |> Enum.map(& &1.seq)
      |> Enum.max(fn -> socket.assigns.last_applied_seq end)

    case load_full_run_assigns(socket.assigns.run.id) do
      {:ok, run_assigns} ->
        combined_events = merge_unique_events(merged_events, run_assigns.snapshot.events)
        final_seq = max(max_incoming_seq, run_assigns.last_applied_seq)

        updated_snapshot = Map.put(run_assigns.snapshot, :events, combined_events)

        socket
        |> apply_run_assigns(%{
          run_assigns
          | snapshot: updated_snapshot,
            last_applied_seq: final_seq
        })
        |> select_task_by_param(socket.assigns.selected_task_id)

      {:error, _} ->
        socket
        |> assign(:events, merged_events)
        |> assign(:last_applied_seq, max(socket.assigns.last_applied_seq, max_incoming_seq))
    end
  end

  defp apply_run_assigns(socket, %{
         snapshot: snap,
         last_applied_seq: last_seq,
         write_reservations_by_task: write_res_map,
         reported_credits_by_model: reported_by_model,
         scheduler_status: scheduler_status
       }) do
    run = snap.run
    tasks = snap.tasks
    dependencies = snap.dependencies
    attempts = snap.attempts
    evidence_items = snap.evidence_items
    pending_decisions = snap.pending_decisions
    plan_revisions = snap.plan_revisions
    budget_summary = snap.budget_summary
    events = snap.events |> Enum.uniq_by(& &1.seq) |> Enum.sort_by(& &1.seq)

    dep_states = compute_dep_states(run, tasks, dependencies, attempts, evidence_items, pending_decisions)
    task_rows = build_task_rows(tasks, dependencies, dep_states, attempts, evidence_items, pending_decisions)
    effort_mismatch = decode_effort_mismatch(run.effort_mismatch_json)
    blockers = build_blockers(run, tasks, evidence_items, pending_decisions, budget_summary, effort_mismatch)
    continuing_tasks = Enum.filter(tasks, &(&1.status in ["ready", "claimed", "running"]))
    worker_metrics = compute_worker_metrics(tasks, attempts, plan_revisions)
    escalation_reasons = build_escalation_reasons(budget_summary.reservations, events)
    risk_reclassified? = Enum.any?(events, &(&1.event_type == "risk_reclassified"))
    run_pending_decisions_count = Enum.count(pending_decisions, &(&1.status == "pending"))

    has_permission_blockers? =
      Enum.any?(pending_decisions, &(&1.status in ["pending", "blocked_no_override"]))

    has_pending_effort_decision? =
      Enum.any?(
        pending_decisions,
        &(&1.status == "pending" and &1.decision_kind == "effort_mismatch_fallback")
      )

    socket
    |> assign(:run, run)
    |> assign(:project, snap.project)
    |> assign(:tasks, tasks)
    |> assign(:dependencies, dependencies)
    |> assign(:dep_states, dep_states)
    |> assign(:task_rows, task_rows)
    |> assign(:attempts, attempts)
    |> assign(:evidence_items, evidence_items)
    |> assign(:pending_decisions, pending_decisions)
    |> assign(:run_pending_decisions_count, run_pending_decisions_count)
    |> assign(:has_permission_blockers?, has_permission_blockers?)
    |> assign(:has_pending_effort_decision?, has_pending_effort_decision?)
    |> assign(:plan_revisions, plan_revisions)
    |> assign(:budget_summary, budget_summary)
    |> assign(:events, events)
    |> assign(:last_applied_seq, last_seq)
    |> assign(:write_reservations_by_task, write_res_map)
    |> assign(:reported_credits_by_model, reported_by_model)
    |> assign(:scheduler_status, scheduler_status)
    |> assign(:effort_mismatch, effort_mismatch)
    |> assign(:blockers, blockers)
    |> assign(:continuing_tasks, continuing_tasks)
    |> assign(:worker_metrics, worker_metrics)
    |> assign(:escalation_reasons, escalation_reasons)
    |> assign(:risk_reclassified?, risk_reclassified?)
    |> assign(:run_terminal?, run.status in Run.terminal_statuses())
  end

  defp select_task_by_param(socket, nil) do
    socket
    |> assign(:selected_task_id, nil)
    |> assign(:selected_task, nil)
    |> assign(:selected_task_write_paths, [])
    |> assign(:selected_task_input_refs, [])
    |> assign(:selected_task_attempts, [])
    |> assign(:selected_task_evidence, [])
    |> assign(:selected_task_artifacts, [])
  end

  defp select_task_by_param(socket, task_param) when is_binary(task_param) do
    task =
      Enum.find(socket.assigns.tasks, fn t ->
        t.id == task_param or t.logical_key == task_param
      end)

    case task do
      nil ->
        select_task_by_param(socket, nil)

      found ->
        write_paths = resolve_task_write_paths(found, socket.assigns.write_reservations_by_task)
        input_refs = decode_json_list(found.input_refs_json)

        task_attempts =
          socket.assigns.attempts
          |> Enum.filter(&(&1.task_id == found.id))
          |> Enum.sort_by(& &1.attempt_number)

        task_evidence =
          socket.assigns.evidence_items
          |> Enum.filter(&(&1.task_id == found.id))

        task_artifacts = load_task_artifacts(socket.assigns.run.id, found.id)

        socket
        |> assign(:selected_task_id, found.id)
        |> assign(:selected_task, found)
        |> assign(:selected_task_write_paths, write_paths)
        |> assign(:selected_task_input_refs, input_refs)
        |> assign(:selected_task_attempts, task_attempts)
        |> assign(:selected_task_evidence, task_evidence)
        |> assign(:selected_task_artifacts, task_artifacts)
    end
  end

  # ---------------------------------------------------------------------------
  # Dependency State Evaluation (Matches Beam.Scheduler §3.4(a))
  # ---------------------------------------------------------------------------

  defp compute_dep_states(run, tasks, dependencies, attempts, evidence_items, pending_decisions) do
    task_by_id = Map.new(tasks, &{&1.id, &1})
    attempts_by_task = Enum.group_by(attempts, & &1.task_id)
    evidence_by_task = Enum.group_by(evidence_items, & &1.task_id)

    approval_blocked_task_ids =
      pending_decisions
      |> Enum.filter(&(&1.status in ["pending", "blocked_no_override"] and is_binary(&1.task_id)))
      |> MapSet.new(& &1.task_id)

    active_sha = run.candidate_commit_sha || run.head_commit_sha

    Map.new(dependencies, fn dep ->
      state =
        case Map.get(task_by_id, dep.depends_on_task_id) do
          nil ->
            "waiting"

          up ->
            evaluate_dependency_state(
              up,
              dep.satisfaction_mode,
              active_sha,
              Map.get(attempts_by_task, up.id, []),
              Map.get(evidence_by_task, up.id, []),
              approval_blocked_task_ids
            )
        end

      {{dep.task_id, dep.depends_on_task_id}, state}
    end)
  end

  defp evaluate_dependency_state(up, mode, active_sha, up_attempts, up_evidence, approval_blocked_ids) do
    met? =
      case mode do
        "completed_confirmed" ->
          up.status == "completed" and up.finding_status == "accepted_confirmed"

        "completed_any_finding" ->
          up.status == "completed" and up.finding_status in ["accepted_confirmed", "accepted_unknown"]

        "integrated_edit" ->
          up.kind == "edit" and up.status == "completed" and
            Enum.any?(up_attempts, fn a ->
              a.outcome_status == "completed_valid" and is_binary(a.result_commit_sha)
            end)

        "reproduced_failure" ->
          up.kind == "reproduce" and up.status == "completed" and up.finding_status == "accepted_confirmed"

        "verified_candidate" ->
          up.kind == "verify" and up.status == "completed" and
            Enum.any?(up_evidence, fn ev ->
              ev.evidence_kind == "verification_check" and
                ev.applicability_status == "valid" and
                ev.assertions_passed == true and
                ev.commit_sha == active_sha
            end)

        "published" ->
          up.kind == "publish" and up.status == "completed"

        _ ->
          up.status == "completed"
      end

    cond do
      met? ->
        "met"

      up.status == "awaiting_approval" or MapSet.member?(approval_blocked_ids, up.id) ->
        "blocked: approval"

      up.finding_status == "accepted_unknown" or up.status in ["blocked", "failed"] ->
        "blocked: unknown"

      true ->
        "waiting"
    end
  end

  defp build_task_rows(tasks, dependencies, dep_states, attempts, evidence_items, pending_decisions) do
    task_by_id = Map.new(tasks, &{&1.id, &1})
    deps_by_task = Enum.group_by(dependencies, & &1.task_id)
    attempts_by_task = Enum.group_by(attempts, & &1.task_id)
    evidence_by_task = Enum.group_by(evidence_items, & &1.task_id)

    decisions_by_task =
      pending_decisions
      |> Enum.filter(&(&1.status in ["pending", "blocked_no_override"] and is_binary(&1.task_id)))
      |> Enum.group_by(& &1.task_id)

    Enum.map(tasks, fn task ->
      t_deps =
        deps_by_task
        |> Map.get(task.id, [])
        |> Enum.map(fn dep ->
          up = Map.get(task_by_id, dep.depends_on_task_id)

          %{
            upstream_id: dep.depends_on_task_id,
            upstream_key: (up && up.logical_key) || dep.depends_on_task_id,
            satisfaction_mode: dep.satisfaction_mode,
            state: Map.get(dep_states, {task.id, dep.depends_on_task_id}, "waiting")
          }
        end)

      t_attempts =
        attempts_by_task
        |> Map.get(task.id, [])
        |> Enum.sort_by(& &1.attempt_number)

      t_evidence = Map.get(evidence_by_task, task.id, [])
      t_decisions = Map.get(decisions_by_task, task.id, [])

      %{
        task: task,
        dependencies: t_deps,
        latest_attempt: List.last(t_attempts),
        has_superseded_attempt?:
          Enum.any?(t_attempts, &(&1.outcome_status == "superseded" or not is_nil(&1.superseded_at))),
        latest_evidence: List.last(t_evidence),
        active_decision: List.first(t_decisions)
      }
    end)
  end

  # ---------------------------------------------------------------------------
  # Pinned Blockers Computation
  # ---------------------------------------------------------------------------

  defp build_blockers(run, tasks, evidence_items, pending_decisions, budget_summary, effort_mismatch) do
    []
    |> maybe_add_run_blocker_summary(run)
    |> maybe_add_effort_mismatch_blocker(effort_mismatch, pending_decisions)
    |> add_pending_decision_blockers(pending_decisions, run)
    |> maybe_add_missing_critical_review_blocker(run, budget_summary, pending_decisions)
    |> add_stalled_or_blocked_task_blockers(tasks, pending_decisions)
    |> add_unknown_evidence_blockers(tasks, evidence_items)
    |> maybe_add_credit_threshold_blocker(budget_summary)
  end

  defp maybe_add_run_blocker_summary(acc, %Run{blocker_summary: summary})
       when is_binary(summary) and summary != "" do
    acc ++
      [
        %{
          id: "run-blocker-summary",
          severity: :warn,
          kind: "blocked",
          badge: "blocker",
          title: "Run blocker reported",
          summary: summary,
          remediation: "Attach a newer sanitized snapshot or queue an operator correction.",
          actions: [
            %{label: "Attach newer snapshot", event: "toggle_snapshot_form", variant: :primary}
          ]
        }
      ]
  end

  defp maybe_add_run_blocker_summary(acc, _run), do: acc

  defp maybe_add_effort_mismatch_blocker(acc, nil, _pending_decisions), do: acc

  defp maybe_add_effort_mismatch_blocker(acc, mismatch, pending_decisions) when is_map(mismatch) do
    has_pending_effort_decision? =
      Enum.any?(pending_decisions, fn d ->
        d.status == "pending" and d.decision_kind == "effort_mismatch_fallback"
      end)

    if has_pending_effort_decision? do
      # Deduplicate: the matching pending effort_mismatch_fallback decision below
      # already carries the concrete approval/resolution CTA.
      acc
    else
      acc ++
        [
          %{
            id: "effort-mismatch-blocker",
            severity: :warn,
            kind: "effort_mismatch",
            badge: "effort_mismatch",
            title: "ACP reasoning effort mismatch (zero silent Opus spend)",
            summary:
              mismatch["message"] ||
                "Requested reasoning effort could not be verified on the active ACP session. Zero silent Opus turns were spent.",
            remediation: "Resolve the effort mismatch or confirm fallback policy before continuing.",
            actions: [
              %{
                label: "Resolve effort mismatch",
                event: "resolve_effort_mismatch",
                disable_with: "Resolving...",
                variant: :primary
              }
            ]
          }
        ]
    end
  end

  defp add_pending_decision_blockers(acc, decisions, run) do
    relevant = Enum.filter(decisions, &(&1.status in ["pending", "blocked_no_override"]))

    items =
      Enum.map(relevant, fn d ->
        blocked? = d.status == "blocked_no_override"

        actions =
          cond do
            blocked? ->
              [
                %{
                  label: "Inspect permission request →",
                  href: ~p"/runs/#{run.id}/permissions"
                },
                %{label: "Attach newer snapshot", event: "toggle_snapshot_form"}
              ]

            d.decision_kind == "human_critical_review" ->
              [
                %{
                  label: "Review & sign off →",
                  href: ~p"/runs/#{run.id}/review#publish-gates-section",
                  variant: :primary
                },
                %{
                  label: "Increase Opus budget (+1 turn)",
                  event: "increase_opus_budget",
                  disable_with: "Adding turn...",
                  confirm: "Approve +1 additional Opus turn for this run?"
                }
              ]

            d.decision_kind == "budget_increase" ->
              [
                %{
                  label: "Increase Opus budget (+1 turn)",
                  event: "increase_opus_budget",
                  disable_with: "Adding turn...",
                  confirm: "Approve +1 additional Opus turn for this run?",
                  variant: :primary
                }
              ]

            d.decision_kind == "effort_mismatch_fallback" ->
              [
                %{
                  label: "Resolve effort mismatch",
                  event: "resolve_effort_mismatch",
                  disable_with: "Resolving...",
                  variant: :primary
                },
                %{
                  label: "Inspect permission request →",
                  href: ~p"/runs/#{run.id}/permissions"
                }
              ]

            true ->
              [
                %{
                  label: "Inspect permission request →",
                  href: ~p"/runs/#{run.id}/permissions"
                },
                %{label: "Attach newer snapshot", event: "toggle_snapshot_form"}
              ]
          end

        %{
          id: "decision-#{d.id}",
          severity: if(blocked?, do: :danger, else: :warn),
          kind: d.decision_kind,
          badge: d.status,
          title: decision_blocker_title(d),
          summary: clean_backticks(d.exact_operation),
          remediation: clean_backticks(d.blocker_remediation),
          actions: actions
        }
      end)

    acc ++ items
  end

  defp maybe_add_missing_critical_review_blocker(acc, run, budget_summary, pending_decisions) do
    already_listed? =
      Enum.any?(pending_decisions, fn d ->
        d.status == "pending" and d.decision_kind == "human_critical_review"
      end)

    if run.opus_final_review_required and not budget_summary.final_review_satisfied? and
         budget_summary.opus_turns_remaining == 0 and not already_listed? do
      active_sha = run.candidate_commit_sha || run.head_commit_sha

      acc ++
        [
          %{
            id: "critical-review-needed",
            severity: :danger,
            kind: "human_critical_review",
            badge: "critical_review",
            title: "Critical final review required (0 Opus turns remaining)",
            summary:
              "Candidate commit #{RunComponents.short_sha(active_sha)} requires Critical final review before publication and 0 Opus turns remain.",
            remediation:
              "Inspect diffs and checks on Review & Deliver to record explicit human Critical review, or approve +1 Opus turn.",
            actions: [
              %{
                label: "Review & sign off →",
                href: ~p"/runs/#{run.id}/review#publish-gates-section",
                variant: :primary
              },
              %{
                label: "Increase Opus budget (+1 turn)",
                event: "increase_opus_budget",
                disable_with: "Adding turn...",
                confirm: "Approve +1 additional Opus turn for this run?"
              }
            ]
          }
        ]
    else
      acc
    end
  end

  defp add_stalled_or_blocked_task_blockers(acc, tasks, pending_decisions) do
    decision_task_ids =
      pending_decisions
      |> Enum.filter(&(&1.status in ["pending", "blocked_no_override"] and is_binary(&1.task_id)))
      |> MapSet.new(& &1.task_id)

    stalled =
      Enum.filter(tasks, fn t ->
        (t.status == "blocked" or t.no_new_evidence_streak >= 2) and
          not MapSet.member?(decision_task_ids, t.id)
      end)

    items =
      Enum.map(stalled, fn t ->
        %{
          id: "task-blocked-#{t.id}",
          severity: :warn,
          kind: "task_blocked",
          badge: if(t.no_new_evidence_streak >= 2, do: "stalled", else: "blocked"),
          title: "Task #{t.logical_key} requires operator input",
          summary:
            if(t.no_new_evidence_streak >= 2,
              do:
                "Investigation stalled after #{t.no_new_evidence_streak} consecutive attempts with zero new verified evidence.",
              else: "Task #{t.logical_key} is blocked (finding status: #{t.finding_status})."
            ),
          remediation:
            "Attach a newer sanitized snapshot or queue an operator correction to unblock downstream work.",
          actions: [
            %{label: "Attach newer snapshot", event: "toggle_snapshot_form", variant: :primary}
          ]
        }
      end)

    acc ++ items
  end

  defp add_unknown_evidence_blockers(acc, tasks, evidence_items) do
    task_by_id = Map.new(tasks, &{&1.id, &1})

    all_unknowns =
      Enum.filter(
        evidence_items,
        &(&1.certainty == "unknown" and &1.applicability_status == "valid")
      )

    shown_unknowns = Enum.take(all_unknowns, 3)
    remaining_count = length(all_unknowns) - length(shown_unknowns)

    items =
      Enum.map(shown_unknowns, fn ev ->
        task = Map.get(task_by_id, ev.task_id)
        key = (task && task.logical_key) || "investigation"

        %{
          id: "unknown-evidence-#{ev.id}",
          severity: :warn,
          kind: "accepted_unknown",
          badge: "accepted_unknown",
          title: "Unconfirmed evidence in #{key} blocks strict confirmation",
          summary: ev.summary_redacted,
          remediation:
            ev.uncertainty_notes ||
              "Attach a newer sanitized snapshot or authorize a scoped read-only repository check.",
          actions: [
            %{label: "Attach newer snapshot", event: "toggle_snapshot_form", variant: :primary}
          ]
        }
      end)

    overflow =
      if remaining_count > 0 do
        [
          %{
            id: "unknown-evidence-overflow",
            severity: :warn,
            kind: "accepted_unknown",
            badge: "accepted_unknown",
            title: "+#{remaining_count} more unconfirmed evidence #{if remaining_count == 1, do: "item", else: "items"}",
            summary:
              "#{remaining_count} additional unconfirmed evidence #{if remaining_count == 1, do: "finding blocks", else: "findings block"} strict confirmation. Open individual tasks in the list or graph below to inspect each uncertainty note.",
            remediation:
              "Attach updated sanitized snapshots or resolve each task's missing evidence.",
            actions: [
              %{label: "Attach newer snapshot", event: "toggle_snapshot_form"}
            ]
          }
        ]
      else
        []
      end

    acc ++ items ++ overflow
  end

  defp maybe_add_credit_threshold_blocker(acc, budget_summary) do
    if budget_summary.credit_threshold_reached? do
      acc ++
        [
          %{
            id: "credit-threshold-reached",
            severity: :danger,
            kind: "credit_threshold",
            badge: "credit_limit",
            title: "Paid dispatches halted at spending threshold",
            summary:
              "Reported + outstanding estimates (#{RunComponents.format_credits(budget_summary.credits_projected_total_micros)}) reached the effective cap (#{RunComponents.format_credits(budget_summary.effective_credit_stop_cap_micros)}).",
            remediation:
              "Wait for delayed provider usage to settle or review completed findings before cancelling.",
            actions: []
          }
        ]
    else
      acc
    end
  end

  defp decision_blocker_title(%{status: "blocked_no_override", check_name: check}) when is_binary(check),
    do: "Policy blocked check #{check} (no override)"

  defp decision_blocker_title(%{status: "blocked_no_override"}),
    do: "Action prohibited by policy (no override)"

  defp decision_blocker_title(%{decision_kind: "test_access_fetch", check_name: check})
       when is_binary(check),
       do: "Approval needed for scoped read-only fetch (#{check})"

  defp decision_blocker_title(%{decision_kind: "human_critical_review"}),
    do: "Human Critical review required for exact candidate commit"

  defp decision_blocker_title(%{decision_kind: kind}),
    do: "Pending operator decision (#{RunComponents.format_blocker_atom(kind)})"

  # ---------------------------------------------------------------------------
  # Telemetry, Credit & Artifact Helpers
  # ---------------------------------------------------------------------------

  defp compute_worker_metrics(tasks, attempts, plan_revisions) do
    active = Enum.count(attempts, &(&1.outcome_status == "in_progress"))
    queued = Enum.count(tasks, &(&1.status in ["pending", "ready"]))

    latest_accepted_rev =
      plan_revisions
      |> Enum.filter(&(&1.status == "accepted"))
      |> List.last()

    requested = (latest_accepted_rev && latest_accepted_rev.requested_workers) || 1
    %{active: active, requested: requested, queued: queued}
  end

  defp build_escalation_reasons(reservations, events) do
    from_res =
      Enum.map(reservations, fn r ->
        %{
          label: "Opus #{r.purpose} (r#{r.plan_revision})",
          detail: "status=#{r.status} · decision=#{r.decision_id}"
        }
      end)

    from_events =
      events
      |> Enum.filter(&(&1.event_type in ["risk_reclassified", "opus_budget_exhausted", "opus_review_expired_no_turns_remaining"]))
      |> Enum.map(fn ev ->
        payload = decode_json_map(ev.payload_json)

        detail =
          payload["reason"] ||
            payload["new_risk"] ||
            payload["purpose"] ||
            ev.event_type

        %{label: "seq ##{ev.seq} #{ev.event_type}", detail: to_string(detail)}
      end)

    from_res ++ from_events
  end

  defp load_reported_credits_by_model(run_id) do
    CreditLedgerEntry
    |> where([c], c.run_id == ^run_id and c.entry_kind == "reported_usage")
    |> Repo.all()
    |> Enum.group_by(& &1.model_id)
    |> Enum.map(fn {model_id, entries} ->
      {model_id, Enum.reduce(entries, 0, fn e, sum -> sum + (e.credits_micros || 0) end)}
    end)
    |> Enum.sort_by(&elem(&1, 0))
  rescue
    _ -> []
  end

  defp load_task_artifacts(run_id, task_id) do
    ArtifactRecord
    |> where([a], a.run_id == ^run_id and a.task_id == ^task_id)
    |> order_by([a], desc: a.created_at)
    |> Repo.all()
    |> Enum.map(&decorate_artifact/1)
  rescue
    _ -> []
  end

  defp decorate_artifact(%ArtifactRecord{} = record) do
    preview =
      if is_nil(record.purged_at) and is_binary(record.storage_path) and File.regular?(record.storage_path) do
        case File.open(record.storage_path, [:read, :binary], fn io ->
               IO.binread(io, @artifact_preview_bytes)
             end) do
          {:ok, data} when is_binary(data) -> Redactor.redact(data)
          _ -> nil
        end
      else
        nil
      end

    %{record: record, preview: preview}
  end

  defp resolve_task_write_paths(task, write_reservations_by_task) do
    from_table =
      write_reservations_by_task
      |> Map.get(task.id, [])
      |> Enum.map(& &1.path_norm)

    if from_table != [] do
      from_table
    else
      decode_json_list(task.write_paths_json)
    end
  end

  defp view_patch_path(run_id, view, nil), do: ~p"/runs/#{run_id}?view=#{view}"
  defp view_patch_path(run_id, view, task_id), do: ~p"/runs/#{run_id}?view=#{view}&task=#{task_id}"

  defp merge_unique_events(existing, incoming) do
    (existing ++ incoming)
    |> Enum.uniq_by(& &1.seq)
    |> Enum.sort_by(& &1.seq)
  end

  defp fresh_control_request_ids do
    %{
      queue_correction: Validations.uuid7(),
      pause_run: Validations.uuid7(),
      resume_run: Validations.uuid7(),
      cancel_run: Validations.uuid7(),
      attach_snapshot: Validations.uuid7(),
      human_critical_review: Validations.uuid7(),
      increase_opus_budget: Validations.uuid7(),
      resolve_effort_mismatch: Validations.uuid7()
    }
  end

  defp extract_request_id(params, socket, key) when is_map(params) do
    case Map.get(params, "request_id") do
      id when is_binary(id) and id != "" -> id
      _ -> Map.fetch!(socket.assigns.control_request_ids, key)
    end
  end

  defp rotate_request_id(socket, key) do
    updated = Map.put(socket.assigns.control_request_ids, key, Validations.uuid7())
    assign(socket, :control_request_ids, updated)
  end

  defp decode_effort_mismatch(nil), do: nil

  defp decode_effort_mismatch(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) and map != %{} -> map
      _ -> nil
    end
  end

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  defp decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp decode_json_map(_), do: %{}

  defp format_input_ref(ref) when is_binary(ref), do: ref

  defp format_input_ref(ref) when is_map(ref) or is_list(ref) do
    Jason.encode!(ref)
  end

  defp format_input_ref(other), do: to_string(other)

  defp default_events_limit, do: @default_events_limit

  defp visible_events(events, true), do: events

  defp visible_events(events, false) do
    if length(events) > @default_events_limit do
      Enum.take(events, -@default_events_limit)
    else
      events
    end
  end

  defp format_event_payload_summary(json) when is_binary(json) and json != "" do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) and map != %{} ->
        preferred_keys = [
          "status",
          "mode",
          "risk_category",
          "decision_kind",
          "check_name",
          "task_id",
          "reason",
          "note",
          "step",
          "plan_revision"
        ]

        keys =
          (preferred_keys ++ Map.keys(map))
          |> Enum.uniq()
          |> Enum.filter(&Map.has_key?(map, &1))
          |> Enum.take(3)

        keys
        |> Enum.map(fn k ->
          val = map[k]
          formatted_val = format_payload_val(val)
          "#{k}=#{formatted_val}"
        end)
        |> Enum.join(" · ")
        |> Redactor.redact()
        |> truncate_summary(120)

      _ ->
        ""
    end
  end

  defp format_event_payload_summary(_), do: ""

  defp format_payload_val(v) when is_binary(v), do: truncate_summary(v, 48)
  defp format_payload_val(v) when is_number(v) or is_boolean(v), do: to_string(v)
  defp format_payload_val(nil), do: "null"

  defp format_payload_val(v) when is_map(v) or is_list(v) do
    v |> Jason.encode!() |> truncate_summary(48)
  end

  defp format_payload_val(v), do: to_string(v)

  defp truncate_summary(str, max_len) when is_binary(str) do
    if String.length(str) > max_len do
      String.slice(str, 0, max_len - 1) <> "…"
    else
      str
    end
  end

  defp format_duration_sec(sec) when is_integer(sec) and sec > 0 do
    hours = div(sec, 3_600)
    mins = div(rem(sec, 3_600), 60)
    rem_sec = rem(sec, 60)

    cond do
      hours > 0 and mins > 0 -> "#{hours}h #{mins}m"
      hours > 0 -> "#{hours}h"
      mins > 0 and rem_sec > 0 -> "#{mins}m #{rem_sec}s"
      mins > 0 -> "#{mins}m"
      true -> "#{rem_sec}s"
    end
  end

  defp format_duration_sec(_), do: "n/a"

  defp clean_backticks(str) when is_binary(str), do: String.replace(str, "`", "")
  defp clean_backticks(other), do: other

  defp safe_http_url?(url) when is_binary(url) do
    trimmed = String.trim(url)
    String.starts_with?(trimmed, "https://") or String.starts_with?(trimmed, "http://")
  end

  defp safe_scheduler_status do
    if Process.whereis(Scheduler) != nil do
      Scheduler.status()
    else
      default_scheduler_status()
    end
  catch
    _, _ -> default_scheduler_status()
  end

  defp default_scheduler_status do
    %{
      admission_limit: 2,
      reserved_verify_slots: 0,
      backpressure_state: :healthy,
      pressure_level: :healthy
    }
  end
end
