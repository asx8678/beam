defmodule BeamWeb.RunLive.Controls do
  @moduledoc false
  alias BeamWeb.RunLive.Presentation
  alias BeamWeb.RunLive.RequestIds
  alias BeamWeb.RunLive.Snapshot
  alias Beam.Approvals
  alias Beam.Auth
  alias Beam.Budget
  alias Beam.Runs
  alias BeamWeb.Auth, as: WebAuth
  alias BeamWeb.RunComponents
  @max_events_in_memory 200
  use BeamWeb, :html
  import Phoenix.LiveView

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

  def handle_event("toggle_events_details", _params, socket) do
    {:noreply, assign(socket, :events_open?, not socket.assigns.events_open?)}
  end

  def handle_event("toggle_escalations_details", _params, socket) do
    {:noreply, assign(socket, :escalations_open?, not socket.assigns.escalations_open?)}
  end

  def handle_event("older_events", _, socket) do
    events = socket.assigns.older_events || socket.assigns.events

    case events do
      [%{seq: before} | _] when before > 1 ->
        older =
          Runs.list_events_since(
            socket.assigns.run.id,
            max(0, before - @max_events_in_memory - 1),
            min(before - 1, @max_events_in_memory)
          )

        {:noreply, assign(socket, :older_events, older)}

      _ ->
        {:noreply, socket}
    end
  end

  def handle_event("latest_events", _, socket), do: {:noreply, assign(socket, :older_events, nil)}

  def handle_event("toggle_all_events", _params, socket) do
    {:noreply,
     socket
     |> assign(:events_open?, true)
     |> assign(:show_all_events, not socket.assigns.show_all_events)}
  end

  def handle_event("queue_correction", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      corr = Map.get(params, "correction", params)
      raw_note = corr |> Map.get("note", "") |> to_string()
      note = String.trim(raw_note)
      req_id = RequestIds.extract_request_id(corr, socket, :queue_correction)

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
             |> RequestIds.rotate_request_id(:queue_correction)
             |> assign(:correction_note, "")
             |> Snapshot.reload_full_snapshot()
             |> put_flash(
               :info,
               "Correction queued against plan revision r#{run.current_plan_revision} for the next planner boundary."
             )}

          {:error, {:stale_plan_revision, info}} ->
            {:noreply,
             socket
             |> assign(:correction_note, raw_note)
             |> Snapshot.reload_full_snapshot()
             |> put_flash(
               :error,
               "Plan revision advanced (expected r#{info.expected}, submitted r#{info.provided}). Reloaded latest revision."
             )}

          {:error, reason} ->
            {:noreply,
             socket
             |> assign(:correction_note, raw_note)
             |> put_flash(
               :error,
               "Could not queue correction: #{RunComponents.format_reason(reason)}"
             )}
        end
      end
    end)
  end

  def handle_event("pause_run", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      req_id = RequestIds.extract_request_id(params, socket, :pause_run)

      case Runs.pause_run(run.id, %{request_id: req_id}, socket.assigns.current_operator) do
        {:ok, _updated} ->
          {:noreply,
           socket
           |> RequestIds.rotate_request_id(:pause_run)
           |> Snapshot.reload_full_snapshot()
           |> put_flash(:info, "Paused new task claims. In-flight workers will finish cleanly.")}

        {:error, reason} ->
          {:noreply,
           put_flash(
             socket,
             :error,
             "Could not pause run: #{RunComponents.format_reason(reason)}"
           )}
      end
    end)
  end

  def handle_event("resume_run", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      req_id = RequestIds.extract_request_id(params, socket, :resume_run)

      case Runs.resume_run(run.id, %{request_id: req_id}, socket.assigns.current_operator) do
        {:ok, _updated} ->
          {:noreply,
           socket
           |> RequestIds.rotate_request_id(:resume_run)
           |> Snapshot.reload_full_snapshot()
           |> put_flash(:info, "Resumed run task admissions.")}

        {:error, reason} ->
          {:noreply,
           put_flash(
             socket,
             :error,
             "Could not resume run: #{RunComponents.format_reason(reason)}"
           )}
      end
    end)
  end

  def handle_event("cancel_run", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      req_id = RequestIds.extract_request_id(params, socket, :cancel_run)

      case Runs.cancel_run(
             run.id,
             %{request_id: req_id, reason: "Cancelled by operator from RunLive"},
             socket.assigns.current_operator
           ) do
        {:ok, _updated} ->
          {:noreply,
           socket
           |> RequestIds.rotate_request_id(:cancel_run)
           |> Snapshot.reload_full_snapshot()
           |> put_flash(:info, "Run cancelled and active run slot released.")}

        {:error, reason} ->
          {:noreply,
           put_flash(
             socket,
             :error,
             "Could not cancel run: #{RunComponents.format_reason(reason)}"
           )}
      end
    end)
  end

  def handle_event("toggle_snapshot_form", _params, socket) do
    {:noreply, assign(socket, :show_snapshot_form, not socket.assigns.show_snapshot_form)}
  end

  def handle_event("attach_snapshot", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      snap = Map.get(params, "snapshot", params)
      raw_name = snap |> Map.get("name", "") |> to_string()
      raw_ref = snap |> Map.get("source_ref", "") |> to_string()
      raw_notes = snap |> Map.get("notes", "") |> to_string()
      name = String.trim(raw_name)
      source_ref = String.trim(raw_ref)
      notes = String.trim(raw_notes)
      req_id = RequestIds.extract_request_id(snap, socket, :attach_snapshot)
      submitted_form = %{"name" => raw_name, "source_ref" => raw_ref, "notes" => raw_notes}

      if name == "" and source_ref == "" do
        {:noreply,
         socket
         |> assign(:snapshot_form, submitted_form)
         |> put_flash(:error, "Provide a snapshot name or reference path.")}
      else
        resolved_ref = if(source_ref == "", do: "snapshot://local/#{name}", else: source_ref)

        payload =
          %{
            "kind" => "imported_snapshot",
            "name" => if(name == "", do: "sanitized-snapshot", else: name),
            "source_ref" => resolved_ref,
            "notes" => notes,
            "request_id" => req_id
          }
          |> Presentation.maybe_put_host_path(source_ref)

        case Runs.attach_snapshot(run.id, payload, socket.assigns.current_operator) do
          {:ok, _updated} ->
            {:noreply,
             socket
             |> RequestIds.rotate_request_id(:attach_snapshot)
             |> assign(:show_snapshot_form, false)
             |> assign(:snapshot_form, %{"name" => "", "source_ref" => "", "notes" => ""})
             |> Snapshot.reload_full_snapshot()
             |> put_flash(:info, "Attached sanitized snapshot to run data sources.")}

          {:error, reason} ->
            {:noreply,
             socket
             |> assign(:snapshot_form, submitted_form)
             |> put_flash(
               :error,
               "Could not attach snapshot: #{RunComponents.format_reason(reason)}"
             )}
        end
      end
    end)
  end

  def handle_event("record_human_critical_review", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      candidate_sha = run.candidate_commit_sha

      confirmed_sha =
        Map.get(params, "candidate_commit_sha") || Map.get(params, "confirm_candidate_sha")

      req_id =
        RequestIds.extract_request_id(params, socket, :human_critical_review)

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
               |> RequestIds.rotate_request_id(:human_critical_review)
               |> Snapshot.reload_full_snapshot()
               |> put_flash(
                 :info,
                 "Recorded human Critical review bound to commit #{RunComponents.short_sha(candidate_sha)}."
               )}

            {:error, reason} ->
              {:noreply,
               put_flash(
                 socket,
                 :error,
                 "Could not record human review: #{RunComponents.format_reason(reason)}"
               )}
          end
      end
    end)
  end

  def handle_event("increase_opus_budget", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run

      req_id =
        RequestIds.extract_request_id(params, socket, :increase_opus_budget)

      case Budget.increase_opus_budget(
             run.id,
             %{
               delta: 1,
               request_id: req_id,
               reason: "Operator approved +1 Opus turn from RunLive"
             },
             socket.assigns.current_operator
           ) do
        {:ok, updated} ->
          {:noreply,
           socket
           |> RequestIds.rotate_request_id(:increase_opus_budget)
           |> Snapshot.reload_full_snapshot()
           |> put_flash(
             :info,
             "Increased Opus turn allowance to #{updated.opus_turn_allowance} (+1 turn)."
           )}

        {:error, reason} ->
          {:noreply,
           put_flash(
             socket,
             :error,
             "Could not increase Opus budget: #{RunComponents.format_reason(reason)}"
           )}
      end
    end)
  end

  def handle_event("resolve_effort_mismatch", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      run = socket.assigns.run
      operator = socket.assigns.current_operator

      req_id =
        RequestIds.extract_request_id(params, socket, :resolve_effort_mismatch)

      Auth.authorize!(operator, :resolve_effort_mismatch, {:run, run.id})

      decision_result =
        case Approvals.list_decisions(run.id,
               status: "pending",
               decision_kind: "effort_mismatch_fallback",
               limit: 1
             ) do
          [existing | _] ->
            {:ok, existing}

          [] ->
            mismatch =
              socket.assigns.effort_mismatch ||
                Presentation.decode_effort_mismatch(run.effort_mismatch_json) ||
                %{}

            Approvals.create_request(%{
              run_id: run.id,
              decision_kind: "effort_mismatch_fallback",
              agent_rationale:
                mismatch["message"] ||
                  "Requested reasoning effort could not be verified on active ACP session; downgrade to Haiku standard with zero silent Opus spend.",
              resource_canonical: %{
                "fallback_policy" => "downgrade_to_haiku_standard",
                "requested_effort" =>
                  mismatch["requested_effort"] || run.requested_effort || "max",
                "active_effort" => mismatch["active_effort"] || run.active_effort || "default"
              }
            })
        end

      result =
        with {:ok, decision} <- decision_result do
          Approvals.decide(
            operator,
            decision.id,
            :approve_once,
            %{
              request_id: req_id,
              expected_binding_digest: decision.request_binding_digest,
              expected_policy_version: decision.policy_version,
              effort_fallback_policy: "downgrade_to_haiku_standard",
              decision_note:
                "Resolved effort mismatch without silent Opus spend (downgrade to Haiku standard)"
            }
          )
        end

      case result do
        {:ok, _} ->
          {:noreply,
           socket
           |> RequestIds.rotate_request_id(:resolve_effort_mismatch)
           |> Snapshot.reload_full_snapshot()
           |> put_flash(
             :info,
             "Effort mismatch resolved: switched fallback policy to Haiku standard (zero silent Opus spend)."
           )}

        {:error, reason} ->
          {:noreply,
           put_flash(
             socket,
             :error,
             "Could not resolve effort mismatch: #{RunComponents.format_reason(reason)}"
           )}
      end
    end)
  end
end
