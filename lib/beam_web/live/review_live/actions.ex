defmodule BeamWeb.ReviewLive.Actions do
  @moduledoc false
  alias BeamWeb.ReviewLive.Evidence
  alias BeamWeb.ReviewLive.Presentation

  import BeamWeb.RunComponents, only: [short_sha: 1, short_id: 1, format_reason: 1]
  alias Beam.Budget
  alias Beam.Events
  alias Beam.Publishing
  alias Beam.Schemas.Validations
  alias BeamWeb.Auth, as: WebAuth
  alias BeamWeb.NavHooks
  use BeamWeb, :html
  import Phoenix.LiveView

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
     |> assign(:diff_cache_key, nil)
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

  def handle_params(%{"id" => run_id}, _uri, socket) when is_binary(run_id) and run_id != "" do
    reset_defaults? =
      socket.assigns.run_id != run_id or not socket.assigns.branch_defaults_initialized?

    socket =
      socket
      |> assign(:run_id, run_id)
      |> ensure_run_subscription(run_id)
      |> Evidence.load_review_state(reset_defaults?: reset_defaults?)

    {:noreply, socket}
  end

  def handle_params(_params, _uri, socket) do
    {:noreply, assign(socket, :run_not_found?, true)}
  end

  # ---------------------------------------------------------------------------
  # Server-Authorized Events
  # ---------------------------------------------------------------------------

  def handle_event("update_publish_form", params, socket) do
    socket =
      socket
      |> Evidence.apply_publish_form_params(params)
      |> Evidence.refresh_publish_gates()

    {:noreply, socket}
  end

  def handle_event("update_human_review_note", params, socket) do
    note = Map.get(params, "note", socket.assigns.human_review_note)
    {:noreply, assign(socket, :human_review_note, note)}
  end

  def handle_event("record_human_critical_review", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator
      run = socket.assigns.run

      if is_nil(run) do
        {:noreply, put_flash(socket, :error, "Run not found.")}
      else
        candidate_sha =
          Presentation.non_blank(params["candidate_commit_sha"]) ||
            run.candidate_commit_sha ||
            run.head_commit_sha

        request_id =
          Presentation.non_blank(params["request_id"]) ||
            socket.assigns.human_review_request_id

        note =
          Presentation.non_blank(params["note"]) ||
            Presentation.non_blank(socket.assigns.human_review_note) ||
            "Human critical review approved"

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
             |> Evidence.load_review_state()
             |> NavHooks.refresh_nav_assigns()}

          {:error, reason} ->
            {:noreply,
             socket
             |> put_flash(
               :error,
               "Unable to record human Critical review: #{format_reason(reason)}"
             )
             |> Evidence.load_review_state()
             |> NavHooks.refresh_nav_assigns()}
        end
      end
    end)
  end

  def handle_event("increase_opus_budget", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator
      run = socket.assigns.run

      if is_nil(run) do
        {:noreply, put_flash(socket, :error, "Run not found.")}
      else
        delta = Presentation.parse_pos_int(params["delta"], 1)

        request_id =
          Presentation.non_blank(params["request_id"]) ||
            socket.assigns.budget_increase_request_id

        reason =
          Presentation.non_blank(params["reason"]) ||
            "Operator approved +#{delta} Opus turn from Review"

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
             |> Evidence.load_review_state()
             |> NavHooks.refresh_nav_assigns()}

          {:error, reason} ->
            {:noreply,
             socket
             |> put_flash(:error, "Unable to increase Opus budget: #{format_reason(reason)}")
             |> Evidence.load_review_state()
             |> NavHooks.refresh_nav_assigns()}
        end
      end
    end)
  end

  def handle_event("submit_delivery_action", params, socket) do
    socket = Evidence.maybe_apply_publish_form_params(socket, params)

    case params["delivery_action"] do
      "deliver_local_branch" ->
        # Drop any stale branch_slug so we use the live slug derived from submitted target_branch
        do_deliver_local_branch(Map.delete(params, "branch_slug"), socket)

      _ ->
        do_open_publish_modal(params, socket)
    end
  end

  def handle_event("deliver_local_branch", params, socket) do
    socket = Evidence.maybe_apply_publish_form_params(socket, params)
    do_deliver_local_branch(params, socket)
  end

  def handle_event("open_publish_modal", params, socket) do
    do_open_publish_modal(params, socket)
  end

  def handle_event("close_publish_modal", _params, socket) do
    {:noreply, assign(socket, :show_publish_modal, false)}
  end

  def handle_event("confirm_publish_draft_pr", params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator
      run = socket.assigns.run

      if is_nil(run) do
        {:noreply, put_flash(socket, :error, "Run not found.")}
      else
        # Always re-read fresh DB state to verify composite_binding_digest before dispatch
        fresh_socket = Evidence.load_review_state(socket)
        live_digest = fresh_socket.assigns.composite_binding_digest

        submitted_digest =
          Presentation.non_blank(params["composite_binding_digest"])

        cond do
          is_binary(live_digest) and submitted_digest != live_digest ->
            {:noreply,
             fresh_socket
             |> assign(:show_publish_modal, false)
             |> put_flash(
               :error,
               "Publish rejected: evidence composite binding digest is missing or drifted since confirmation was opened."
             )}

          true ->
            request_id =
              Presentation.non_blank(params["request_id"]) ||
                fresh_socket.assigns.publish_pr_request_id

            target_branch =
              Presentation.non_blank(params["target_branch"]) ||
                fresh_socket.assigns.target_branch

            base_branch =
              Presentation.non_blank(params["base_branch"]) ||
                fresh_socket.assigns.base_branch

            candidate_sha =
              Presentation.non_blank(params["candidate_commit_sha"]) ||
                fresh_socket.assigns.run.candidate_commit_sha

            title =
              Presentation.non_blank(params["title"]) ||
                fresh_socket.assigns.pr_title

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

                verb =
                  if fresh_socket.assigns.gates.publisher == Beam.Git.FakeProvider,
                    do: "Simulation: #{verb}",
                    else: verb

                {:noreply,
                 fresh_socket
                 |> assign(:show_publish_modal, false)
                 |> assign(:publish_pr_request_id, Validations.uuid7())
                 |> assign(:restored_pr_id, if(restored?, do: pr.id, else: nil))
                 |> put_flash(:info, "#{verb} ##{pr.number} (#{pr.url}).")
                 |> Evidence.load_review_state()
                 |> NavHooks.refresh_nav_assigns()}

              {:error, {:local_branch_only, safety_decision}} ->
                {:noreply,
                 fresh_socket
                 |> assign(:show_publish_modal, false)
                 |> put_flash(
                   :error,
                   "Remote push blocked by safety policy (#{safety_decision.blocker_code}): #{safety_decision.message} Use local branch delivery (#{fresh_socket.assigns.local_branch_preview || safety_decision.local_branch})."
                 )
                 |> Evidence.load_review_state()
                 |> NavHooks.refresh_nav_assigns()}

              {:error, reason} ->
                {:noreply,
                 fresh_socket
                 |> assign(:show_publish_modal, false)
                 |> put_flash(
                   :error,
                   "Draft PR publication rejected: #{Presentation.format_publish_error(reason)}"
                 )
                 |> Evidence.load_review_state()
                 |> NavHooks.refresh_nav_assigns()}
            end
        end
      end
    end)
  end

  defp do_deliver_local_branch(params, socket) do
    WebAuth.with_authorized_event(socket, fn ->
      operator = socket.assigns.current_operator
      run = socket.assigns.run

      if is_nil(run) do
        {:noreply, put_flash(socket, :error, "Run not found.")}
      else
        request_id =
          Presentation.non_blank(params["request_id"]) ||
            socket.assigns.local_branch_request_id

        candidate_sha =
          Presentation.non_blank(params["candidate_commit_sha"]) ||
            run.candidate_commit_sha

        branch_slug =
          Presentation.non_blank(params["branch_slug"]) ||
            Presentation.non_blank(socket.assigns.local_branch_slug) ||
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
             |> Evidence.load_review_state()
             |> NavHooks.refresh_nav_assigns()}

          {:error, reason} ->
            {:noreply,
             socket
             |> put_flash(
               :error,
               "Local branch delivery blocked: #{Presentation.format_publish_error(reason)}"
             )
             |> Evidence.load_review_state()
             |> NavHooks.refresh_nav_assigns()}
        end
      end
    end)
  end

  defp do_open_publish_modal(params, socket) do
    socket =
      socket
      |> Evidence.maybe_apply_publish_form_params(params)
      |> Evidence.load_review_state()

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

  def handle_info({:run_event, event}, socket) do
    if is_map(event) and event.run_id == socket.assigns.run_id do
      {:noreply, Evidence.load_review_state(socket)}
    else
      {:noreply, socket}
    end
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
end
