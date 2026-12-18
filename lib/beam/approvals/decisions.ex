defmodule Beam.Approvals.Decisions do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Effects
  alias Beam.Approvals.FetchResults
  alias Beam.Approvals.Persistence
  alias Beam.Approvals.Receipts
  alias Beam.Approvals.Resources
  import Ecto.Query
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Auth.Operator
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations

  def get_decision(id, opts \\ []) when is_binary(id) do
    repo = Keyword.get(opts, :repo, Repo)
    preload = Keyword.get(opts, :preload, [])

    case repo.get(PendingDecision, id) do
      nil -> nil
      decision when preload == [] -> decision
      decision -> repo.preload(decision, preload)
    end
  end

  def list_decisions(run_id_or_all \\ :all, opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    query =
      PendingDecision
      |> Persistence.maybe_filter_run(run_id_or_all)
      |> Persistence.maybe_filter_status(Keyword.get(opts, :status))
      |> Persistence.maybe_filter_field(
        :policy_outcome,
        Keyword.get(opts, :policy_outcome)
      )
      |> Persistence.maybe_filter_field(
        :decision_kind,
        Keyword.get(opts, :decision_kind)
      )
      |> Persistence.maybe_filter_field(:task_id, Keyword.get(opts, :task_id))
      |> order_by([d], desc: d.inserted_at, desc: d.id)
      |> Persistence.maybe_limit(Keyword.get(opts, :limit))

    repo.all(query)
  end

  def list_pending(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    PendingDecision
    |> Persistence.maybe_filter_run(Keyword.get(opts, :run_id, :all))
    |> where([d], d.status == "pending")
    |> order_by([d], asc: d.expires_at, asc: d.inserted_at)
    |> Persistence.maybe_limit(Keyword.get(opts, :limit))
    |> repo.all()
  end

  # ---------------------------------------------------------------------------
  # Creating Pending Approval Requests & Non-Overridable Blocked Records
  # ---------------------------------------------------------------------------

  def create_request(attrs, opts \\ []) when is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    run_id = Resources.fetch_str(attrs, :run_id)
    task_id = Resources.fetch_str(attrs, :task_id)
    attempt_id = Resources.fetch_str(attrs, :attempt_id)

    if is_nil(run_id) do
      {:error, :missing_run_id}
    else
      with {:ok, run, project, task} <- Beam.Approvals.Drift.load_context(repo, run_id, task_id) do
        decision_kind = DecisionContext.resolve_decision_kind(attrs)

        if Beam.Approvals.Drift.has_uncertain_external_action?(
             repo,
             run.id,
             task && task.id,
             nil,
             decision_kind
           ) do
          {:error, :reconcile_uncertain_fetch_first}
        else
          if decision_kind == "test_access_fetch" do
            Beam.Approvals.Requests.create_test_access_request(
              repo,
              run,
              project,
              task,
              attempt_id,
              attrs,
              opts,
              now_utc,
              broadcast?
            )
          else
            Beam.Approvals.Requests.create_general_request(
              repo,
              run,
              project,
              task,
              attempt_id,
              decision_kind,
              attrs,
              opts,
              now_utc,
              broadcast?
            )
          end
        end
      end
    end
  end

  def create_blocked_record(attrs, opts \\ []) when is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    run_id = Resources.fetch_str(attrs, :run_id)
    task_id = Resources.fetch_str(attrs, :task_id)
    attempt_id = Resources.fetch_str(attrs, :attempt_id)

    if is_nil(run_id) do
      {:error, :missing_run_id}
    else
      with {:ok, run, project, task} <- Beam.Approvals.Drift.load_context(repo, run_id, task_id) do
        policy_decision = Resources.fetch_any(attrs, :policy_decision)

        Receipts.persist_blocked_decision(
          repo,
          run,
          project,
          task,
          attempt_id,
          attrs,
          policy_decision,
          now_utc,
          opts,
          broadcast?
        )
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Atomic Single-Use Decision Consumption (§3.4(c))
  # ---------------------------------------------------------------------------

  def decide(actor_or_run_id, decision_id, action, params \\ %{}, opts_or_actor \\ [])

  def decide(run_id, decision_id, action, params, %Operator{} = actor)
      when is_binary(run_id) and is_binary(decision_id) do
    merged_params = Map.put(params || %{}, :run_id, run_id)
    decide(actor, decision_id, action, merged_params, [])
  end

  def decide(actor, decision_id, action, params, opts)
      when is_binary(decision_id) and is_list(opts) do
    params = if is_map(params), do: params, else: %{}
    normalized_action = DecisionContext.normalize_action(action)

    auth_action =
      if is_atom(normalized_action), do: normalized_action, else: :invalid_decision_action

    # Re-verify operator authorization against live operator.token BEFORE any DB mutation
    Auth.authorize!(actor, auth_action, {:decision, decision_id})

    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    tx_result =
      Persistence.run_in_immediate_tx(repo, fn ->
        Receipts.do_decide_tx(
          repo,
          actor,
          decision_id,
          normalized_action,
          action,
          params,
          now_utc,
          opts
        )
      end)

    case tx_result do
      {:ok, {:replayed_ok, cached}} ->
        {:ok, Map.put(cached, :replayed, true)}

      {:ok, {:replayed_error, reason}} ->
        {:error, reason}

      {:ok, {:rejected, reason, events}} ->
        if broadcast? and events != [], do: Events.broadcast_after_commit(events)
        {:error, reason}

      {:ok, {:fetch_once_approved, decision, ext_action, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        Effects.handle_post_commit_fetch(decision, ext_action, event, repo, opts)

      {:ok, {:decided, decision, events, kick_scheduler?}} ->
        if broadcast? and events != [], do: Events.broadcast_after_commit(events)

        if kick_scheduler?,
          do: Persistence.safe_kick_scheduler(decision.run_id, repo, opts)

        {:ok, %{decision: decision, event: List.first(events), events: events, replayed: false}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Approved Connector Fetch Execution (Outside DB Transaction)
  # ---------------------------------------------------------------------------

  def execute_approved_fetch(decision_id, opts \\ []) when is_binary(decision_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    prepare_result =
      Persistence.run_in_immediate_tx(repo, fn ->
        Effects.prepare_fetch_in_flight(repo, decision_id, now_utc)
      end)

    case prepare_result do
      {:ok, {:already_succeeded, decision, ext_action, artifact}} ->
        {:ok,
         %{
           decision: decision,
           external_action: ext_action,
           artifact: artifact,
           already_succeeded: true
         }}

      {:ok, {:ready_to_fetch, decision, ext_action}} ->
        Effects.run_connector_fetch_and_finalize(
          repo,
          decision,
          ext_action,
          opts,
          broadcast?
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

  def finalize_reconciled_fetch(external_action_id, %FetchResult{} = fetch_result, opts \\ [])
      when is_binary(external_action_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    reconciled? = Keyword.get(opts, :reconciled, true)

    case repo.get(ExternalAction, external_action_id) do
      nil ->
        {:error, :external_action_not_found}

      %ExternalAction{status: "succeeded"} = already ->
        artifact =
          if already.stored_artifact_id,
            do: repo.get(ArtifactRecord, already.stored_artifact_id),
            else: nil

        {:ok,
         %{
           external_action: already,
           artifact: artifact,
           fetch_result: fetch_result,
           already_finalized: true
         }}

      %ExternalAction{} = pre_ext_action ->
        with :ok <-
               Effects.verify_reconciled_fetch_result(
                 pre_ext_action,
                 fetch_result,
                 opts
               ) do
          tx_result =
            Persistence.run_in_immediate_tx(repo, fn ->
              case repo.get(ExternalAction, external_action_id) do
                nil ->
                  {:error, :external_action_not_found}

                %ExternalAction{status: "succeeded"} = already ->
                  artifact =
                    if already.stored_artifact_id,
                      do: repo.get(ArtifactRecord, already.stored_artifact_id),
                      else: nil

                  {:ok, {:already_finalized, already, artifact}}

                %ExternalAction{} = ext_action ->
                  decision = repo.get!(PendingDecision, ext_action.pending_decision_id)

                  FetchResults.finalize_connector_fetch_tx(
                    repo,
                    ext_action,
                    decision,
                    fetch_result,
                    now_utc,
                    reconciled?
                  )
              end
            end)

          case tx_result do
            {:ok, {:already_finalized, ext_action, artifact}} ->
              {:ok,
               %{
                 external_action: ext_action,
                 artifact: artifact,
                 fetch_result: fetch_result,
                 already_finalized: true
               }}

            {:ok, %{event: event} = result} ->
              if broadcast? and event, do: Events.broadcast_after_commit(event)

              Persistence.safe_kick_scheduler(
                result.external_action.run_id,
                repo,
                opts
              )

              {:ok, result}

            {:error, reason} ->
              {:error, reason}
          end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Expiry & Drift Invalidation Sweeps
  # ---------------------------------------------------------------------------

  def expire_stale_decisions(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    run_id = Keyword.get(opts, :run_id)

    tx_result =
      Persistence.run_in_immediate_tx(repo, fn ->
        stale =
          PendingDecision
          |> Persistence.maybe_filter_run(run_id || :all)
          |> where([d], d.status == "pending" and d.expires_at <= ^now_utc)
          |> order_by([d], asc: d.expires_at, asc: d.id)
          |> repo.all()

        now_iso = Validations.iso8601_usec(now_utc)

        {expired_ids, events} =
          Enum.reduce(stale, {[], []}, fn decision, {ids_acc, ev_acc} ->
            %{num_rows: changed} =
              repo.query!(
                """
                UPDATE pending_decisions
                SET status = 'expired',
                    updated_at = ?1
                WHERE id = ?2 AND status = 'pending'
                """,
                [now_iso, decision.id]
              )

            if changed == 1 do
              if decision.task_id do
                repo.query!(
                  """
                  UPDATE tasks
                  SET status = 'blocked',
                      finding_status = 'unverified',
                      updated_at = ?1
                  WHERE id = ?2 AND status = 'awaiting_approval'
                  """,
                  [now_iso, decision.task_id]
                )
              end

              event =
                Events.append_event!(
                  decision.run_id,
                  %{
                    event_type: "decision_expired",
                    entity_type: "pending_decision",
                    entity_id: decision.id,
                    actor: "system",
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: decision.id,
                      decision_kind: decision.decision_kind,
                      task_id: decision.task_id,
                      expires_at: Validations.iso8601_usec(decision.expires_at)
                    }
                  },
                  repo: repo
                )

              {[decision.id | ids_acc], [event | ev_acc]}
            else
              {ids_acc, ev_acc}
            end
          end)

        {:ok,
         %{
           expired_ids: Enum.reverse(expired_ids),
           count: length(expired_ids),
           events: Enum.reverse(events)
         }}
      end)

    case tx_result do
      {:ok, %{events: events} = result} ->
        if broadcast? and events != [] and not repo.in_transaction?() do
          Events.broadcast_after_commit(events)
        end

        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end
end
