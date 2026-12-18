defmodule Beam.Approvals.Effects do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Decisions
  alias Beam.Approvals.FetchResults
  alias Beam.Approvals.FixtureValidation
  alias Beam.Approvals.Persistence
  alias Beam.Approvals.Resources
  alias Beam.Events
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Validations

  def apply_approve_once_effect!(repo, decision, run, task, params, actor, now_utc, now_iso) do
    active_sha = DecisionContext.active_commit_sha(run)

    case decision.decision_kind do
      "human_critical_review" ->
        repo.query!(
          """
          UPDATE runs
          SET human_critical_review_candidate_sha = ?1,
              updated_at = ?2
          WHERE id = ?3
          """,
          [active_sha, now_iso, run.id]
        )

        []

      "budget_increase" ->
        delta =
          case DecisionContext.validate_budget_increase_params(decision, params) do
            {:ok, bound_delta} -> bound_delta
            {:error, reason} -> repo.rollback(reason)
          end

        repo.query!(
          """
          UPDATE runs
          SET opus_turn_allowance = opus_turn_allowance + ?1,
              updated_at = ?2
          WHERE id = ?3
          """,
          [delta, now_iso, run.id]
        )

        []

      "effort_mismatch_fallback" ->
        if DecisionContext.invalid_effort_fallback_param?(params) do
          repo.rollback(:silent_opus_fallback_forbidden)
        end

        # Atomically clear effort_mismatch_json and switch fallback policy to Haiku standard (NEVER silent Opus!).
        repo.query!(
          """
          UPDATE runs
          SET effort_mismatch_json = NULL,
              effort_fallback_policy = 'downgrade_to_haiku_standard',
              active_planner = CASE WHEN active_planner = 'haiku_max' THEN 'haiku_5_5' ELSE active_planner END,
              requested_effort = 'default',
              active_effort = 'default',
              status = CASE WHEN status = 'blocked' THEN 'running' ELSE status END,
              blocker_summary = CASE WHEN status = 'blocked' THEN NULL ELSE blocker_summary END,
              updated_at = ?1
          WHERE id = ?2
          """,
          [now_iso, run.id]
        )

        unblocked_count =
          if task do
            %{num_rows: c1} =
              repo.query!(
                """
                UPDATE tasks
                SET status = 'ready',
                    active_attempt_id = NULL,
                    updated_at = ?1
                WHERE id = ?2 AND status IN ('awaiting_approval', 'blocked')
                """,
                [now_iso, task.id]
              )

            %{num_rows: c2} =
              repo.query!(
                """
                UPDATE tasks
                SET status = 'ready',
                    active_attempt_id = NULL,
                    updated_at = ?1
                WHERE run_id = ?2
                  AND id != ?3
                  AND status IN ('awaiting_approval', 'blocked')
                  AND NOT EXISTS (
                    SELECT 1 FROM pending_decisions pd
                    WHERE pd.task_id = tasks.id
                      AND pd.id != ?4
                      AND pd.status IN ('pending', 'blocked_no_override')
                  )
                """,
                [now_iso, run.id, task.id, decision.id]
              )

            c1 + c2
          else
            %{num_rows: c} =
              repo.query!(
                """
                UPDATE tasks
                SET status = 'ready',
                    active_attempt_id = NULL,
                    updated_at = ?1
                WHERE run_id = ?2
                  AND status IN ('awaiting_approval', 'blocked')
                  AND NOT EXISTS (
                    SELECT 1 FROM pending_decisions pd
                    WHERE pd.task_id = tasks.id
                      AND pd.id != ?3
                      AND pd.status IN ('pending', 'blocked_no_override')
                  )
                """,
                [now_iso, run.id, decision.id]
              )

            c
          end

        effort_event =
          Events.append_event!(
            run.id,
            %{
              event_type: "effort_mismatch_resolved",
              entity_type: "run",
              entity_id: run.id,
              actor: actor.id,
              occurred_at: now_utc,
              payload: %{
                decision_id: decision.id,
                task_id: decision.task_id,
                effort_fallback_policy: "downgrade_to_haiku_standard",
                silent_opus_spend: false,
                unblocked_task_count: unblocked_count
              }
            },
            repo: repo
          )

        [effort_event]

      kind when kind in ["git_publish_pr", "scope_expansion"] ->
        if task do
          repo.query!(
            """
            UPDATE tasks
            SET status = 'ready',
                updated_at = ?1
            WHERE id = ?2 AND status = 'awaiting_approval'
            """,
            [now_iso, task.id]
          )
        end

        []

      _ ->
        []
    end
  end

  # ---------------------------------------------------------------------------
  # Post-Commit Fetch Execution & Finalization
  # ---------------------------------------------------------------------------

  def handle_post_commit_fetch(decision, ext_action, event, repo, opts) do
    case Keyword.get(opts, :execute_fetch, :sync) do
      false ->
        {:ok, %{decision: decision, external_action: ext_action, event: event, replayed: false}}

      :async ->
        dynamic_repo = Persistence.capture_dynamic_repo(repo)
        async_opts = Keyword.put(opts, :dynamic_repo, dynamic_repo)

        start_async_fetch(decision.id, repo, async_opts)
        {:ok, %{decision: decision, external_action: ext_action, event: event, replayed: false}}

      _sync ->
        case Decisions.execute_approved_fetch(decision.id, opts) do
          {:ok, fetch_info} ->
            {:ok,
             %{
               decision: decision,
               external_action: fetch_info.external_action,
               artifact: fetch_info[:artifact],
               fetch_result: fetch_info[:fetch_result],
               event: event,
               fetch_event: fetch_info[:event],
               replayed: false
             }}

          {:error, reason} ->
            {:error, {:fetch_failed, reason}}
        end
    end
  end

  defp start_async_fetch(decision_id, repo, opts) do
    fun = fn ->
      Persistence.with_optional_dynamic_repo(
        repo,
        Keyword.get(opts, :dynamic_repo),
        fn ->
          _ = Decisions.execute_approved_fetch(decision_id, opts)
          :ok
        end
      )
    end

    if Process.whereis(Beam.AsyncTasks) do
      _ = Elixir.Task.Supervisor.start_child(Beam.AsyncTasks, fun)
    else
      _ = Kernel.spawn(fun)
    end

    :ok
  end

  def prepare_fetch_in_flight(repo, decision_id, now_utc) do
    case repo.get(PendingDecision, decision_id) do
      nil ->
        {:error, :not_found}

      %PendingDecision{decision_kind: kind} when kind != "test_access_fetch" ->
        {:error, :not_a_fetch_decision}

      %PendingDecision{status: status} when status != "approved_consumed" ->
        {:error, {:decision_not_approved, status}}

      %PendingDecision{} = decision ->
        ext_action = DecisionContext.load_fetch_external_action(repo, decision)

        case ext_action do
          nil ->
            {:error, :external_action_not_found}

          %ExternalAction{status: "succeeded"} = done ->
            artifact =
              if done.stored_artifact_id,
                do: repo.get(ArtifactRecord, done.stored_artifact_id),
                else: nil

            {:ok, {:already_succeeded, decision, done, artifact}}

          %ExternalAction{status: "uncertain_needs_reconcile"} ->
            {:error, :reconcile_uncertain_fetch_first}

          %ExternalAction{status: "in_flight"} ->
            {:error, :fetch_already_in_flight}

          %ExternalAction{status: status} when status in ["failed", "aborted"] ->
            {:error, {:external_action_terminal, status}}

          %ExternalAction{status: "planned"} = planned ->
            now_iso = Validations.iso8601_usec(now_utc)

            %{num_rows: changed} =
              repo.query!(
                """
                UPDATE external_actions
                SET status = 'in_flight',
                    dispatched_at = ?1,
                    updated_at = ?1
                WHERE id = ?2 AND status = 'planned'
                """,
                [now_iso, planned.id]
              )

            if changed != 1 do
              {:error, :fetch_already_in_flight}
            else
              {:ok, {:ready_to_fetch, decision, repo.get!(ExternalAction, planned.id)}}
            end
        end
    end
  end

  def run_connector_fetch_and_finalize(repo, decision, ext_action, opts, broadcast?) do
    target_params = Resources.decode_json_map(ext_action.target_params_json)
    connector_opts = Keyword.get(opts, :connector_opts, [])

    connector_opts =
      if Keyword.has_key?(opts, :fixtures_dir) do
        Keyword.put(connector_opts, :fixtures_dir, Keyword.get(opts, :fixtures_dir))
      else
        connector_opts
      end

    connector_opts =
      if Keyword.has_key?(opts, :connector_adapter) do
        Keyword.put(connector_opts, :connector_adapter, Keyword.get(opts, :connector_adapter))
      else
        connector_opts
      end

    effective_max_bytes =
      FixtureValidation.resolve_effective_max_bytes(target_params, opts)

    fetch_spec =
      target_params
      |> Map.put("external_action_id", ext_action.id)
      |> Map.put("run_id", ext_action.run_id)
      |> Map.put("task_id", ext_action.task_id)
      |> Map.put("check_name", decision.check_name)
      |> Map.put("max_bytes", effective_max_bytes)
      |> Resources.maybe_put_map("fixtures_dir", Keyword.get(opts, :fixtures_dir))

    # Execute trusted connector strictly OUTSIDE any SQLite transaction!
    case Source.fetch_pinned(fetch_spec, connector_opts) do
      {:ok, %FetchResult{} = fetch_result} ->
        case verify_fetched_fixture_on_disk(
               fetch_result,
               ext_action,
               fetch_spec,
               effective_max_bytes,
               connector_opts,
               opts
             ) do
          :ok ->
            now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

            tx_res =
              Persistence.run_in_immediate_tx(repo, fn ->
                FetchResults.finalize_connector_fetch_tx(
                  repo,
                  ext_action,
                  decision,
                  fetch_result,
                  now_utc,
                  false
                )
              end)

            case tx_res do
              {:ok, %{event: event} = result} ->
                if broadcast? and event, do: Events.broadcast_after_commit(event)
                Persistence.safe_kick_scheduler(ext_action.run_id, repo, opts)
                {:ok, result}

              {:error, reason} ->
                {:error, reason}
            end

          {:error, reason} ->
            FetchResults.mark_fetch_failed(
              repo,
              ext_action,
              reason,
              opts,
              broadcast?
            )
        end

      {:error, reason} ->
        FetchResults.mark_fetch_failed(repo, ext_action, reason, opts, broadcast?)
    end
  end

  def verify_reconciled_fetch_result(%ExternalAction{} = ext_action, %FetchResult{} = res, opts) do
    target_params = Resources.decode_json_map(ext_action.target_params_json)
    connector_opts = Keyword.get(opts, :connector_opts, [])

    effective_max_bytes =
      FixtureValidation.resolve_effective_max_bytes(target_params, opts)

    fetch_spec =
      target_params
      |> Map.put("external_action_id", ext_action.id)
      |> Map.put("max_bytes", effective_max_bytes)

    verify_fetched_fixture_on_disk(
      res,
      ext_action,
      fetch_spec,
      effective_max_bytes,
      connector_opts,
      opts
    )
  end

  defp verify_fetched_fixture_on_disk(
         %FetchResult{} = res,
         %ExternalAction{} = ext_action,
         fetch_spec,
         effective_max_bytes,
         connector_opts,
         opts
       ) do
    fixtures_dir =
      Keyword.get(opts, :fixtures_dir) ||
        Keyword.get(connector_opts, :fixtures_dir) ||
        Source.default_fixtures_dir()

    target_params = Resources.decode_json_map(ext_action.target_params_json)

    with :ok <- FixtureValidation.verify_external_action_binding(ext_action, res),
         :ok <-
           FixtureValidation.verify_resource_canonical_matches(
             target_params,
             res.resource_canonical
           ),
         :ok <- FixtureValidation.verify_valid_sha256(res.content_sha256),
         :ok <-
           FixtureValidation.verify_byte_size_ceiling(
             res.byte_size,
             effective_max_bytes
           ),
         :ok <-
           FixtureValidation.verify_fixture_path_containment(
             res.fixture_path,
             fixtures_dir,
             res.content_sha256,
             effective_max_bytes
           ),
         {:ok, raw} <- File.read(res.fixture_path),
         :ok <-
           FixtureValidation.verify_byte_size_ceiling(
             byte_size(raw),
             effective_max_bytes
           ),
         {:ok, validated} <- Source.validate_payload(raw, fetch_spec, connector_opts),
         true <-
           validated.content_sha256 == res.content_sha256 and validated.byte_size == res.byte_size do
      :ok
    else
      {:error, {:fixture_verification_failed, _} = wrapped} -> {:error, wrapped}
      {:error, reason} -> {:error, {:fixture_verification_failed, reason}}
      false -> {:error, {:fixture_verification_failed, :digest_or_size_mismatch}}
    end
  end
end
