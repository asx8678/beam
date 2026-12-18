defmodule Beam.Budget.OpusTurns do
  @moduledoc false
  alias Beam.Budget.Accounting
  alias Beam.Budget.Persistence
  alias Beam.Budget.Summary
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.CreditLedgerEntry
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  @default_est_opus_micros 200_000

  def reserve_opus_turn(run_id, decision_id, purpose, opts \\ [])
      when is_binary(run_id) and is_binary(decision_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with {:ok, norm_purpose} <- Summary.normalize_purpose(purpose) do
      Persistence.with_optional_dynamic_repo(
        repo,
        Keyword.get(opts, :dynamic_repo),
        fn ->
          now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
          now_iso = Validations.iso8601_usec(now_utc)
          est_micros = max(0, Keyword.get(opts, :est_opus_micros, @default_est_opus_micros))
          actor = opts |> Keyword.get(:actor, "budget") |> to_string()

          tx_res =
            Persistence.run_in_immediate_tx(repo, fn ->
              case repo.get_by(BudgetReservation, run_id: run_id, decision_id: decision_id) do
                %BudgetReservation{} = existing ->
                  {:ok, {:idempotent, existing, []}}

                nil ->
                  do_reserve_opus_turn(
                    repo,
                    run_id,
                    decision_id,
                    norm_purpose,
                    est_micros,
                    actor,
                    now_utc,
                    now_iso,
                    opts
                  )
              end
            end)

          case tx_res do
            {:ok, {:idempotent, existing, _events}} ->
              {:ok, :idempotent_existing, existing}

            {:ok, {:reserved, reservation, events}} ->
              Persistence.maybe_broadcast(repo, broadcast?, events)
              {:ok, reservation}

            {:ok, {:rejected_committed, reason, events}} ->
              Persistence.maybe_broadcast(repo, broadcast?, events)
              {:error, reason}

            {:error, reason} ->
              {:error, reason}
          end
        end
      )
    end
  end

  defp do_reserve_opus_turn(
         repo,
         run_id,
         decision_id,
         purpose,
         est_micros,
         actor,
         now_utc,
         now_iso,
         opts
       ) do
    case repo.get(Run, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{} = run ->
        cond do
          Accounting.has_uncertain_reconciling?(repo, run_id) ->
            {:error, :reconciliation_required}

          Summary.exceeds_credit_stop_cap?(run, est_micros) ->
            stop_cap = Summary.effective_credit_stop_cap(run)

            event =
              Events.append_event!(
                run_id,
                %{
                  event_type: "paid_dispatch_stopped_credit_threshold",
                  entity_type: "run",
                  entity_id: run_id,
                  actor: actor,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision_id,
                    purpose: purpose,
                    model_id: "opus_5_5",
                    requested_estimate_micros: est_micros,
                    credits_reported_total_micros: run.credits_reported_total_micros,
                    credits_estimated_outstanding_micros:
                      run.credits_estimated_outstanding_micros,
                    effective_stop_cap_micros: stop_cap,
                    metering_delayed: run.metering_delayed
                  }
                },
                repo: repo
              )

            {:ok, {:rejected_committed, :credit_threshold_reached, [event]}}

          true ->
            consumed = Accounting.count_consumed_opus_turns(repo, run_id)
            remaining = run.opus_turn_allowance - consumed

            active_sha =
              Keyword.get(opts, :candidate_commit_sha) ||
                run.candidate_commit_sha ||
                run.head_commit_sha

            critical_review_satisfied? =
              is_binary(active_sha) and
                (run.opus_final_review_candidate_sha == active_sha or
                   run.human_critical_review_candidate_sha == active_sha)

            cond do
              remaining <= 0 ->
                event =
                  Events.append_event!(
                    run_id,
                    %{
                      event_type: "opus_budget_exhausted",
                      entity_type: "run",
                      entity_id: run_id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        decision_id: decision_id,
                        purpose: purpose,
                        opus_turn_allowance: run.opus_turn_allowance,
                        consumed: consumed
                      }
                    },
                    repo: repo
                  )

                {:ok, {:rejected_committed, :opus_allowance_exhausted, [event]}}

              run.risk_category == "critical" and purpose != "final_review" and
                not critical_review_satisfied? and remaining <= 1 ->
                {:error, :reserved_for_final_review}

              true ->
                res_id = Validations.uuid7()

                res_attrs = %{
                  id: res_id,
                  run_id: run_id,
                  decision_id: decision_id,
                  task_id: Keyword.get(opts, :task_id),
                  attempt_id: Keyword.get(opts, :attempt_id),
                  plan_revision: Keyword.get(opts, :plan_revision, run.current_plan_revision),
                  purpose: purpose,
                  status: "reserved",
                  model_id: "opus_5_5",
                  requested_effort: "low",
                  candidate_commit_sha: active_sha,
                  review_binding_digest: Keyword.get(opts, :review_binding_digest),
                  brief_sha256: Keyword.get(opts, :brief_sha256),
                  estimated_credits_micros: est_micros,
                  is_retry_of_id: Keyword.get(opts, :is_retry_of_id)
                }

                with {:ok, %BudgetReservation{} = reservation} <-
                       %BudgetReservation{}
                       |> BudgetReservation.changeset(res_attrs)
                       |> repo.insert() do
                  repo.query!(
                    """
                    UPDATE runs
                    SET opus_turns_reserved = opus_turns_reserved + 1,
                        credits_estimated_outstanding_micros = credits_estimated_outstanding_micros + ?1,
                        updated_at = ?2
                    WHERE id = ?3
                    """,
                    [est_micros, now_iso, run_id]
                  )

                  if est_micros > 0 do
                    %CreditLedgerEntry{}
                    |> CreditLedgerEntry.changeset(%{
                      id: Validations.uuid7(),
                      run_id: run_id,
                      task_id: reservation.task_id,
                      attempt_id: reservation.attempt_id,
                      budget_reservation_id: reservation.id,
                      model_id: "opus_5_5",
                      effort_level: "low",
                      entry_kind: "estimate_hold",
                      credits_micros: est_micros,
                      metering_state: "estimated",
                      recorded_at: now_utc
                    })
                    |> repo.insert!()
                  end

                  event =
                    Events.append_event!(
                      run_id,
                      %{
                        event_type: "opus_turn_reserved",
                        entity_type: "budget_reservation",
                        entity_id: reservation.id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          reservation_id: reservation.id,
                          decision_id: decision_id,
                          purpose: purpose,
                          plan_revision: reservation.plan_revision,
                          candidate_commit_sha: active_sha,
                          estimated_credits_micros: est_micros,
                          opus_turns_reserved: run.opus_turns_reserved + 1,
                          opus_turns_spent: run.opus_turns_spent,
                          opus_turn_allowance: run.opus_turn_allowance
                        }
                      },
                      repo: repo
                    )

                  {:ok, {:reserved, reservation, [event]}}
                end
            end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # 2. Dispatch, Complete, Uncertain, Reconcile & Pre-Dispatch Release
  # ---------------------------------------------------------------------------

  def mark_turn_dispatched(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        verified_effort = Keyword.get(opts, :verified_effort, "low")
        actor = opts |> Keyword.get(:actor, "budget") |> to_string()

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            case repo.get(BudgetReservation, reservation_id) do
              nil ->
                {:error, :reservation_not_found}

              %BudgetReservation{status: "dispatched"} = existing ->
                {:ok, {existing, []}}

              %BudgetReservation{status: "reserved"} = res ->
                updates =
                  %{
                    status: "dispatched",
                    verified_effort: verified_effort,
                    dispatched_at: now_utc
                  }
                  |> Persistence.maybe_put_opt(
                    :attempt_id,
                    Keyword.get(opts, :attempt_id)
                  )
                  |> Persistence.maybe_put_opt(
                    :brief_sha256,
                    Keyword.get(opts, :brief_sha256)
                  )

                with {:ok, updated} <-
                       res |> BudgetReservation.changeset(updates) |> repo.update() do
                  repo.query!(
                    """
                    UPDATE runs
                    SET opus_turns_reserved = MAX(0, opus_turns_reserved - 1),
                        opus_turns_spent = opus_turns_spent + 1,
                        updated_at = ?1
                    WHERE id = ?2
                    """,
                    [now_iso, res.run_id]
                  )

                  event =
                    Events.append_event!(
                      res.run_id,
                      %{
                        event_type: "opus_turn_dispatched",
                        entity_type: "budget_reservation",
                        entity_id: res.id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          reservation_id: res.id,
                          decision_id: res.decision_id,
                          purpose: res.purpose,
                          verified_effort: verified_effort,
                          brief_sha256: updated.brief_sha256
                        }
                      },
                      repo: repo
                    )

                  {:ok, {updated, [event]}}
                end

              %BudgetReservation{status: other} ->
                {:error, {:invalid_reservation_transition, other, "dispatched"}}
            end
          end)

        Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
      end
    )
  end

  def complete_opus_turn(reservation_id, result \\ %{}, opts \\ [])
      when is_binary(reservation_id) and is_map(result) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        actor = opts |> Keyword.get(:actor, "budget") |> to_string()

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            case repo.get(BudgetReservation, reservation_id) do
              nil ->
                {:error, :reservation_not_found}

              %BudgetReservation{status: "spent"} = existing ->
                {:ok, {existing, []}}

              %BudgetReservation{status: status} = res
              when status in ["dispatched", "uncertain_reconciling"] ->
                run = repo.get!(Run, res.run_id)
                usage_info = Accounting.extract_usage_info(result)
                approved? = Map.get(result, :approved, Map.get(result, "approved", false)) == true

                result_sha =
                  Map.get(result, :candidate_commit_sha) ||
                    Map.get(result, "candidate_commit_sha") ||
                    res.candidate_commit_sha

                active_sha = run.candidate_commit_sha || run.head_commit_sha

                {final_status, expired_at, set_review_sha?} =
                  cond do
                    res.purpose == "final_review" and approved? and is_binary(result_sha) and
                        result_sha == active_sha ->
                      {"spent", nil, true}

                    res.purpose == "final_review" and is_binary(result_sha) and
                        result_sha != active_sha ->
                      {"expired_candidate_changed", now_utc, false}

                    true ->
                      {"spent", nil, false}
                  end

                updates =
                  %{
                    status: final_status,
                    completed_at: now_utc,
                    expired_at: expired_at,
                    verified_effort:
                      Map.get(result, :verified_effort) ||
                        Map.get(result, "verified_effort") ||
                        res.verified_effort ||
                        "low",
                    reported_credits_micros: usage_info.reported_credits_micros
                  }
                  |> Persistence.maybe_put_opt(
                    :review_binding_digest,
                    Map.get(result, :review_binding_digest) ||
                      Map.get(result, "review_binding_digest")
                  )

                with {:ok, updated} <-
                       res |> BudgetReservation.changeset(updates) |> repo.update() do
                  Accounting.settle_reservation_usage!(
                    repo,
                    run,
                    updated,
                    usage_info,
                    now_utc,
                    now_iso
                  )

                  if set_review_sha? do
                    repo.query!(
                      """
                      UPDATE runs
                      SET opus_final_review_candidate_sha = ?1,
                          updated_at = ?2
                      WHERE id = ?3
                      """,
                      [result_sha, now_iso, run.id]
                    )
                  end

                  event =
                    Events.append_event!(
                      res.run_id,
                      %{
                        event_type: "opus_turn_completed",
                        entity_type: "budget_reservation",
                        entity_id: res.id,
                        actor: actor,
                        occurred_at: now_utc,
                        payload: %{
                          reservation_id: res.id,
                          decision_id: res.decision_id,
                          purpose: res.purpose,
                          status: final_status,
                          approved: approved?,
                          candidate_commit_sha: result_sha,
                          reported_credits_micros: usage_info.reported_credits_micros,
                          metering_delayed: usage_info.delayed?
                        }
                      },
                      repo: repo
                    )

                  {:ok, {updated, [event]}}
                end

              %BudgetReservation{status: other} ->
                {:error, {:invalid_reservation_transition, other, "spent"}}
            end
          end)

        Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
      end
    )
  end
end
