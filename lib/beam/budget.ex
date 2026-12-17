defmodule Beam.Budget do
  @moduledoc """
  Authoritative SQLite `BEGIN IMMEDIATE` Opus turn ledger, credit estimate hold
  & delayed-metering controller, risk reclassification, and candidate/PR-head
  commit drift invalidator (`IMPLEMENTATION_PLAN.md` §3.4(b)).

  Key guarantees:
  - Root-run Opus turn counts are enforced atomically in SQLite across restarts,
    plan revisions, child tasks, and concurrent subplan races.
  - Only `:released_before_dispatch` refunds a reserved Opus turn; every wire-
    dispatched turn (`dispatched`, `uncertain_reconciling`, `spent`,
    `expired_candidate_changed`) remains permanently counted.
  - Critical runs strictly reserve 1 Opus turn for final review of the exact
    candidate commit SHA (`:reserved_for_final_review`).
  - Uncertain Opus deliveries block further Opus reservations
    (`:reconciliation_required`) until `reconcile_uncertain_turn/2` transitions
    them fail-safely to `'spent'`.
  - Candidate commit or PR head changes atomically invalidate stale evidence,
    expire prior Critical final reviews, invalidate stale pending decisions,
    and surface `human_critical_review` when 0 Opus turns remain.
  """

  import Ecto.Query

  alias Beam.{Auth, Events, Redactor, Repo}
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.UsageReport
  alias Beam.Routing.Policy
  alias Beam.Sandbox.Policy, as: SandboxPolicy

  alias Beam.Schemas.{
    BudgetReservation,
    CreditLedgerEntry,
    PendingDecision,
    Project,
    Run,
    Validations
  }

  @default_est_opus_micros 200_000
  @default_review_decision_ttl_sec 900

  @consumed_statuses ["reserved", "dispatched", "uncertain_reconciling", "spent", "expired_candidate_changed"]
  @invalidated_evidence_kinds ["verification_check", "reviewer_verdict", "diff_measurement"]

  # ---------------------------------------------------------------------------
  # 1. Pre-Dispatch Opus Turn Reservation
  # ---------------------------------------------------------------------------

  @doc """
  Atomically reserves one root-run Opus 5.5 (`effort: "low"`) turn inside a
  SQLite `BEGIN IMMEDIATE` transaction.

  Enforces:
  1. Idempotent deduplication by `(run_id, decision_id)`.
  2. Uncertain-delivery barrier (`:reconciliation_required`).
  3. Delayed-metering credit stop threshold (`:credit_threshold_reached`).
  4. Authoritative root-run Opus allowance (`:opus_allowance_exhausted`).
  5. Critical final-review reservation (`:reserved_for_final_review`).

  Returns:
  - `{:ok, %BudgetReservation{}}`
  - `{:ok, :idempotent_existing, %BudgetReservation{}}`
  - `{:error, :run_not_found | :invalid_purpose | :reconciliation_required | :credit_threshold_reached | :opus_allowance_exhausted | :reserved_for_final_review | term()}`
  """
  @spec reserve_opus_turn(String.t(), String.t(), String.t() | atom(), keyword()) ::
          {:ok, BudgetReservation.t()}
          | {:ok, :idempotent_existing, BudgetReservation.t()}
          | {:error, term()}
  def reserve_opus_turn(run_id, decision_id, purpose, opts \\ [])
      when is_binary(run_id) and is_binary(decision_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with {:ok, norm_purpose} <- normalize_purpose(purpose) do
      with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        est_micros = max(0, Keyword.get(opts, :est_opus_micros, @default_est_opus_micros))
        actor = opts |> Keyword.get(:actor, "budget") |> to_string()

        tx_res =
          run_in_immediate_tx(repo, fn ->
            case repo.get_by(BudgetReservation, run_id: run_id, decision_id: decision_id) do
              %BudgetReservation{} = existing ->
                {:ok, {:idempotent, existing, []}}

              nil ->
                do_reserve_opus_turn(repo, run_id, decision_id, norm_purpose, est_micros, actor, now_utc, now_iso, opts)
            end
          end)

        case tx_res do
          {:ok, {:idempotent, existing, _events}} ->
            {:ok, :idempotent_existing, existing}

          {:ok, {:reserved, reservation, events}} ->
            maybe_broadcast(repo, broadcast?, events)
            {:ok, reservation}

          {:ok, {:rejected_committed, reason, events}} ->
            maybe_broadcast(repo, broadcast?, events)
            {:error, reason}

          {:error, reason} ->
            {:error, reason}
        end
      end)
    end
  end

  defp do_reserve_opus_turn(repo, run_id, decision_id, purpose, est_micros, actor, now_utc, now_iso, opts) do
    case repo.get(Run, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{} = run ->
        cond do
          has_uncertain_reconciling?(repo, run_id) ->
            {:error, :reconciliation_required}

          exceeds_credit_stop_cap?(run, est_micros) ->
            stop_cap = effective_credit_stop_cap(run)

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
                    credits_estimated_outstanding_micros: run.credits_estimated_outstanding_micros,
                    effective_stop_cap_micros: stop_cap,
                    metering_delayed: run.metering_delayed
                  }
                },
                repo: repo
              )

            {:ok, {:rejected_committed, :credit_threshold_reached, [event]}}

          true ->
            consumed = count_consumed_opus_turns(repo, run_id)
            remaining = run.opus_turn_allowance - consumed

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
                  is_nil(run.opus_final_review_candidate_sha) and remaining <= 1 ->
                {:error, :reserved_for_final_review}

              true ->
                active_sha =
                  Keyword.get(opts, :candidate_commit_sha) ||
                    run.candidate_commit_sha ||
                    run.head_commit_sha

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

  @doc """
  Transitions an Opus turn reservation from `'reserved'` to `'dispatched'` right
  at `session/prompt` wire dispatch, permanently counting it in
  `runs.opus_turns_spent` across restarts.
  """
  @spec mark_turn_dispatched(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  def mark_turn_dispatched(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      verified_effort = Keyword.get(opts, :verified_effort, "low")
      actor = opts |> Keyword.get(:actor, "budget") |> to_string()

      tx_res =
        run_in_immediate_tx(repo, fn ->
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
                |> maybe_put_opt(:attempt_id, Keyword.get(opts, :attempt_id))
                |> maybe_put_opt(:brief_sha256, Keyword.get(opts, :brief_sha256))

              with {:ok, updated} <- res |> BudgetReservation.changeset(updates) |> repo.update() do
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

      unwrap_and_broadcast(repo, broadcast?, tx_res)
    end)
  end

  @doc """
  Completes a dispatched Opus turn (`'dispatched' -> 'spent'`), settling
  reported credits or flagging `runs.metering_delayed = 1` with a
  `'delayed_pending'` hold, and binding `runs.opus_final_review_candidate_sha`
  when an approved `final_review` matches the active candidate commit SHA.
  """
  @spec complete_opus_turn(String.t(), map(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  def complete_opus_turn(reservation_id, result \\ %{}, opts \\ [])
      when is_binary(reservation_id) and is_map(result) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      actor = opts |> Keyword.get(:actor, "budget") |> to_string()

      tx_res =
        run_in_immediate_tx(repo, fn ->
          case repo.get(BudgetReservation, reservation_id) do
            nil ->
              {:error, :reservation_not_found}

            %BudgetReservation{status: "spent"} = existing ->
              {:ok, {existing, []}}

            %BudgetReservation{status: status} = res
            when status in ["dispatched", "uncertain_reconciling"] ->
              run = repo.get!(Run, res.run_id)
              usage_info = extract_usage_info(result)
              approved? = Map.get(result, :approved, Map.get(result, "approved", false)) == true
              result_sha = Map.get(result, :candidate_commit_sha) || Map.get(result, "candidate_commit_sha") || res.candidate_commit_sha
              active_sha = run.candidate_commit_sha || run.head_commit_sha

              {final_status, expired_at, set_review_sha?} =
                cond do
                  res.purpose == "final_review" and approved? and is_binary(result_sha) and result_sha == active_sha ->
                    {"spent", nil, true}

                  res.purpose == "final_review" and is_binary(result_sha) and result_sha != active_sha ->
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
                |> maybe_put_opt(:review_binding_digest, Map.get(result, :review_binding_digest) || Map.get(result, "review_binding_digest"))

              with {:ok, updated} <- res |> BudgetReservation.changeset(updates) |> repo.update() do
                settle_reservation_usage!(repo, run, updated, usage_info, now_utc, now_iso)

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

      unwrap_and_broadcast(repo, broadcast?, tx_res)
    end)
  end

  @doc """
  Marks an in-flight dispatched Opus turn as `'uncertain_reconciling'` after a
  transport drop or process crash before reply, activating the reconciliation
  barrier (`:reconciliation_required`) for subsequent Opus reservations.
  """
  @spec mark_turn_uncertain(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  def mark_turn_uncertain(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      actor = opts |> Keyword.get(:actor, "budget") |> to_string()
      reason = Keyword.get(opts, :reason, "transport_dropped")

      tx_res =
        run_in_immediate_tx(repo, fn ->
          case repo.get(BudgetReservation, reservation_id) do
            nil ->
              {:error, :reservation_not_found}

            %BudgetReservation{status: "uncertain_reconciling"} = existing ->
              {:ok, {existing, []}}

            %BudgetReservation{status: "dispatched"} = res ->
              with {:ok, updated} <-
                     res
                     |> BudgetReservation.changeset(%{status: "uncertain_reconciling"})
                     |> repo.update() do
                event =
                  Events.append_event!(
                    res.run_id,
                    %{
                      event_type: "opus_delivery_uncertain",
                      entity_type: "budget_reservation",
                      entity_id: res.id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        reservation_id: res.id,
                        decision_id: res.decision_id,
                        purpose: res.purpose,
                        reason: to_string(reason)
                      }
                    },
                    repo: repo
                  )

                {:ok, {updated, [event]}}
              end

            %BudgetReservation{status: other} ->
              {:error, {:invalid_reservation_transition, other, "uncertain_reconciling"}}
          end
        end)

      unwrap_and_broadcast(repo, broadcast?, tx_res)
    end)
  end

  @doc """
  Reconciles an `'uncertain_reconciling'` (or orphaned `'dispatched'`) Opus turn
  fail-safely (`'uncertain_reconciling' -> 'spent'`, **never** refunding a turn
  written to the wire), stamping `reconciled_at` and `completed_at`, keeping the
  credit hold in `'delayed_pending'` when usage is absent, and emitting
  `opus_delivery_reconciled`.

  Cross-worker contract invoked by `Beam.Recovery.Reconciler` on boot and by
  `Beam.Runs.RunServer` after transport drops.
  """
  @spec reconcile_uncertain_turn(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  def reconcile_uncertain_turn(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      actor = opts |> Keyword.get(:actor, "recovery") |> to_string()

      tx_res =
        run_in_immediate_tx(repo, fn ->
          case repo.get(BudgetReservation, reservation_id) do
            nil ->
              {:error, :reservation_not_found}

            %BudgetReservation{status: "spent", reconciled_at: rec_at} = existing
            when not is_nil(rec_at) ->
              {:ok, {existing, []}}

            %BudgetReservation{status: status} = res
            when status in ["uncertain_reconciling", "dispatched"] ->
              run = repo.get!(Run, res.run_id)
              usage_info = extract_usage_info(Map.new(opts))
              approved? = Keyword.get(opts, :approved, false) == true
              cand_sha = Keyword.get(opts, :candidate_commit_sha) || res.candidate_commit_sha
              active_sha = run.candidate_commit_sha || run.head_commit_sha

              updates = %{
                status: "spent",
                reconciled_at: now_utc,
                completed_at: res.completed_at || now_utc,
                reported_credits_micros: usage_info.reported_credits_micros || res.reported_credits_micros
              }

              with {:ok, updated} <- res |> BudgetReservation.changeset(updates) |> repo.update() do
                settle_reservation_usage!(repo, run, updated, usage_info, now_utc, now_iso)

                if res.purpose == "final_review" and approved? and is_binary(cand_sha) and cand_sha == active_sha do
                  repo.query!(
                    """
                    UPDATE runs
                    SET opus_final_review_candidate_sha = ?1,
                        updated_at = ?2
                    WHERE id = ?3
                    """,
                    [cand_sha, now_iso, run.id]
                  )
                end

                event =
                  Events.append_event!(
                    res.run_id,
                    %{
                      event_type: "opus_delivery_reconciled",
                      entity_type: "budget_reservation",
                      entity_id: res.id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        reservation_id: res.id,
                        decision_id: res.decision_id,
                        purpose: res.purpose,
                        previous_status: status,
                        reconciled_status: "spent",
                        refunded: false,
                        metering_delayed: usage_info.delayed?,
                        reported_credits_micros: usage_info.reported_credits_micros
                      }
                    },
                    repo: repo
                  )

                {:ok, {updated, [event]}}
              end

            %BudgetReservation{status: other} ->
              {:error, {:cannot_reconcile_status, other}}
          end
        end)

      unwrap_and_broadcast(repo, broadcast?, tx_res)
    end)
  end

  @doc """
  Releases an un-dispatched Opus reservation (`'reserved' -> 'released_before_dispatch'`)
  when pre-dispatch capability/effort verification or setup fails before any
  `session/prompt` frame is written to the wire.

  Refunds `runs.opus_turns_reserved` and releases the `estimate_hold`. Optionally
  persists `runs.effort_mismatch_json` and emits `effort_mismatch_detected`.
  """
  @spec release_unused_reservation(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  def release_unused_reservation(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      actor = opts |> Keyword.get(:actor, "budget") |> to_string()
      reason = Keyword.get(opts, :reason, "pre_dispatch_abort")
      effort_mismatch = Keyword.get(opts, :effort_mismatch)

      tx_res =
        run_in_immediate_tx(repo, fn ->
          case repo.get(BudgetReservation, reservation_id) do
            nil ->
              {:error, :reservation_not_found}

            %BudgetReservation{status: "released_before_dispatch"} = existing ->
              {:ok, {existing, []}}

            %BudgetReservation{status: "reserved"} = res ->
              with {:ok, updated} <-
                     res
                     |> BudgetReservation.changeset(%{status: "released_before_dispatch"})
                     |> repo.update() do
                est = res.estimated_credits_micros || 0

                if effort_mismatch do
                  mismatch_json =
                    effort_mismatch
                    |> normalize_mismatch_map()
                    |> Redactor.redact()
                    |> Jason.encode!()

                  repo.query!(
                    """
                    UPDATE runs
                    SET opus_turns_reserved = MAX(0, opus_turns_reserved - 1),
                        credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
                        effort_mismatch_json = ?2,
                        updated_at = ?3
                    WHERE id = ?4
                    """,
                    [est, mismatch_json, now_iso, res.run_id]
                  )
                else
                  repo.query!(
                    """
                    UPDATE runs
                    SET opus_turns_reserved = MAX(0, opus_turns_reserved - 1),
                        credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
                        updated_at = ?2
                    WHERE id = ?3
                    """,
                    [est, now_iso, res.run_id]
                  )
                end

                if est > 0 do
                  %CreditLedgerEntry{}
                  |> CreditLedgerEntry.changeset(%{
                    id: Validations.uuid7(),
                    run_id: res.run_id,
                    task_id: res.task_id,
                    attempt_id: res.attempt_id,
                    budget_reservation_id: res.id,
                    model_id: "opus_5_5",
                    effort_level: res.requested_effort || "low",
                    entry_kind: "estimate_release",
                    credits_micros: est,
                    metering_state: "reported_final",
                    recorded_at: now_utc
                  })
                  |> repo.insert!()
                end

                release_event =
                  Events.append_event!(
                    res.run_id,
                    %{
                      event_type: "opus_turn_released_before_dispatch",
                      entity_type: "budget_reservation",
                      entity_id: res.id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        reservation_id: res.id,
                        decision_id: res.decision_id,
                        purpose: res.purpose,
                        reason: to_string(reason)
                      }
                    },
                    repo: repo
                  )

                events =
                  if effort_mismatch do
                    mismatch_event =
                      Events.append_event!(
                        res.run_id,
                        %{
                          event_type: "effort_mismatch_detected",
                          entity_type: "run",
                          entity_id: res.run_id,
                          actor: actor,
                          occurred_at: now_utc,
                          payload: normalize_mismatch_map(effort_mismatch)
                        },
                        repo: repo
                      )

                    [release_event, mismatch_event]
                  else
                    [release_event]
                  end

                {:ok, {updated, events}}
              end

            %BudgetReservation{status: other} ->
              {:error, {:cannot_release_status, other}}
          end
        end)

      unwrap_and_broadcast(repo, broadcast?, tx_res)
    end)
  end

  # ---------------------------------------------------------------------------
  # 3. All-Model Credit Holds & Delayed Metering Settlement
  # ---------------------------------------------------------------------------

  @doc """
  Records an `estimate_hold` entry in `credit_ledger_entries` and increments
  `runs.credits_estimated_outstanding_micros`. Sets `runs.metering_delayed = 1`
  if `metering_state` is `"delayed_pending"`.
  """
  @spec record_credit_estimate_hold(String.t(), map(), keyword()) ::
          {:ok, CreditLedgerEntry.t()} | {:error, term()}
  def record_credit_estimate_hold(run_id, attrs, opts \\ [])
      when is_binary(run_id) and is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      credits = max(0, fetch_int(attrs, :credits_micros, 0))
      metering_state = fetch_str(attrs, :metering_state, "estimated")
      delayed_flag = if metering_state == "delayed_pending" or fetch_bool(attrs, :metering_delayed), do: 1, else: 0

      run_in_immediate_tx(repo, fn ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} ->
            entry_attrs = %{
              id: Validations.uuid7(),
              run_id: run_id,
              task_id: fetch_val(attrs, :task_id),
              attempt_id: fetch_val(attrs, :attempt_id),
              budget_reservation_id: fetch_val(attrs, :budget_reservation_id),
              model_id: fetch_str(attrs, :model_id, "haiku_5_5"),
              effort_level: fetch_str(attrs, :effort_level, "default"),
              entry_kind: "estimate_hold",
              credits_micros: credits,
              metering_state: metering_state,
              recorded_at: now_utc
            }

            with {:ok, entry} <-
                   %CreditLedgerEntry{}
                   |> CreditLedgerEntry.changeset(entry_attrs)
                   |> repo.insert() do
              repo.query!(
                """
                UPDATE runs
                SET credits_estimated_outstanding_micros = credits_estimated_outstanding_micros + ?1,
                    metering_delayed = CASE WHEN ?2 = 1 THEN 1 ELSE metering_delayed END,
                    updated_at = ?3
                WHERE id = ?4
                """,
                [credits, delayed_flag, now_iso, run_id]
              )

              {:ok, entry}
            end
        end
      end)
    end)
  end

  @doc """
  Settles reported model credit usage (deduplicated by `(run_id, provider_usage_id)`),
  releasing the corresponding estimate hold and incrementing
  `runs.credits_reported_total_micros`.

  When `metering_delayed: true` or `reported_credits_micros` is `nil`, marks
  `runs.metering_delayed = 1` and transitions matching holds to
  `'delayed_pending'`.
  """
  @spec settle_reported_credits(String.t(), map(), keyword()) ::
          {:ok, CreditLedgerEntry.t()}
          | {:ok, :idempotent_existing, CreditLedgerEntry.t()}
          | {:ok, :delayed_pending}
          | {:error, term()}
  def settle_reported_credits(run_id, attrs, opts \\ [])
      when is_binary(run_id) and is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)

      provider_usage_id = fetch_val(attrs, :provider_usage_id)
      reported_micros = fetch_val(attrs, :reported_credits_micros) || fetch_val(attrs, :credits_micros)
      delayed? = fetch_bool(attrs, :metering_delayed) or is_nil(reported_micros)

      run_in_immediate_tx(repo, fn ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            cond do
              is_binary(provider_usage_id) and provider_usage_id != "" and
                  match?(%CreditLedgerEntry{}, repo.get_by(CreditLedgerEntry, run_id: run_id, provider_usage_id: provider_usage_id)) ->
                existing = repo.get_by!(CreditLedgerEntry, run_id: run_id, provider_usage_id: provider_usage_id)
                {:ok, {:idempotent, existing}}

              delayed? ->
                mark_run_metering_delayed!(
                  repo,
                  run_id,
                  fetch_val(attrs, :budget_reservation_id),
                  fetch_val(attrs, :attempt_id),
                  now_iso
                )

                {:ok, :delayed_pending}

              is_integer(reported_micros) and reported_micros >= 0 ->
                task_id = fetch_val(attrs, :task_id)
                attempt_id = fetch_val(attrs, :attempt_id)
                res_id = fetch_val(attrs, :budget_reservation_id)
                model_id = fetch_str(attrs, :model_id, "haiku_5_5")
                effort = fetch_str(attrs, :effort_level, "default")

                release_amt =
                  resolve_release_estimate(repo, run, attrs, res_id, attempt_id)

                if release_amt > 0 do
                  %CreditLedgerEntry{}
                  |> CreditLedgerEntry.changeset(%{
                    id: Validations.uuid7(),
                    run_id: run_id,
                    task_id: task_id,
                    attempt_id: attempt_id,
                    budget_reservation_id: res_id,
                    model_id: model_id,
                    effort_level: effort,
                    entry_kind: "estimate_release",
                    credits_micros: release_amt,
                    metering_state: "reported_final",
                    recorded_at: now_utc
                  })
                  |> repo.insert!()

                  mark_holds_settled!(repo, run_id, res_id, attempt_id)
                end

                entry_attrs = %{
                  id: Validations.uuid7(),
                  run_id: run_id,
                  task_id: task_id,
                  attempt_id: attempt_id,
                  budget_reservation_id: res_id,
                  model_id: model_id,
                  effort_level: effort,
                  entry_kind: "reported_usage",
                  credits_micros: reported_micros,
                  metering_state: "reported_final",
                  provider_usage_id: provider_usage_id,
                  recorded_at: now_utc
                }

                with {:ok, entry} <-
                       %CreditLedgerEntry{}
                       |> CreditLedgerEntry.changeset(entry_attrs)
                       |> repo.insert() do
                  still_delayed? = has_delayed_pending_holds?(repo, run_id)
                  clear_delayed? = Keyword.get(opts, :clear_delayed_if_settled, true) and not still_delayed?

                  repo.query!(
                    """
                    UPDATE runs
                    SET credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
                        credits_reported_total_micros = credits_reported_total_micros + ?2,
                        metering_delayed = CASE WHEN ?3 = 1 THEN 0 ELSE metering_delayed END,
                        updated_at = ?4
                    WHERE id = ?5
                    """,
                    [release_amt, reported_micros, if(clear_delayed?, do: 1, else: 0), now_iso, run_id]
                  )

                  if is_binary(attempt_id) do
                    repo.query!(
                      "UPDATE task_attempts SET reported_credits_micros = ?1 WHERE id = ?2",
                      [reported_micros, attempt_id]
                    )
                  end

                  if is_binary(res_id) do
                    repo.query!(
                      "UPDATE budget_reservations SET reported_credits_micros = ?1, updated_at = ?2 WHERE id = ?3",
                      [reported_micros, now_iso, res_id]
                    )
                  end

                  {:ok, {:settled, entry}}
                end

              true ->
                {:error, :invalid_reported_credits}
            end
        end
      end)
      |> case do
        {:ok, {:idempotent, existing}} -> {:ok, :idempotent_existing, existing}
        {:ok, {:settled, entry}} -> {:ok, entry}
        {:ok, :delayed_pending} -> {:ok, :delayed_pending}
        {:error, reason} -> {:error, reason}
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # 4. Monotonic Risk Reclassification
  # ---------------------------------------------------------------------------

  @doc """
  Atomically reclassifies a run's risk tier (`routine -> complex -> critical`)
  without ever reducing `opus_turn_allowance` or resetting `opus_turns_spent` /
  `opus_turns_reserved`.
  """
  @spec reclassify_risk(String.t(), Policy.risk_category(), keyword()) ::
          {:ok, Run.t()} | {:error, term()}
  def reclassify_risk(run_id, new_category, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      actor = opts |> Keyword.get(:actor, "risk_engine") |> to_string()
      reason = Keyword.get(opts, :reason)
      target_cat = Policy.normalize_risk(new_category)

      tx_res =
        run_in_immediate_tx(repo, fn ->
          case repo.get(Run, run_id) do
            nil ->
              {:error, :run_not_found}

            %Run{} = run ->
              effective_cat = Policy.max_risk(run.risk_category, target_cat)
              new_allowance = max(run.opus_turn_allowance, Policy.base_opus_allowance(effective_cat))
              final_req = run.opus_final_review_required or Policy.opus_final_review_required?(effective_cat)
              new_reason = reason || run.risk_reason || "Reclassified to #{effective_cat}"

              with {:ok, updated} <-
                     run
                     |> Run.changeset(%{
                       risk_category: effective_cat,
                       risk_reason: new_reason,
                       opus_turn_allowance: new_allowance,
                       opus_final_review_required: final_req
                     })
                     |> repo.update() do
                event =
                  Events.append_event!(
                    run_id,
                    %{
                      event_type: "risk_reclassified",
                      entity_type: "run",
                      entity_id: run_id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        previous_risk_category: run.risk_category,
                        risk_category: effective_cat,
                        reason: new_reason,
                        previous_opus_turn_allowance: run.opus_turn_allowance,
                        opus_turn_allowance: new_allowance,
                        opus_turns_spent: run.opus_turns_spent,
                        opus_turns_reserved: run.opus_turns_reserved,
                        opus_final_review_required: final_req
                      }
                    },
                    repo: repo
                  )

                {:ok, {updated, [event]}}
              end
          end
        end)

      unwrap_and_broadcast(repo, broadcast?, tx_res)
    end)
  end

  # ---------------------------------------------------------------------------
  # 5. Candidate Commit & PR Head Commit Drift Invalidation (Cross-Worker Contract)
  # ---------------------------------------------------------------------------

  @doc """
  Updates `runs.candidate_commit_sha` and performs the full §3.4(b) drift sweep
  atomically inside `BEGIN IMMEDIATE` (or participates in an already-open caller
  transaction such as `Beam.Git.Integrator`):

  - Invalidates `evidence_items` (`verification_check`, `reviewer_verdict`,
    `diff_measurement`) where `commit_sha != new_commit_sha` (excluding
    `opts[:preserve_evidence_ids]`).
  - Expires Critical Opus final reviews (`expired_candidate_changed`, never
    refunding spent turns).
  - Clears `runs.opus_final_review_candidate_sha` and
    `runs.human_critical_review_candidate_sha`.
  - Creates a `human_critical_review` `pending_decisions` record if Critical &
    0 Opus turns remain.
  - Invalidates stale `'pending'` `pending_decisions` bound to an older SHA.
  - Appends `candidate_changed`, `evidence_invalidated`, and (when applicable)
    `opus_review_expired_no_turns_remaining` events.
  """
  @spec on_candidate_commit_changed(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def on_candidate_commit_changed(run_id, new_commit_sha, opts \\ [])
      when is_binary(run_id) and is_binary(new_commit_sha) do
    handle_commit_changed(:candidate, run_id, new_commit_sha, opts)
  end

  @doc """
  Identical drift invalidation sweep for read-only `pr_review` runs updating
  `runs.head_commit_sha` and emitting `pr_head_changed`.
  """
  @spec on_pr_head_changed(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def on_pr_head_changed(run_id, new_head_sha, opts \\ [])
      when is_binary(run_id) and is_binary(new_head_sha) do
    handle_commit_changed(:pr_head, run_id, new_head_sha, opts)
  end

  defp handle_commit_changed(target_kind, run_id, raw_sha, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    new_sha = raw_sha |> String.trim() |> String.downcase()

    if not SandboxPolicy.valid_commit_sha?(new_sha) do
      {:error, {:invalid_commit_sha, raw_sha}}
    else
      with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        preserve_ids = Keyword.get(opts, :preserve_evidence_ids, []) |> Enum.filter(&is_binary/1)

        default_actor = if target_kind == :candidate, do: "git_integrator", else: "pr_sync"
        actor = opts |> Keyword.get(:actor, default_actor) |> to_string()

        tx_res =
          run_in_immediate_tx(repo, fn ->
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{} = run ->
                project = repo.get!(Project, run.project_id)

                {old_sha, inv_reason, change_event_type} =
                  if target_kind == :candidate do
                    {run.candidate_commit_sha || run.head_commit_sha, "candidate_commit_changed", "candidate_changed"}
                  else
                    {run.head_commit_sha, "pr_head_changed", "pr_head_changed"}
                  end

                # 1. Update active commit SHA and clear review approvals bound to previous SHA
                if target_kind == :candidate do
                  repo.query!(
                    """
                    UPDATE runs
                    SET candidate_commit_sha = ?1,
                        opus_final_review_candidate_sha = NULL,
                        human_critical_review_candidate_sha = NULL,
                        updated_at = ?2
                    WHERE id = ?3
                    """,
                    [new_sha, now_iso, run_id]
                  )
                else
                  repo.query!(
                    """
                    UPDATE runs
                    SET head_commit_sha = ?1,
                        opus_final_review_candidate_sha = NULL,
                        human_critical_review_candidate_sha = NULL,
                        updated_at = ?2
                    WHERE id = ?3
                    """,
                    [new_sha, now_iso, run_id]
                  )
                end

                # 2. Invalidate stale evidence_items where commit_sha != new_sha (excluding preserve_evidence_ids)
                invalidated_evidence_count =
                  invalidate_evidence_for_commit_change!(repo, run_id, new_sha, preserve_ids, now_iso, inv_reason)

                # 3. Expire prior Critical Opus final review(s) — NEVER refund spent turns!
                %{num_rows: expired_reviews_count} =
                  repo.query!(
                    """
                    UPDATE budget_reservations
                    SET status = 'expired_candidate_changed',
                        expired_at = ?1,
                        updated_at = ?1
                    WHERE run_id = ?2
                      AND purpose = 'final_review'
                      AND status = 'spent'
                      AND (candidate_commit_sha IS NULL OR candidate_commit_sha != ?3)
                    """,
                    [now_iso, run_id, new_sha]
                  )

                # 4. Invalidate stale 'pending' pending_decisions bound to previous commit SHA
                %{num_rows: invalidated_decisions_count} =
                  repo.query!(
                    """
                    UPDATE pending_decisions
                    SET status = 'invalidated',
                        updated_at = ?1
                    WHERE run_id = ?2
                      AND status = 'pending'
                      AND candidate_commit_sha != ?3
                    """,
                    [now_iso, run_id, new_sha]
                  )

                # 5. If Critical & 0 Opus turns remain, create human_critical_review pending decision
                consumed = count_consumed_opus_turns(repo, run_id)
                remaining = run.opus_turn_allowance - consumed

                {human_review_decision, expiry_events} =
                  if run.opus_final_review_required and remaining <= 0 do
                    decision =
                      ensure_human_critical_review_decision!(
                        repo,
                        run,
                        project,
                        new_sha,
                        now_utc
                      )

                    ev =
                      Events.append_event!(
                        run_id,
                        %{
                          event_type: "opus_review_expired_no_turns_remaining",
                          entity_type: "pending_decision",
                          entity_id: decision.id,
                          actor: actor,
                          occurred_at: now_utc,
                          payload: %{
                            decision_id: decision.id,
                            old_commit_sha: old_sha,
                            new_commit_sha: new_sha,
                            expired_reviews_count: expired_reviews_count,
                            opus_turn_allowance: run.opus_turn_allowance,
                            opus_turns_consumed: consumed
                          }
                        },
                        repo: repo
                      )

                    {decision, [ev]}
                  else
                    {nil, []}
                  end

                # 6. Emit commit-changed + evidence-invalidated events
                change_event =
                  Events.append_event!(
                    run_id,
                    %{
                      event_type: change_event_type,
                      entity_type: "run",
                      entity_id: run_id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        old_commit_sha: old_sha,
                        new_commit_sha: new_sha,
                        invalidated_evidence_count: invalidated_evidence_count,
                        expired_reviews_count: expired_reviews_count,
                        invalidated_decisions_count: invalidated_decisions_count
                      }
                    },
                    repo: repo
                  )

                inv_events =
                  if invalidated_evidence_count > 0 do
                    [
                      Events.append_event!(
                        run_id,
                        %{
                          event_type: "evidence_invalidated",
                          entity_type: "run",
                          entity_id: run_id,
                          actor: actor,
                          occurred_at: now_utc,
                          payload: %{
                            reason: inv_reason,
                            new_commit_sha: new_sha,
                            invalidated_count: invalidated_evidence_count,
                            preserved_evidence_ids: preserve_ids
                          }
                        },
                        repo: repo
                      )
                    ]
                  else
                    []
                  end

                events = [change_event] ++ inv_events ++ expiry_events
                updated_run = repo.get!(Run, run_id)

                {:ok,
                 {%{
                    run: updated_run,
                    old_commit_sha: old_sha,
                    new_commit_sha: new_sha,
                    invalidated_evidence_count: invalidated_evidence_count,
                    expired_reviews_count: expired_reviews_count,
                    invalidated_decisions_count: invalidated_decisions_count,
                    human_review_decision: human_review_decision,
                    events: events
                  }, events}}
            end
          end)

        case tx_res do
          {:ok, {result, events}} ->
            maybe_broadcast(repo, broadcast?, events)
            {:ok, result}

          {:error, reason} ->
            {:error, reason}
        end
      end)
    end
  end

  defp invalidate_evidence_for_commit_change!(repo, run_id, new_sha, [], now_iso, inv_reason) do
    %{num_rows: count} =
      repo.query!(
        """
        UPDATE evidence_items
        SET applicability_status = 'invalidated_commit_changed',
            invalidated_at = ?1,
            invalidation_reason = ?2
        WHERE run_id = ?3
          AND evidence_kind IN ('verification_check', 'reviewer_verdict', 'diff_measurement')
          AND applicability_status = 'valid'
          AND commit_sha != ?4
        """,
        [now_iso, inv_reason, run_id, new_sha]
      )

    count
  end

  defp invalidate_evidence_for_commit_change!(repo, run_id, new_sha, preserve_ids, now_iso, inv_reason) do
    placeholders =
      preserve_ids
      |> Enum.with_index(5)
      |> Enum.map_join(", ", fn {_, idx} -> "?#{idx}" end)

    %{num_rows: count} =
      repo.query!(
        """
        UPDATE evidence_items
        SET applicability_status = 'invalidated_commit_changed',
            invalidated_at = ?1,
            invalidation_reason = ?2
        WHERE run_id = ?3
          AND evidence_kind IN ('verification_check', 'reviewer_verdict', 'diff_measurement')
          AND applicability_status = 'valid'
          AND commit_sha != ?4
          AND id NOT IN (#{placeholders})
        """,
        [now_iso, inv_reason, run_id, new_sha | preserve_ids]
      )

    count
  end

  defp ensure_human_critical_review_decision!(repo, %Run{} = run, %Project{} = project, new_sha, now_utc) do
    data_sources =
      case Jason.decode(run.data_sources_json || "[]") do
        {:ok, list} when is_list(list) -> list
        _ -> []
      end

    inputs_digest = SandboxPolicy.compute_inputs_digest(data_sources)
    policy_version = project.policy_version || run.policy_version_snapshot

    resource_canonical = %{
      "kind" => "human_critical_review",
      "run_id" => run.id,
      "candidate_commit_sha" => new_sha
    }

    binding_digest =
      SandboxPolicy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: nil,
        attempt_id: nil,
        check_name: nil,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: new_sha,
        target_revision_sha: nil,
        inputs_digest: inputs_digest,
        policy_version: policy_version,
        runner_profile: SandboxPolicy.default_profile(),
        action_type: "human_critical_review",
        resource_canonical: resource_canonical
      })

    case repo.one(
           from d in PendingDecision,
             where:
               d.run_id == ^run.id and
                 d.request_binding_digest == ^binding_digest and
                 d.status == "pending"
         ) do
      %PendingDecision{} = existing ->
        existing

      nil ->
        attrs = %{
          id: Validations.uuid7(),
          run_id: run.id,
          task_id: nil,
          attempt_id: nil,
          decision_kind: "human_critical_review",
          policy_outcome: "approval_needed",
          runner_profile: SandboxPolicy.default_profile(),
          policy_version: policy_version,
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: new_sha,
          inputs_digest: inputs_digest,
          request_binding_digest: binding_digest,
          action_type: "human_critical_review",
          resource_canonical: resource_canonical,
          exact_operation:
            "Record explicit human Critical final review for commit #{new_sha} (or increase Opus budget by +1 turn)",
          what_leaves_machine:
            "Nothing leaves the local machine; this records local operator sign-off for Critical review gating.",
          what_test_receives:
            "No test execution is triggered; sets human_critical_review_candidate_sha on the run.",
          agent_rationale:
            "Previous Critical final review expired after commit changed to #{new_sha} and 0 Opus turns remain.",
          blocker_remediation:
            "Inspect valid verification evidence for #{new_sha} and record human Critical review, or approve +1 Opus turn.",
          status: "pending",
          expires_at: DateTime.add(now_utc, @default_review_decision_ttl_sec, :second)
        }

        %PendingDecision{}
        |> PendingDecision.changeset(attrs)
        |> repo.insert!()
    end
  end

  # ---------------------------------------------------------------------------
  # 6. Server-Authorized Human Budget Increase & Human Critical Review
  # ---------------------------------------------------------------------------

  @doc """
  Explicitly increases `runs.opus_turn_allowance` by `delta` (default `1`),
  guarded by `Beam.Auth.authorize!/3` and `(scope_key, request_id)` command
  receipt deduplication.

  Accepts either `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
  @spec increase_opus_budget(String.t() | Auth.Operator.t(), map() | String.t(), Auth.Operator.t() | map(), keyword()) ::
          {:ok, Run.t()} | {:error, term()}
  def increase_opus_budget(arg1, arg2, arg3, opts \\ [])

  def increase_opus_budget(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) do
    do_increase_opus_budget(run_id, params, actor, opts)
  end

  def increase_opus_budget(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) do
    do_increase_opus_budget(run_id, params, actor, opts)
  end

  defp do_increase_opus_budget(run_id, params, actor, opts) do
    Auth.authorize!(actor, :increase_opus_budget, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    delta = fetch_int(params, :delta, 1)
    request_id = fetch_str(params, :request_id, nil)
    reason = fetch_str(params, :reason, nil) || fetch_str(params, :note, "Operator approved Opus budget increase")

    cond do
      not is_integer(delta) or delta <= 0 ->
        {:error, :invalid_budget_delta}

      not is_binary(request_id) or String.trim(request_id) == "" ->
        {:error, :missing_request_id}

      true ->
        with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
          now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
          now_iso = Validations.iso8601_usec(now_utc)
          scope_key = "run:#{run_id}"
          payload = %{command: "increase_opus_budget", run_id: run_id, delta: delta}
          digest = Events.payload_digest(payload)

          tx_res =
            run_in_immediate_tx(repo, fn ->
              case Events.check_command_receipt(scope_key, request_id, digest, repo: repo) do
                {:replayed, _receipt} ->
                  case repo.get(Run, run_id) do
                    %Run{} = run -> {:ok, {run, []}}
                    nil -> {:error, :run_not_found}
                  end

                {:error, :request_id_conflict} ->
                  {:error, :request_id_conflict}

                :miss ->
                  case repo.get(Run, run_id) do
                    nil ->
                      {:error, :run_not_found}

                    %Run{} = run ->
                      new_allowance = run.opus_turn_allowance + delta

                      repo.query!(
                        """
                        UPDATE runs
                        SET opus_turn_allowance = ?1,
                            updated_at = ?2
                        WHERE id = ?3
                        """,
                        [new_allowance, now_iso, run_id]
                      )

                      updated_run = repo.get!(Run, run_id)

                      {:ok, _receipt} =
                        Events.record_command_receipt(
                          scope_key,
                          request_id,
                          "increase_opus_budget",
                          %{run_id: run_id, delta: delta, opus_turn_allowance: new_allowance},
                          repo: repo,
                          run_id: run_id,
                          actor: actor.id,
                          payload_digest: digest
                        )

                      event =
                        Events.append_event!(
                          run_id,
                          %{
                            event_type: "opus_budget_increased",
                            entity_type: "run",
                            entity_id: run_id,
                            actor: actor.id,
                            occurred_at: now_utc,
                            payload: %{
                              delta: delta,
                              previous_allowance: run.opus_turn_allowance,
                              opus_turn_allowance: new_allowance,
                              request_id: request_id,
                              reason: reason
                            }
                          },
                          repo: repo
                        )

                      {:ok, {updated_run, [event]}}
                  end
              end
            end)

          unwrap_and_broadcast(repo, broadcast?, tx_res)
        end)
    end
  end

  @doc """
  Records explicit human Critical final review approval bound to the exact
  active `candidate_commit_sha` (or `head_commit_sha` for read-only PR reviews),
  guarded by `Beam.Auth.authorize!/3` and `(scope_key, request_id)` dedup.

  Accepts either `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
  @spec record_human_critical_review(
          String.t() | Auth.Operator.t(),
          map() | String.t(),
          Auth.Operator.t() | map(),
          keyword()
        ) :: {:ok, Run.t()} | {:error, term()}
  def record_human_critical_review(arg1, arg2, arg3, opts \\ [])

  def record_human_critical_review(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) do
    do_record_human_critical_review(run_id, params, actor, opts)
  end

  def record_human_critical_review(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) do
    do_record_human_critical_review(run_id, params, actor, opts)
  end

  defp do_record_human_critical_review(run_id, params, actor, opts) do
    Auth.authorize!(actor, :record_human_critical_review, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    raw_sha = fetch_str(params, :candidate_commit_sha, nil)
    request_id = fetch_str(params, :request_id, nil)
    note = fetch_str(params, :note, nil) || fetch_str(params, :decision_note, "Human critical review approved")

    cond do
      not is_binary(raw_sha) or not SandboxPolicy.valid_commit_sha?(raw_sha) ->
        {:error, :invalid_candidate_commit_sha}

      not is_binary(request_id) or String.trim(request_id) == "" ->
        {:error, :missing_request_id}

      true ->
        candidate_sha = raw_sha |> String.trim() |> String.downcase()

        with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
          now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
          now_iso = Validations.iso8601_usec(now_utc)
          scope_key = "run:#{run_id}"

          payload = %{
            command: "record_human_critical_review",
            run_id: run_id,
            candidate_commit_sha: candidate_sha
          }

          digest = Events.payload_digest(payload)

          tx_res =
            run_in_immediate_tx(repo, fn ->
              case Events.check_command_receipt(scope_key, request_id, digest, repo: repo) do
                {:replayed, _receipt} ->
                  case repo.get(Run, run_id) do
                    %Run{} = run -> {:ok, {run, []}}
                    nil -> {:error, :run_not_found}
                  end

                {:error, :request_id_conflict} ->
                  {:error, :request_id_conflict}

                :miss ->
                  case repo.get(Run, run_id) do
                    nil ->
                      {:error, :run_not_found}

                    %Run{} = run ->
                      active_sha = run.candidate_commit_sha || run.head_commit_sha

                      if active_sha != candidate_sha do
                        {:error, {:candidate_commit_mismatch, %{expected: active_sha, provided: candidate_sha}}}
                      else
                        repo.query!(
                          """
                          UPDATE runs
                          SET human_critical_review_candidate_sha = ?1,
                              updated_at = ?2
                          WHERE id = ?3
                          """,
                          [candidate_sha, now_iso, run_id]
                        )

                        repo.query!(
                          """
                          UPDATE pending_decisions
                          SET status = 'approved_consumed',
                              decided_by = ?1,
                              decided_at = ?2,
                              decision_request_id = ?3,
                              decision_note = ?4,
                              updated_at = ?2
                          WHERE run_id = ?5
                            AND decision_kind = 'human_critical_review'
                            AND status = 'pending'
                            AND candidate_commit_sha = ?6
                          """,
                          [actor.id, now_iso, request_id, note, run_id, candidate_sha]
                        )

                        updated_run = repo.get!(Run, run_id)

                        {:ok, _receipt} =
                          Events.record_command_receipt(
                            scope_key,
                            request_id,
                            "record_human_critical_review",
                            %{run_id: run_id, candidate_commit_sha: candidate_sha},
                            repo: repo,
                            run_id: run_id,
                            actor: actor.id,
                            payload_digest: digest
                          )

                        event =
                          Events.append_event!(
                            run_id,
                            %{
                              event_type: "human_critical_review_recorded",
                              entity_type: "run",
                              entity_id: run_id,
                              actor: actor.id,
                              occurred_at: now_utc,
                              payload: %{
                                candidate_commit_sha: candidate_sha,
                                request_id: request_id,
                                note: note
                              }
                            },
                            repo: repo
                          )

                        {:ok, {updated_run, [event]}}
                      end
                  end
              end
            end)

          unwrap_and_broadcast(repo, broadcast?, tx_res)
        end)
    end
  end

  # ---------------------------------------------------------------------------
  # 7. Read-Only Budget & Credit Summary
  # ---------------------------------------------------------------------------

  @doc """
  Computes the authoritative budget, Opus turn, and credit-metering summary for
  `run_id` directly from SQLite.
  """
  @spec summary(String.t(), keyword()) :: {:ok, map()} | {:error, :run_not_found}
  def summary(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.get(Run, run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{} = run ->
          reservations =
            BudgetReservation
            |> where([b], b.run_id == ^run_id)
            |> order_by([b], asc: b.inserted_at)
            |> repo.all()

          consumed =
            Enum.count(reservations, fn r -> r.status in @consumed_statuses end)

          remaining = max(0, run.opus_turn_allowance - consumed)
          uncertain? = Enum.any?(reservations, fn r -> r.status == "uncertain_reconciling" end)
          active_sha = run.candidate_commit_sha || run.head_commit_sha

          final_review_satisfied? =
            not run.opus_final_review_required or
              run.opus_final_review_candidate_sha == active_sha or
              run.human_critical_review_candidate_sha == active_sha

          stop_cap = effective_credit_stop_cap(run)
          projected = run.credits_reported_total_micros + run.credits_estimated_outstanding_micros

          {:ok,
           %{
             run_id: run.id,
             risk_category: run.risk_category,
             active_commit_sha: active_sha,
             opus_turn_allowance: run.opus_turn_allowance,
             opus_turns_reserved: run.opus_turns_reserved,
             opus_turns_spent: run.opus_turns_spent,
             opus_turns_consumed: consumed,
             opus_turns_remaining: remaining,
             opus_final_review_required: run.opus_final_review_required,
             opus_final_review_candidate_sha: run.opus_final_review_candidate_sha,
             human_critical_review_candidate_sha: run.human_critical_review_candidate_sha,
             final_review_satisfied?: final_review_satisfied?,
             has_uncertain_reconciling?: uncertain?,
             credit_limit_micros: run.credit_limit_micros,
             credit_stop_threshold_bps: run.credit_stop_threshold_bps,
             effective_credit_stop_cap_micros: stop_cap,
             credits_estimated_outstanding_micros: run.credits_estimated_outstanding_micros,
             credits_reported_total_micros: run.credits_reported_total_micros,
             credits_projected_total_micros: projected,
             credit_threshold_reached?: projected >= stop_cap,
             metering_delayed: run.metering_delayed,
             reservations: reservations
           }}
      end
    end)
  end

  @doc """
  Computes the effective credit stop cap in micro-credits (applies
  `credit_stop_threshold_bps` when `metering_delayed` is `true`).
  """
  @spec effective_credit_stop_cap(Run.t()) :: non_neg_integer()
  def effective_credit_stop_cap(%Run{} = run) do
    if run.metering_delayed do
      div(run.credit_limit_micros * run.credit_stop_threshold_bps, 10_000)
    else
      run.credit_limit_micros
    end
  end

  @doc """
  Checks whether adding `extra_est_micros` would exceed the run's active credit
  stop cap.
  """
  @spec exceeds_credit_stop_cap?(Run.t(), non_neg_integer()) :: boolean()
  def exceeds_credit_stop_cap?(%Run{} = run, extra_est_micros \\ 0) do
    stop_cap = effective_credit_stop_cap(run)
    run.credits_reported_total_micros + run.credits_estimated_outstanding_micros + extra_est_micros > stop_cap
  end

  @doc """
  Lists evidence kinds invalidated upon candidate/PR head commit change.
  """
  @spec invalidated_evidence_kinds() :: [String.t()]
  def invalidated_evidence_kinds, do: @invalidated_evidence_kinds

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp normalize_purpose(p) when p in [:strategy, "strategy"], do: {:ok, "strategy"}
  defp normalize_purpose(p) when p in [:escalation, "escalation"], do: {:ok, "escalation"}
  defp normalize_purpose(p) when p in [:final_review, "final_review"], do: {:ok, "final_review"}
  defp normalize_purpose(_), do: {:error, :invalid_purpose}

  defp has_uncertain_reconciling?(repo, run_id) do
    %{rows: [[flag]]} =
      repo.query!(
        """
        SELECT EXISTS (
          SELECT 1 FROM budget_reservations
          WHERE run_id = ?1 AND status = 'uncertain_reconciling'
        )
        """,
        [run_id]
      )

    flag == 1
  end

  defp count_consumed_opus_turns(repo, run_id) do
    %{rows: [[count]]} =
      repo.query!(
        """
        SELECT COUNT(*)
        FROM budget_reservations
        WHERE run_id = ?1
          AND status IN ('reserved', 'dispatched', 'uncertain_reconciling', 'spent', 'expired_candidate_changed')
        """,
        [run_id]
      )

    count || 0
  end

  defp extract_usage_info(map) when is_map(map) do
    usage = Map.get(map, :usage) || Map.get(map, "usage")

    case usage do
      %UsageReport{} = u ->
        delayed? =
          u.metering_status != :reported or is_nil(u.reported_credits_micros) or
            fetch_bool(map, :metering_delayed)

        %{
          reported_credits_micros: if(delayed?, do: nil, else: u.reported_credits_micros),
          provider_usage_id: u.provider_usage_id,
          delayed?: delayed?
        }

      u when is_map(u) ->
        micros = fetch_val(u, :reported_credits_micros) || fetch_val(u, :credits_micros)
        status = fetch_val(u, :metering_status)

        delayed? =
          status in [:pending, "pending", :unavailable, "unavailable"] or
            is_nil(micros) or
            fetch_bool(u, :metering_delayed) or
            fetch_bool(map, :metering_delayed)

        %{
          reported_credits_micros: if(delayed?, do: nil, else: micros),
          provider_usage_id: fetch_val(u, :provider_usage_id),
          delayed?: delayed?
        }

      _ ->
        micros = fetch_val(map, :reported_credits_micros)
        delayed? = is_nil(micros) or fetch_bool(map, :metering_delayed)

        %{
          reported_credits_micros: if(delayed?, do: nil, else: micros),
          provider_usage_id: fetch_val(map, :provider_usage_id),
          delayed?: delayed?
        }
    end
  end

  defp settle_reservation_usage!(repo, run, res, %{delayed?: true}, _now_utc, now_iso) do
    mark_run_metering_delayed!(repo, run.id, res.id, res.attempt_id, now_iso)
    :ok
  end

  defp settle_reservation_usage!(repo, run, res, %{delayed?: false, reported_credits_micros: micros, provider_usage_id: puid}, now_utc, now_iso)
       when is_integer(micros) and micros >= 0 do
    already_recorded? =
      is_binary(puid) and puid != "" and
        match?(%CreditLedgerEntry{}, repo.get_by(CreditLedgerEntry, run_id: run.id, provider_usage_id: puid))

    if not already_recorded? do
      est_release = min(res.estimated_credits_micros || 0, run.credits_estimated_outstanding_micros)

      if est_release > 0 do
        %CreditLedgerEntry{}
        |> CreditLedgerEntry.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          task_id: res.task_id,
          attempt_id: res.attempt_id,
          budget_reservation_id: res.id,
          model_id: "opus_5_5",
          effort_level: res.verified_effort || res.requested_effort || "low",
          entry_kind: "estimate_release",
          credits_micros: est_release,
          metering_state: "reported_final",
          recorded_at: now_utc
        })
        |> repo.insert!()

        mark_holds_settled!(repo, run.id, res.id, nil)
      end

      %CreditLedgerEntry{}
      |> CreditLedgerEntry.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        task_id: res.task_id,
        attempt_id: res.attempt_id,
        budget_reservation_id: res.id,
        model_id: "opus_5_5",
        effort_level: res.verified_effort || res.requested_effort || "low",
        entry_kind: "reported_usage",
        credits_micros: micros,
        metering_state: "reported_final",
        provider_usage_id: puid,
        recorded_at: now_utc
      })
      |> repo.insert!()

      repo.query!(
        """
        UPDATE runs
        SET credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
            credits_reported_total_micros = credits_reported_total_micros + ?2,
            updated_at = ?3
        WHERE id = ?4
        """,
        [est_release, micros, now_iso, run.id]
      )
    end

    :ok
  end

  defp settle_reservation_usage!(_repo, _run, _res, _usage_info, _now_utc, _now_iso), do: :ok

  defp mark_run_metering_delayed!(repo, run_id, res_id, attempt_id, now_iso) do
    repo.query!(
      "UPDATE runs SET metering_delayed = 1, updated_at = ?1 WHERE id = ?2",
      [now_iso, run_id]
    )

    cond do
      is_binary(res_id) ->
        repo.query!(
          """
          UPDATE credit_ledger_entries
          SET metering_state = 'delayed_pending'
          WHERE run_id = ?1 AND budget_reservation_id = ?2 AND entry_kind = 'estimate_hold'
          """,
          [run_id, res_id]
        )

      is_binary(attempt_id) ->
        repo.query!(
          """
          UPDATE credit_ledger_entries
          SET metering_state = 'delayed_pending'
          WHERE run_id = ?1 AND attempt_id = ?2 AND entry_kind = 'estimate_hold'
          """,
          [run_id, attempt_id]
        )

      true ->
        :ok
    end

    :ok
  end

  defp mark_holds_settled!(repo, run_id, res_id, attempt_id) do
    cond do
      is_binary(res_id) ->
        repo.query!(
          """
          UPDATE credit_ledger_entries
          SET metering_state = 'reported_final'
          WHERE run_id = ?1 AND budget_reservation_id = ?2 AND entry_kind = 'estimate_hold'
          """,
          [run_id, res_id]
        )

      is_binary(attempt_id) ->
        repo.query!(
          """
          UPDATE credit_ledger_entries
          SET metering_state = 'reported_final'
          WHERE run_id = ?1 AND attempt_id = ?2 AND entry_kind = 'estimate_hold'
          """,
          [run_id, attempt_id]
        )

      true ->
        :ok
    end
  end

  defp resolve_release_estimate(repo, run, attrs, res_id, attempt_id) do
    explicit = fetch_val(attrs, :release_estimate_micros)

    raw =
      cond do
        is_integer(explicit) and explicit >= 0 ->
          explicit

        is_binary(res_id) ->
          %{rows: [[sum]]} =
            repo.query!(
              """
              SELECT COALESCE(SUM(credits_micros), 0)
              FROM credit_ledger_entries
              WHERE run_id = ?1 AND budget_reservation_id = ?2
                AND entry_kind = 'estimate_hold'
                AND metering_state IN ('estimated', 'delayed_pending')
              """,
              [run.id, res_id]
            )

          sum || 0

        is_binary(attempt_id) ->
          %{rows: [[sum]]} =
            repo.query!(
              """
              SELECT COALESCE(SUM(credits_micros), 0)
              FROM credit_ledger_entries
              WHERE run_id = ?1 AND attempt_id = ?2
                AND entry_kind = 'estimate_hold'
                AND metering_state IN ('estimated', 'delayed_pending')
              """,
              [run.id, attempt_id]
            )

          sum || 0

        true ->
          0
      end

    min(max(0, raw), run.credits_estimated_outstanding_micros)
  end

  defp has_delayed_pending_holds?(repo, run_id) do
    %{rows: [[flag]]} =
      repo.query!(
        """
        SELECT EXISTS (
          SELECT 1 FROM credit_ledger_entries
          WHERE run_id = ?1 AND entry_kind = 'estimate_hold' AND metering_state = 'delayed_pending'
        )
        """,
        [run_id]
      )

    flag == 1
  end

  defp normalize_mismatch_map(%Mismatch{} = m) do
    %{
      "reason" => to_string(m.reason || "effort_mismatch"),
      "requested_model" => m.requested_model,
      "active_model" => m.active_model,
      "requested_effort" => m.requested_effort,
      "active_effort" => m.active_effort,
      "available_models" => m.available_models || [],
      "available_efforts" => m.available_efforts || [],
      "protocol_version" => to_string(m.protocol_version || :unknown),
      "message" => m.message
    }
  end

  defp normalize_mismatch_map(map) when is_map(map) do
    Map.new(map, fn {k, v} -> {to_string(k), v} end)
  end

  defp normalize_mismatch_map(other), do: %{"reason" => inspect(other)}

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> {:ok, val}
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, {:ok, val}} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp unwrap_and_broadcast(repo, broadcast?, {:ok, {value, events}}) do
    maybe_broadcast(repo, broadcast?, events)
    {:ok, value}
  end

  defp unwrap_and_broadcast(_repo, _broadcast?, {:error, reason}), do: {:error, reason}

  defp maybe_broadcast(repo, true, events) when is_list(events) and events != [] do
    # Never broadcast while inside an outer uncommitted transaction!
    if not repo.in_transaction?() do
      Events.broadcast_after_commit(events)
    end

    :ok
  end

  defp maybe_broadcast(_repo, _broadcast?, _events), do: :ok

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    previous = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(previous)
    end
  end

  defp maybe_put_opt(map, _key, nil), do: map
  defp maybe_put_opt(map, key, val), do: Map.put(map, key, val)

  defp fetch_val(map, key) when is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} -> val
      :error -> Map.get(map, Atom.to_string(key))
    end
  end

  defp fetch_str(map, key, default) do
    case fetch_val(map, key) do
      val when is_binary(val) -> val
      val when is_atom(val) and not is_nil(val) -> Atom.to_string(val)
      _ -> default
    end
  end

  defp fetch_int(map, key, default) do
    case fetch_val(map, key) do
      val when is_integer(val) -> val
      _ -> default
    end
  end

  defp fetch_bool(map, key) do
    fetch_val(map, key) in [true, 1, "true"]
  end
end
