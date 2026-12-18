defmodule Beam.Budget.Reservations do
  @moduledoc false
  alias Beam.Budget.Accounting
  alias Beam.Budget.Persistence
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.CreditLedgerEntry
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def mark_turn_uncertain(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        actor = opts |> Keyword.get(:actor, "budget") |> to_string()
        reason = Keyword.get(opts, :reason, "transport_dropped")

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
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

        Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
      end
    )
  end

  def reconcile_uncertain_turn(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        actor = opts |> Keyword.get(:actor, "recovery") |> to_string()

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            case repo.get(BudgetReservation, reservation_id) do
              nil ->
                {:error, :reservation_not_found}

              %BudgetReservation{status: "spent", reconciled_at: rec_at} = existing
              when not is_nil(rec_at) ->
                {:ok, {existing, []}}

              %BudgetReservation{status: status} = res
              when status in ["uncertain_reconciling", "dispatched"] ->
                run = repo.get!(Run, res.run_id)
                usage_info = Accounting.extract_usage_info(Map.new(opts))
                approved? = Keyword.get(opts, :approved, false) == true
                cand_sha = Keyword.get(opts, :candidate_commit_sha) || res.candidate_commit_sha
                active_sha = run.candidate_commit_sha || run.head_commit_sha

                updates = %{
                  status: "spent",
                  reconciled_at: now_utc,
                  completed_at: res.completed_at || now_utc,
                  reported_credits_micros:
                    usage_info.reported_credits_micros || res.reported_credits_micros
                }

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

                  if res.purpose == "final_review" and approved? and is_binary(cand_sha) and
                       cand_sha == active_sha do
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

        Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
      end
    )
  end

  def release_unused_reservation(reservation_id, opts \\ []) when is_binary(reservation_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        actor = opts |> Keyword.get(:actor, "budget") |> to_string()
        reason = Keyword.get(opts, :reason, "pre_dispatch_abort")
        effort_mismatch = Keyword.get(opts, :effort_mismatch)

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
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
                      |> Accounting.normalize_mismatch_map()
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
                            payload: Accounting.normalize_mismatch_map(effort_mismatch)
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

        Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
      end
    )
  end

  # ---------------------------------------------------------------------------
  # 3. All-Model Credit Holds & Delayed Metering Settlement
  # ---------------------------------------------------------------------------

  def record_credit_estimate_hold(run_id, attrs, opts \\ [])
      when is_binary(run_id) and is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        credits = max(0, Persistence.fetch_int(attrs, :credits_micros, 0))
        metering_state = Persistence.fetch_str(attrs, :metering_state, "estimated")

        delayed_flag =
          if metering_state == "delayed_pending" or
               Persistence.fetch_bool(attrs, :metering_delayed),
             do: 1,
             else: 0

        Persistence.run_in_immediate_tx(repo, fn ->
          case repo.get(Run, run_id) do
            nil ->
              {:error, :run_not_found}

            %Run{} ->
              entry_attrs = %{
                id: Validations.uuid7(),
                run_id: run_id,
                task_id: Persistence.fetch_val(attrs, :task_id),
                attempt_id: Persistence.fetch_val(attrs, :attempt_id),
                budget_reservation_id: Persistence.fetch_val(attrs, :budget_reservation_id),
                model_id: Persistence.fetch_str(attrs, :model_id, "haiku_5_5"),
                effort_level: Persistence.fetch_str(attrs, :effort_level, "default"),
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
      end
    )
  end
end
