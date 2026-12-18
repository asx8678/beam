defmodule Beam.Budget.Accounting do
  @moduledoc false
  alias Beam.Budget.Persistence
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.UsageReport
  alias Beam.Schemas.CreditLedgerEntry
  alias Beam.Schemas.Validations

  def has_uncertain_reconciling?(repo, run_id) do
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

  def count_consumed_opus_turns(repo, run_id) do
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

  def extract_usage_info(map) when is_map(map) do
    usage = Map.get(map, :usage) || Map.get(map, "usage")

    case usage do
      %UsageReport{} = u ->
        delayed? =
          u.metering_status != :reported or is_nil(u.reported_credits_micros) or
            Persistence.fetch_bool(map, :metering_delayed)

        %{
          reported_credits_micros: if(delayed?, do: nil, else: u.reported_credits_micros),
          provider_usage_id: u.provider_usage_id,
          delayed?: delayed?
        }

      u when is_map(u) ->
        micros =
          Persistence.fetch_val(u, :reported_credits_micros) ||
            Persistence.fetch_val(u, :credits_micros)

        status = Persistence.fetch_val(u, :metering_status)

        delayed? =
          status in [:pending, "pending", :unavailable, "unavailable"] or
            is_nil(micros) or
            Persistence.fetch_bool(u, :metering_delayed) or
            Persistence.fetch_bool(map, :metering_delayed)

        %{
          reported_credits_micros: if(delayed?, do: nil, else: micros),
          provider_usage_id: Persistence.fetch_val(u, :provider_usage_id),
          delayed?: delayed?
        }

      _ ->
        micros = Persistence.fetch_val(map, :reported_credits_micros)
        delayed? = is_nil(micros) or Persistence.fetch_bool(map, :metering_delayed)

        %{
          reported_credits_micros: if(delayed?, do: nil, else: micros),
          provider_usage_id: Persistence.fetch_val(map, :provider_usage_id),
          delayed?: delayed?
        }
    end
  end

  def settle_reservation_usage!(repo, run, res, %{delayed?: true}, _now_utc, now_iso) do
    mark_run_metering_delayed!(repo, run.id, res.id, res.attempt_id, now_iso)
    :ok
  end

  def settle_reservation_usage!(
        repo,
        run,
        res,
        %{delayed?: false, reported_credits_micros: micros, provider_usage_id: puid},
        now_utc,
        now_iso
      )
      when is_integer(micros) and micros >= 0 do
    already_recorded? =
      is_binary(puid) and puid != "" and
        match?(
          %CreditLedgerEntry{},
          repo.get_by(CreditLedgerEntry, run_id: run.id, provider_usage_id: puid)
        )

    if not already_recorded? do
      est_release =
        min(res.estimated_credits_micros || 0, run.credits_estimated_outstanding_micros)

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
      end

      mark_holds_settled!(repo, run.id, res.id, res.attempt_id)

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

      still_delayed? = has_delayed_pending_holds?(repo, run.id)

      repo.query!(
        """
        UPDATE runs
        SET credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
            credits_reported_total_micros = credits_reported_total_micros + ?2,
            metering_delayed = CASE WHEN ?3 = 1 THEN 0 ELSE metering_delayed END,
            updated_at = ?4
        WHERE id = ?5
        """,
        [est_release, micros, if(still_delayed?, do: 0, else: 1), now_iso, run.id]
      )
    end

    :ok
  end

  def settle_reservation_usage!(_repo, _run, _res, _usage_info, _now_utc, _now_iso), do: :ok

  def mark_run_metering_delayed!(repo, run_id, res_id, attempt_id, now_iso) do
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

  def mark_holds_settled!(repo, run_id, res_id, attempt_id) do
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

  def resolve_release_estimate(repo, run, attrs, res_id, attempt_id) do
    explicit = Persistence.fetch_val(attrs, :release_estimate_micros)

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

  def has_delayed_pending_holds?(repo, run_id) do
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

  def normalize_mismatch_map(%Mismatch{} = m) do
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

  def normalize_mismatch_map(map) when is_map(map) do
    Map.new(map, fn {k, v} -> {to_string(k), v} end)
  end

  def normalize_mismatch_map(other), do: %{"reason" => inspect(other)}
end
