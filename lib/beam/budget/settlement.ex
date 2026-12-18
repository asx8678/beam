defmodule Beam.Budget.Settlement do
  @moduledoc false
  alias Beam.Budget.Accounting
  alias Beam.Budget.Persistence
  alias Beam.Repo
  alias Beam.Schemas.CreditLedgerEntry
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def settle_reported_credits(run_id, attrs, opts \\ [])
      when is_binary(run_id) and is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)

        provider_usage_id = Persistence.fetch_val(attrs, :provider_usage_id)

        reported_micros =
          Persistence.fetch_val(attrs, :reported_credits_micros) ||
            Persistence.fetch_val(attrs, :credits_micros)

        delayed? =
          Persistence.fetch_bool(attrs, :metering_delayed) or is_nil(reported_micros)

        Persistence.run_in_immediate_tx(repo, fn ->
          case repo.get(Run, run_id) do
            nil ->
              {:error, :run_not_found}

            %Run{} = run ->
              cond do
                is_binary(provider_usage_id) and provider_usage_id != "" and
                    match?(
                      %CreditLedgerEntry{},
                      repo.get_by(CreditLedgerEntry,
                        run_id: run_id,
                        provider_usage_id: provider_usage_id
                      )
                    ) ->
                  existing =
                    repo.get_by!(CreditLedgerEntry,
                      run_id: run_id,
                      provider_usage_id: provider_usage_id
                    )

                  {:ok, {:idempotent, existing}}

                delayed? ->
                  Accounting.mark_run_metering_delayed!(
                    repo,
                    run_id,
                    Persistence.fetch_val(attrs, :budget_reservation_id),
                    Persistence.fetch_val(attrs, :attempt_id),
                    now_iso
                  )

                  {:ok, :delayed_pending}

                is_integer(reported_micros) and reported_micros >= 0 ->
                  task_id = Persistence.fetch_val(attrs, :task_id)
                  attempt_id = Persistence.fetch_val(attrs, :attempt_id)
                  res_id = Persistence.fetch_val(attrs, :budget_reservation_id)
                  model_id = Persistence.fetch_str(attrs, :model_id, "haiku_5_5")
                  effort = Persistence.fetch_str(attrs, :effort_level, "default")

                  release_amt =
                    Accounting.resolve_release_estimate(
                      repo,
                      run,
                      attrs,
                      res_id,
                      attempt_id
                    )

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

                    Accounting.mark_holds_settled!(repo, run_id, res_id, attempt_id)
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
                    still_delayed? =
                      Accounting.has_delayed_pending_holds?(repo, run_id)

                    clear_delayed? =
                      Keyword.get(opts, :clear_delayed_if_settled, true) and not still_delayed?

                    repo.query!(
                      """
                      UPDATE runs
                      SET credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
                          credits_reported_total_micros = credits_reported_total_micros + ?2,
                          metering_delayed = CASE WHEN ?3 = 1 THEN 0 ELSE metering_delayed END,
                          updated_at = ?4
                      WHERE id = ?5
                      """,
                      [
                        release_amt,
                        reported_micros,
                        if(clear_delayed?, do: 1, else: 0),
                        now_iso,
                        run_id
                      ]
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
      end
    )
  end

  def release_attempt_estimate_holds(repo, run_id, attempt_id, opts \\ [])
      when is_atom(repo) and is_binary(run_id) and is_binary(attempt_id) and is_list(opts) do
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)

    Persistence.run_in_immediate_tx(repo, fn ->
      case repo.get(Run, run_id) do
        nil ->
          {:ok, 0}

        %Run{} = run ->
          %{rows: [[raw_sum, task_id, model_id, effort_level]]} =
            repo.query!(
              """
              SELECT COALESCE(SUM(credits_micros), 0),
                     MAX(task_id),
                     MAX(model_id),
                     MAX(effort_level)
              FROM credit_ledger_entries
              WHERE run_id = ?1
                AND attempt_id = ?2
                AND entry_kind = 'estimate_hold'
                AND metering_state IN ('estimated', 'delayed_pending')
              """,
              [run_id, attempt_id]
            )

          raw_sum = raw_sum || 0

          repo.query!(
            """
            UPDATE credit_ledger_entries
            SET metering_state = 'reported_final'
            WHERE run_id = ?1
              AND attempt_id = ?2
              AND entry_kind = 'estimate_hold'
              AND metering_state IN ('estimated', 'delayed_pending')
            """,
            [run_id, attempt_id]
          )

          released = min(max(0, raw_sum), run.credits_estimated_outstanding_micros || 0)

          if released > 0 do
            %CreditLedgerEntry{}
            |> CreditLedgerEntry.changeset(%{
              id: Validations.uuid7(),
              run_id: run_id,
              task_id: task_id,
              attempt_id: attempt_id,
              model_id: model_id || "haiku_5_5",
              effort_level: effort_level || "default",
              entry_kind: "estimate_release",
              credits_micros: released,
              metering_state: "reported_final",
              recorded_at: now_utc
            })
            |> repo.insert!()
          end

          still_delayed? = Accounting.has_delayed_pending_holds?(repo, run_id)

          if released > 0 or (run.metering_delayed and not still_delayed?) do
            repo.query!(
              """
              UPDATE runs
              SET credits_estimated_outstanding_micros = MAX(0, credits_estimated_outstanding_micros - ?1),
                  metering_delayed = CASE WHEN ?2 = 1 THEN 0 ELSE metering_delayed END,
                  updated_at = ?3
              WHERE id = ?4
              """,
              [released, if(still_delayed?, do: 0, else: 1), now_iso, run_id]
            )
          end

          {:ok, released}
      end
    end)
  end
end
