defmodule Beam.Budget.Summary do
  @moduledoc false
  alias Beam.Budget.Persistence
  import Ecto.Query
  alias Beam.Repo
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.Run

  @consumed_statuses [
    "reserved",
    "dispatched",
    "uncertain_reconciling",
    "spent",
    "expired_candidate_changed"
  ]
  @invalidated_evidence_kinds ["verification_check", "reviewer_verdict", "diff_measurement"]

  # ---------------------------------------------------------------------------
  # 1. Pre-Dispatch Opus Turn Reservation
  # ---------------------------------------------------------------------------

  def summary(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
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

            projected =
              run.credits_reported_total_micros + run.credits_estimated_outstanding_micros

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
      end
    )
  end

  def effective_credit_stop_cap(%Run{} = run) do
    if run.metering_delayed do
      div(run.credit_limit_micros * run.credit_stop_threshold_bps, 10_000)
    else
      run.credit_limit_micros
    end
  end

  def exceeds_credit_stop_cap?(%Run{} = run, extra_est_micros \\ 0) do
    stop_cap = effective_credit_stop_cap(run)

    run.credits_reported_total_micros + run.credits_estimated_outstanding_micros +
      extra_est_micros > stop_cap
  end

  def invalidated_evidence_kinds, do: @invalidated_evidence_kinds

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  def normalize_purpose(p) when p in [:strategy, "strategy"], do: {:ok, "strategy"}

  def normalize_purpose(p) when p in [:escalation, "escalation"], do: {:ok, "escalation"}

  def normalize_purpose(p) when p in [:final_review, "final_review"], do: {:ok, "final_review"}

  def normalize_purpose(_), do: {:error, :invalid_purpose}
end
