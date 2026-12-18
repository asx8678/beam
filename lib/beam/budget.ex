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

  alias Beam.Auth
  alias Beam.Routing.Policy
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.CreditLedgerEntry
  alias Beam.Schemas.Run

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
  defdelegate reserve_opus_turn(run_id, decision_id, purpose, opts \\ []),
    to: Beam.Budget.OpusTurns

  @doc """
  Transitions an Opus turn reservation from `'reserved'` to `'dispatched'` right
  at `session/prompt` wire dispatch, permanently counting it in
  `runs.opus_turns_spent` across restarts.
  """
  @spec mark_turn_dispatched(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  defdelegate mark_turn_dispatched(reservation_id, opts \\ []), to: Beam.Budget.OpusTurns

  @doc """
  Completes a dispatched Opus turn (`'dispatched' -> 'spent'`), settling
  reported credits or flagging `runs.metering_delayed = 1` with a
  `'delayed_pending'` hold, and binding `runs.opus_final_review_candidate_sha`
  when an approved `final_review` matches the active candidate commit SHA.
  """
  @spec complete_opus_turn(String.t(), map(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  defdelegate complete_opus_turn(reservation_id, result \\ %{}, opts \\ []),
    to: Beam.Budget.OpusTurns

  @doc """
  Marks an in-flight dispatched Opus turn as `'uncertain_reconciling'` after a
  transport drop or process crash before reply, activating the reconciliation
  barrier (`:reconciliation_required`) for subsequent Opus reservations.
  """
  @spec mark_turn_uncertain(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  defdelegate mark_turn_uncertain(reservation_id, opts \\ []), to: Beam.Budget.Reservations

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
  defdelegate reconcile_uncertain_turn(reservation_id, opts \\ []), to: Beam.Budget.Reservations

  @doc """
  Releases an un-dispatched Opus reservation (`'reserved' -> 'released_before_dispatch'`)
  when pre-dispatch capability/effort verification or setup fails before any
  `session/prompt` frame is written to the wire.

  Refunds `runs.opus_turns_reserved` and releases the `estimate_hold`. Optionally
  persists `runs.effort_mismatch_json` and emits `effort_mismatch_detected`.
  """
  @spec release_unused_reservation(String.t(), keyword()) ::
          {:ok, BudgetReservation.t()} | {:error, term()}
  defdelegate release_unused_reservation(reservation_id, opts \\ []), to: Beam.Budget.Reservations

  @doc """
  Records an `estimate_hold` entry in `credit_ledger_entries` and increments
  `runs.credits_estimated_outstanding_micros`. Sets `runs.metering_delayed = 1`
  if `metering_state` is `"delayed_pending"`.
  """
  @spec record_credit_estimate_hold(String.t(), map(), keyword()) ::
          {:ok, CreditLedgerEntry.t()} | {:error, term()}
  defdelegate record_credit_estimate_hold(run_id, attrs, opts \\ []), to: Beam.Budget.Reservations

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
  defdelegate settle_reported_credits(run_id, attrs, opts \\ []), to: Beam.Budget.Settlement

  @doc """
  Releases all unsettled `'estimate_hold'` ledger entries (`metering_state IN
  ('estimated', 'delayed_pending')`) for `(run_id, attempt_id)`, inserts a
  matching `'estimate_release'` entry, decrements
  `runs.credits_estimated_outstanding_micros`, and recomputes
  `runs.metering_delayed`.

  Safe to call inside an already-open caller `BEGIN IMMEDIATE` transaction
  (e.g., from `RevisionEngine`, `WorkerServer`, or `Recovery.Reconciler`).
  Returns `{:ok, released_micros}`.
  """
  @spec release_attempt_estimate_holds(module(), String.t(), String.t(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  defdelegate release_attempt_estimate_holds(repo, run_id, attempt_id, opts \\ []),
    to: Beam.Budget.Settlement

  @doc """
  Atomically reclassifies a run's risk tier (`routine -> complex -> critical`)
  without ever reducing `opus_turn_allowance` or resetting `opus_turns_spent` /
  `opus_turns_reserved`.
  """
  @spec reclassify_risk(String.t(), Policy.risk_category(), keyword()) ::
          {:ok, Run.t()} | {:error, term()}
  defdelegate reclassify_risk(run_id, new_category, opts \\ []), to: Beam.Budget.Risk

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
  defdelegate on_candidate_commit_changed(run_id, new_commit_sha, opts \\ []),
    to: Beam.Budget.Risk

  @doc """
  Identical drift invalidation sweep for read-only `pr_review` runs updating
  `runs.head_commit_sha` and emitting `pr_head_changed`.
  """
  @spec on_pr_head_changed(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  defdelegate on_pr_head_changed(run_id, new_head_sha, opts \\ []), to: Beam.Budget.Risk

  @doc """
  Explicitly increases `runs.opus_turn_allowance` by `delta` (default `1`),
  guarded by `Beam.Auth.authorize!/3` and `(scope_key, request_id)` command
  receipt deduplication.

  Accepts either `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
  @spec increase_opus_budget(
          String.t() | Auth.Operator.t(),
          map() | String.t(),
          Auth.Operator.t() | map(),
          keyword()
        ) ::
          {:ok, Run.t()} | {:error, term()}
  defdelegate increase_opus_budget(arg1, arg2, arg3, opts \\ []), to: Beam.Budget.Allowance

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
  defdelegate record_human_critical_review(arg1, arg2, arg3, opts \\ []),
    to: Beam.Budget.CriticalReview

  @doc """
  Computes the authoritative budget, Opus turn, and credit-metering summary for
  `run_id` directly from SQLite.
  """
  @spec summary(String.t(), keyword()) :: {:ok, map()} | {:error, :run_not_found}
  defdelegate summary(run_id, opts \\ []), to: Beam.Budget.Summary

  @doc """
  Computes the effective credit stop cap in micro-credits (applies
  `credit_stop_threshold_bps` when `metering_delayed` is `true`).
  """
  @spec effective_credit_stop_cap(Run.t()) :: non_neg_integer()
  defdelegate effective_credit_stop_cap(run), to: Beam.Budget.Summary

  @doc """
  Checks whether adding `extra_est_micros` would exceed the run's active credit
  stop cap.
  """
  @spec exceeds_credit_stop_cap?(Run.t(), non_neg_integer()) :: boolean()
  defdelegate exceeds_credit_stop_cap?(run, extra_est_micros \\ 0), to: Beam.Budget.Summary

  @doc """
  Lists evidence kinds invalidated upon candidate/PR head commit change.
  """
  @spec invalidated_evidence_kinds() :: [String.t()]
  defdelegate invalidated_evidence_kinds(), to: Beam.Budget.Summary
end
