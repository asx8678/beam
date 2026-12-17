defmodule Beam.Repo.Migrations.CreateBudgetReservationsAndCredits do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE budget_reservations (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      decision_id TEXT NOT NULL,
      task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
      attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      plan_revision INTEGER NOT NULL
        CHECK(plan_revision >= 0),
      purpose TEXT NOT NULL
        CHECK(purpose IN ('strategy', 'escalation', 'final_review')),
      status TEXT NOT NULL DEFAULT 'reserved'
        CHECK(status IN ('reserved', 'dispatched', 'uncertain_reconciling', 'spent', 'released_before_dispatch', 'expired_candidate_changed')),
      model_id TEXT NOT NULL DEFAULT 'opus_5_5',
      requested_effort TEXT NOT NULL DEFAULT 'low',
      verified_effort TEXT,
      candidate_commit_sha TEXT
        CHECK(candidate_commit_sha IS NULL OR length(candidate_commit_sha) IN (40, 64)),
      review_binding_digest TEXT
        CHECK(review_binding_digest IS NULL OR length(review_binding_digest) = 64),
      brief_sha256 TEXT
        CHECK(brief_sha256 IS NULL OR length(brief_sha256) = 64),
      estimated_credits_micros INTEGER NOT NULL DEFAULT 0
        CHECK(estimated_credits_micros >= 0),
      reported_credits_micros INTEGER
        CHECK(reported_credits_micros IS NULL OR reported_credits_micros >= 0),
      is_retry_of_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL,
      dispatched_at TEXT,
      completed_at TEXT,
      reconciled_at TEXT,
      expired_at TEXT,
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      UNIQUE(run_id, decision_id)
    )
    """)

    execute("CREATE INDEX idx_budget_res_run_status ON budget_reservations(run_id, status)")

    execute("""
    ALTER TABLE plan_revisions
    ADD COLUMN budget_reservation_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL
    """)

    execute("""
    CREATE INDEX idx_plan_revisions_budget_res
    ON plan_revisions(budget_reservation_id)
    WHERE budget_reservation_id IS NOT NULL
    """)

    execute("""
    CREATE TABLE credit_ledger_entries (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
      attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      budget_reservation_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL,
      model_id TEXT NOT NULL
        CHECK(model_id IN ('haiku_5_5', 'haiku_max', 'opus_5_5')),
      effort_level TEXT NOT NULL,
      entry_kind TEXT NOT NULL
        CHECK(entry_kind IN ('estimate_hold', 'estimate_release', 'reported_usage')),
      credits_micros INTEGER NOT NULL,
      metering_state TEXT NOT NULL
        CHECK(metering_state IN ('estimated', 'delayed_pending', 'reported_final')),
      provider_usage_id TEXT,
      recorded_at TEXT NOT NULL
    )
    """)

    execute("""
    CREATE INDEX idx_credit_ledger_run_model
    ON credit_ledger_entries(run_id, model_id, metering_state)
    """)

    execute("""
    CREATE UNIQUE INDEX idx_credit_usage_dedup
    ON credit_ledger_entries(run_id, provider_usage_id)
    WHERE provider_usage_id IS NOT NULL
    """)
  end

  def down do
    execute("DROP TABLE IF EXISTS credit_ledger_entries")
    execute("DROP INDEX IF EXISTS idx_plan_revisions_budget_res")
    execute("ALTER TABLE plan_revisions DROP COLUMN budget_reservation_id")
    execute("DROP TABLE IF EXISTS budget_reservations")
  end
end
