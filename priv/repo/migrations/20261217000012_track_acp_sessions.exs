defmodule Beam.Repo.Migrations.TrackACPSessions do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE acp_sessions (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
      attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      budget_reservation_id TEXT REFERENCES budget_reservations(id) ON DELETE SET NULL,
      plan_revision INTEGER NOT NULL,
      launch_id TEXT, provider_id TEXT, adapter TEXT NOT NULL, role TEXT NOT NULL,
      model_id TEXT, requested_effort TEXT, verified_effort TEXT,
      status TEXT NOT NULL, activity TEXT NOT NULL, timeline TEXT NOT NULL,
      started_at TEXT NOT NULL, updated_at TEXT NOT NULL, finished_at TEXT
    )
    """)
    execute("CREATE INDEX idx_sessions_run ON acp_sessions(run_id, started_at)")
    execute("CREATE INDEX idx_sessions_live ON acp_sessions(finished_at, started_at)")
    execute("ALTER TABLE credit_ledger_entries ADD COLUMN acp_session_id TEXT REFERENCES acp_sessions(id) ON DELETE SET NULL")
    execute("CREATE INDEX idx_credit_session ON credit_ledger_entries(acp_session_id)")
  end

  def down do
    execute("DROP INDEX idx_credit_session")
    execute("ALTER TABLE credit_ledger_entries DROP COLUMN acp_session_id")
    execute("DROP TABLE acp_sessions")
  end
end
