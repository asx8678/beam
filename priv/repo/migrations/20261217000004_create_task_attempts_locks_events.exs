defmodule Beam.Repo.Migrations.CreateTaskAttemptsLocksEvents do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE task_attempts (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
      attempt_number INTEGER NOT NULL
        CHECK(attempt_number >= 1),
      plan_revision INTEGER NOT NULL
        CHECK(plan_revision >= 0),
      worker_node TEXT NOT NULL,
      worker_pid TEXT,
      model_id TEXT,
      requested_effort TEXT,
      verified_effort TEXT,
      worktree_path TEXT,
      worktree_branch TEXT,
      isolated_workdir TEXT,
      base_commit_sha TEXT NOT NULL
        CHECK(length(base_commit_sha) IN (40, 64)),
      result_commit_sha TEXT
        CHECK(result_commit_sha IS NULL OR length(result_commit_sha) IN (40, 64)),
      process_status TEXT NOT NULL DEFAULT 'starting'
        CHECK(process_status IN ('starting', 'running', 'exited_ok', 'exited_error', 'timed_out', 'cancelled', 'crashed', 'reconciled_orphan')),
      outcome_status TEXT NOT NULL DEFAULT 'in_progress'
        CHECK(outcome_status IN ('in_progress', 'completed_valid', 'completed_unknown', 'awaiting_approval', 'needs_reconciliation', 'failed', 'superseded', 'late_ignored')),
      reconciliation_status TEXT NOT NULL DEFAULT 'none'
        CHECK(reconciliation_status IN ('none', 'pending', 'reconciled_clean', 'reconciled_discarded')),
      error_code TEXT,
      error_summary TEXT,
      new_evidence_count INTEGER NOT NULL DEFAULT 0
        CHECK(new_evidence_count >= 0),
      estimated_credits_micros INTEGER NOT NULL DEFAULT 0
        CHECK(estimated_credits_micros >= 0),
      reported_credits_micros INTEGER
        CHECK(reported_credits_micros IS NULL OR reported_credits_micros >= 0),
      started_at TEXT NOT NULL,
      heartbeat_at TEXT NOT NULL,
      finished_at TEXT,
      superseded_at TEXT,
      UNIQUE(task_id, attempt_number)
    )
    """)

    execute("""
    CREATE UNIQUE INDEX idx_attempts_one_live
    ON task_attempts(task_id)
    WHERE outcome_status = 'in_progress'
    """)

    execute("CREATE INDEX idx_attempts_run_live ON task_attempts(run_id, outcome_status)")

    execute("""
    CREATE TABLE resource_locks (
      lock_name TEXT PRIMARY KEY,
      owner_run_id TEXT REFERENCES runs(id) ON DELETE SET NULL,
      owner_task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
      owner_attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      owner_token TEXT,
      acquired_at TEXT,
      lease_expires_at TEXT
    )
    """)

    execute("""
    INSERT INTO resource_locks (lock_name)
    VALUES ('active_run_slot'), ('sandbox_slot'), ('git_integration_slot')
    """)

    execute("""
    CREATE TABLE run_events (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      seq INTEGER NOT NULL
        CHECK(seq >= 1),
      event_type TEXT NOT NULL,
      entity_type TEXT,
      entity_id TEXT,
      actor TEXT NOT NULL,
      payload_json TEXT NOT NULL DEFAULT '{}'
        CHECK(json_valid(payload_json)),
      occurred_at TEXT NOT NULL,
      UNIQUE(run_id, seq)
    )
    """)

    execute("CREATE INDEX idx_run_events_type ON run_events(run_id, event_type, seq)")

    execute("""
    CREATE TRIGGER trg_run_events_append_only_update
    BEFORE UPDATE ON run_events
    BEGIN
      SELECT RAISE(ABORT, 'run_events is append-only');
    END
    """)
  end

  def down do
    execute("DROP TRIGGER IF EXISTS trg_run_events_append_only_update")
    execute("DROP TABLE IF EXISTS run_events")
    execute("DROP TABLE IF EXISTS resource_locks")
    execute("DROP TABLE IF EXISTS task_attempts")
  end
end
