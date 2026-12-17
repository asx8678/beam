defmodule Beam.Repo.Migrations.CreateExternalActions do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE external_actions (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
      attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      pending_decision_id TEXT NOT NULL REFERENCES pending_decisions(id) ON DELETE RESTRICT,
      action_kind TEXT NOT NULL
        CHECK(action_kind IN ('connector_fetch', 'git_push_branch', 'git_create_pr')),
      idempotency_key TEXT NOT NULL UNIQUE,
      candidate_commit_sha TEXT
        CHECK(candidate_commit_sha IS NULL OR length(candidate_commit_sha) IN (40, 64)),
      target_params_json TEXT NOT NULL
        CHECK(json_valid(target_params_json)),
      status TEXT NOT NULL DEFAULT 'planned'
        CHECK(status IN ('planned', 'in_flight', 'uncertain_needs_reconcile', 'succeeded', 'failed', 'aborted')),
      external_ref TEXT,
      payload_digest TEXT
        CHECK(payload_digest IS NULL OR length(payload_digest) = 64),
      payload_bytes INTEGER
        CHECK(payload_bytes IS NULL OR payload_bytes >= 0),
      stored_artifact_id TEXT REFERENCES artifact_records(id) ON DELETE SET NULL,
      error_summary TEXT,
      dispatched_at TEXT,
      completed_at TEXT,
      reconciled_at TEXT,
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
    """)

    execute("CREATE INDEX idx_ext_actions_run_status ON external_actions(run_id, status)")
    execute("CREATE INDEX idx_ext_actions_decision ON external_actions(pending_decision_id)")
    execute("CREATE INDEX idx_ext_actions_task_active ON external_actions(task_id, status)")
  end

  def down do
    execute("DROP TABLE IF EXISTS external_actions")
  end
end
