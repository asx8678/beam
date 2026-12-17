defmodule Beam.Repo.Migrations.CreatePendingDecisions do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE pending_decisions (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT REFERENCES tasks(id) ON DELETE CASCADE,
      attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      decision_kind TEXT NOT NULL
        CHECK(decision_kind IN ('test_access_fetch', 'scope_expansion', 'effort_mismatch_fallback', 'budget_increase', 'human_critical_review', 'git_publish_pr')),
      policy_outcome TEXT NOT NULL
        CHECK(policy_outcome IN ('approval_needed', 'blocked')),
      check_name TEXT,
      runner_profile TEXT,
      policy_version INTEGER NOT NULL
        CHECK(policy_version >= 1),
      base_commit_sha TEXT NOT NULL
        CHECK(length(base_commit_sha) IN (40, 64)),
      candidate_commit_sha TEXT NOT NULL
        CHECK(length(candidate_commit_sha) IN (40, 64)),
      target_revision_sha TEXT
        CHECK(target_revision_sha IS NULL OR length(target_revision_sha) IN (40, 64)),
      inputs_digest TEXT NOT NULL
        CHECK(length(inputs_digest) = 64),
      request_binding_digest TEXT NOT NULL
        CHECK(length(request_binding_digest) = 64),
      action_type TEXT NOT NULL,
      resource_canonical TEXT NOT NULL
        CHECK(json_valid(resource_canonical)),
      exact_operation TEXT NOT NULL,
      what_leaves_machine TEXT NOT NULL,
      what_test_receives TEXT NOT NULL,
      agent_rationale TEXT NOT NULL,
      blocker_remediation TEXT,
      status TEXT NOT NULL DEFAULT 'pending'
        CHECK(
          status IN ('pending', 'approved_consumed', 'denied', 'expired', 'invalidated', 'blocked_no_override')
          AND (policy_outcome != 'blocked' OR status = 'blocked_no_override')
        ),
      expires_at TEXT NOT NULL,
      decided_by TEXT,
      decided_at TEXT,
      decision_request_id TEXT,
      decision_note TEXT,
      consumed_external_action_id TEXT,
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
    """)

    execute("CREATE INDEX idx_decisions_run_status ON pending_decisions(run_id, status, expires_at)")

    execute("""
    CREATE UNIQUE INDEX idx_decisions_dedup_pending
    ON pending_decisions(run_id, request_binding_digest)
    WHERE status = 'pending'
    """)

    execute("CREATE INDEX idx_decisions_task_status ON pending_decisions(task_id, status)")
  end

  def down do
    execute("DROP TABLE IF EXISTS pending_decisions")
  end
end
