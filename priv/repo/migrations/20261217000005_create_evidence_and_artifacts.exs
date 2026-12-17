defmodule Beam.Repo.Migrations.CreateEvidenceAndArtifacts do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE evidence_items (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
      attempt_id TEXT NOT NULL REFERENCES task_attempts(id) ON DELETE CASCADE,
      evidence_kind TEXT NOT NULL
        CHECK(evidence_kind IN ('investigation_finding', 'reproduction_failure', 'verification_check', 'reviewer_verdict', 'diff_measurement', 'external_fixture')),
      certainty TEXT NOT NULL
        CHECK(certainty IN ('confirmed', 'unknown', 'disputed')),
      summary_redacted TEXT NOT NULL,
      structured_payload_json TEXT NOT NULL DEFAULT '{}'
        CHECK(json_valid(structured_payload_json)),
      source_ref TEXT NOT NULL,
      observed_at TEXT NOT NULL,
      freshness_ttl_sec INTEGER
        CHECK(freshness_ttl_sec IS NULL OR freshness_ttl_sec > 0),
      scope_description TEXT NOT NULL,
      uncertainty_notes TEXT,
      commit_sha TEXT NOT NULL
        CHECK(length(commit_sha) IN (40, 64)),
      inputs_digest TEXT NOT NULL
        CHECK(length(inputs_digest) = 64),
      check_digest TEXT
        CHECK(check_digest IS NULL OR length(check_digest) = 64),
      frozen_reproducer_digest TEXT
        CHECK(frozen_reproducer_digest IS NULL OR length(frozen_reproducer_digest) = 64),
      environment_digest TEXT NOT NULL
        CHECK(length(environment_digest) = 64),
      policy_version INTEGER NOT NULL DEFAULT 1
        CHECK(policy_version >= 1),
      composite_binding_digest TEXT NOT NULL
        CHECK(length(composite_binding_digest) = 64),
      assertions_passed INTEGER
        CHECK(assertions_passed IS NULL OR assertions_passed IN (0, 1)),
      applicability_status TEXT NOT NULL DEFAULT 'valid'
        CHECK(applicability_status IN ('valid', 'stale_age', 'invalidated_commit_changed', 'invalidated_inputs_changed', 'invalidated_check_changed', 'invalidated_env_changed', 'invalidated_superseded')),
      invalidated_at TEXT,
      invalidation_reason TEXT,
      reviewed_by_attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      created_at TEXT NOT NULL
    )
    """)

    execute("""
    CREATE INDEX idx_evidence_run_valid
    ON evidence_items(run_id, evidence_kind, applicability_status)
    """)

    execute("CREATE INDEX idx_evidence_binding ON evidence_items(run_id, composite_binding_digest)")
    execute("CREATE INDEX idx_evidence_task ON evidence_items(task_id)")

    execute("""
    CREATE TABLE artifact_records (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
      attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
      artifact_kind TEXT NOT NULL
        CHECK(artifact_kind IN ('sandbox_stdout', 'sandbox_stderr', 'acp_stderr', 'diff_patch', 'fetched_fixture', 'reproducer_output', 'worker_summary', 'check_report')),
      storage_path TEXT NOT NULL,
      content_type TEXT NOT NULL,
      sha256_digest TEXT NOT NULL
        CHECK(length(sha256_digest) = 64),
      byte_size INTEGER NOT NULL
        CHECK(byte_size >= 0 AND byte_size <= max_bytes_limit),
      max_bytes_limit INTEGER NOT NULL
        CHECK(max_bytes_limit >= 0),
      was_truncated INTEGER NOT NULL DEFAULT 0
        CHECK(was_truncated IN (0, 1)),
      redaction_status TEXT NOT NULL DEFAULT 'redacted'
        CHECK(redaction_status IN ('redacted', 'verified_clean')),
      redaction_rules_version INTEGER NOT NULL DEFAULT 1
        CHECK(redaction_rules_version >= 1),
      retention_expires_at TEXT NOT NULL,
      purged_at TEXT,
      created_at TEXT NOT NULL
    )
    """)

    execute("""
    CREATE INDEX idx_artifacts_retention
    ON artifact_records(retention_expires_at)
    WHERE purged_at IS NULL
    """)
  end

  def down do
    execute("DROP TABLE IF EXISTS artifact_records")
    execute("DROP TABLE IF EXISTS evidence_items")
  end
end
