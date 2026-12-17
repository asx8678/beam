defmodule Beam.Repo.Migrations.CreateRunsAndPlanRevisions do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE runs (
      id TEXT PRIMARY KEY,
      project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
      mode TEXT NOT NULL
        CHECK(mode IN ('goal', 'pr_review', 'bug_fix')),
      goal TEXT NOT NULL,
      pr_url TEXT,
      pr_ref TEXT,
      read_only_mode INTEGER NOT NULL DEFAULT 0
        CHECK(read_only_mode IN (0, 1) AND (mode != 'pr_review' OR read_only_mode = 1)),
      base_commit_sha TEXT NOT NULL
        CHECK(length(base_commit_sha) IN (40, 64)),
      head_commit_sha TEXT NOT NULL
        CHECK(length(head_commit_sha) IN (40, 64)),
      candidate_commit_sha TEXT
        CHECK(candidate_commit_sha IS NULL OR length(candidate_commit_sha) IN (40, 64)),
      run_branch TEXT,
      frozen_reproducer_digest TEXT
        CHECK(frozen_reproducer_digest IS NULL OR length(frozen_reproducer_digest) = 64),
      environment_digest TEXT NOT NULL
        CHECK(length(environment_digest) = 64),
      data_sources_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(data_sources_json) AND json_type(data_sources_json) = 'array'),
      status TEXT NOT NULL
        CHECK(status IN ('initializing', 'planning', 'running', 'paused', 'blocked', 'awaiting_review', 'completed', 'failed', 'cancelled')),
      risk_category TEXT NOT NULL DEFAULT 'routine'
        CHECK(risk_category IN ('routine', 'complex', 'critical')),
      risk_reason TEXT,
      active_planner TEXT NOT NULL DEFAULT 'haiku_5_5'
        CHECK(active_planner IN ('haiku_5_5', 'haiku_max', 'opus_5_5')),
      requested_effort TEXT NOT NULL DEFAULT 'default',
      active_effort TEXT NOT NULL DEFAULT 'default',
      effort_fallback_policy TEXT NOT NULL DEFAULT 'block_and_ask'
        CHECK(effort_fallback_policy IN ('block_and_ask', 'downgrade_to_haiku_standard')),
      effort_mismatch_json TEXT
        CHECK(effort_mismatch_json IS NULL OR json_valid(effort_mismatch_json)),
      current_plan_revision INTEGER NOT NULL DEFAULT 0
        CHECK(current_plan_revision >= 0),
      opus_turn_allowance INTEGER NOT NULL DEFAULT 0
        CHECK(opus_turn_allowance >= 0),
      opus_turns_reserved INTEGER NOT NULL DEFAULT 0
        CHECK(opus_turns_reserved >= 0),
      opus_turns_spent INTEGER NOT NULL DEFAULT 0
        CHECK(opus_turns_spent >= 0),
      opus_final_review_required INTEGER NOT NULL DEFAULT 0
        CHECK(opus_final_review_required IN (0, 1)),
      opus_final_review_candidate_sha TEXT
        CHECK(opus_final_review_candidate_sha IS NULL OR length(opus_final_review_candidate_sha) IN (40, 64)),
      human_critical_review_candidate_sha TEXT
        CHECK(human_critical_review_candidate_sha IS NULL OR length(human_critical_review_candidate_sha) IN (40, 64)),
      credit_limit_micros INTEGER NOT NULL
        CHECK(credit_limit_micros >= 0),
      credit_stop_threshold_bps INTEGER NOT NULL DEFAULT 9000
        CHECK(credit_stop_threshold_bps BETWEEN 1000 AND 10000),
      credits_estimated_outstanding_micros INTEGER NOT NULL DEFAULT 0
        CHECK(credits_estimated_outstanding_micros >= 0),
      credits_reported_total_micros INTEGER NOT NULL DEFAULT 0
        CHECK(credits_reported_total_micros >= 0),
      metering_delayed INTEGER NOT NULL DEFAULT 0
        CHECK(metering_delayed IN (0, 1)),
      time_limit_sec INTEGER NOT NULL DEFAULT 3600
        CHECK(time_limit_sec > 0),
      deadline_at TEXT NOT NULL,
      policy_version_snapshot INTEGER NOT NULL
        CHECK(policy_version_snapshot >= 1),
      pause_new_work INTEGER NOT NULL DEFAULT 0
        CHECK(pause_new_work IN (0, 1)),
      blocker_summary TEXT,
      last_event_seq INTEGER NOT NULL DEFAULT 0
        CHECK(last_event_seq >= 0),
      started_at TEXT,
      completed_at TEXT,
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      CHECK(opus_turns_reserved + opus_turns_spent <= opus_turn_allowance)
    )
    """)

    execute("CREATE INDEX idx_runs_project_status ON runs(project_id, status)")

    execute("""
    CREATE INDEX idx_runs_active ON runs(status)
    WHERE status IN ('initializing', 'planning', 'running', 'paused', 'blocked', 'awaiting_review')
    """)

    execute("""
    CREATE TABLE plan_revisions (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      revision_number INTEGER
        CHECK(revision_number IS NULL OR revision_number >= 1),
      based_on_revision INTEGER NOT NULL
        CHECK(based_on_revision >= 0),
      kind TEXT NOT NULL
        CHECK(kind IN ('initial', 'amendment', 'user_correction', 'system_replan')),
      planner_model TEXT NOT NULL
        CHECK(planner_model IN ('haiku_5_5', 'haiku_max', 'opus_5_5', 'operator', 'system')),
      planner_effort TEXT NOT NULL,
      reason TEXT NOT NULL,
      requested_workers INTEGER NOT NULL DEFAULT 1
        CHECK(requested_workers >= 0),
      worker_profile TEXT,
      proposal_json TEXT NOT NULL
        CHECK(json_valid(proposal_json)),
      operations_summary_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(operations_summary_json) AND json_type(operations_summary_json) = 'array'),
      status TEXT NOT NULL
        CHECK(status IN ('accepted', 'rejected', 'pending_approval')),
      rejection_reason TEXT,
      created_at TEXT NOT NULL
    )
    """)

    execute("""
    CREATE UNIQUE INDEX idx_plan_revisions_accepted
    ON plan_revisions(run_id, revision_number)
    WHERE status = 'accepted'
    """)

    execute("CREATE INDEX idx_plan_revisions_run_created ON plan_revisions(run_id, created_at)")
  end

  def down do
    execute("DROP TABLE IF EXISTS plan_revisions")
    execute("DROP TABLE IF EXISTS runs")
  end
end
