defmodule Beam.Repo.Migrations.CreateTasksDepsWriteReservations do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE tasks (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      plan_revision_id TEXT NOT NULL REFERENCES plan_revisions(id) ON DELETE RESTRICT,
      logical_key TEXT NOT NULL,
      parent_task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
      subplan_depth INTEGER NOT NULL DEFAULT 0
        CHECK(subplan_depth >= 0),
      kind TEXT NOT NULL
        CHECK(kind IN ('investigate', 'reproduce', 'edit', 'verify', 'publish')),
      objective TEXT NOT NULL,
      expected_deliverable TEXT NOT NULL,
      acceptance_criteria_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(acceptance_criteria_json) AND json_type(acceptance_criteria_json) = 'array'),
      worker_profile TEXT NOT NULL
        CHECK(worker_profile IN ('haiku_read_only', 'haiku_edit', 'haiku_reviewer', 'haiku_max_planner', 'opus_planner', 'opus_reviewer', 'deterministic_sandbox', 'deterministic_git')),
      requires_worktree INTEGER NOT NULL DEFAULT 0
        CHECK((kind = 'edit' AND requires_worktree = 1) OR (kind != 'edit' AND requires_worktree = 0)),
      write_paths_json TEXT NOT NULL DEFAULT '[]'
        CHECK(
          json_valid(write_paths_json)
          AND json_type(write_paths_json) = 'array'
          AND (
            (kind = 'edit' AND write_paths_json != '[]' AND json_array_length(write_paths_json) > 0)
            OR (kind != 'edit' AND write_paths_json = '[]')
          )
        ),
      input_refs_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(input_refs_json) AND json_type(input_refs_json) = 'array'),
      query_fingerprint TEXT NOT NULL
        CHECK(length(query_fingerprint) = 64),
      check_name TEXT,
      frozen_reproducer_digest TEXT
        CHECK(frozen_reproducer_digest IS NULL OR length(frozen_reproducer_digest) = 64),
      permissions_json TEXT NOT NULL DEFAULT '{}'
        CHECK(json_valid(permissions_json) AND json_type(permissions_json) = 'object'),
      priority INTEGER NOT NULL DEFAULT 100,
      status TEXT NOT NULL DEFAULT 'pending'
        CHECK(status IN ('pending', 'ready', 'claimed', 'running', 'awaiting_approval', 'awaiting_integration', 'blocked', 'completed', 'failed', 'superseded', 'cancelled')),
      finding_status TEXT NOT NULL DEFAULT 'none'
        CHECK(finding_status IN ('none', 'unverified', 'accepted_confirmed', 'accepted_unknown', 'disputed', 'invalidated')),
      no_new_evidence_streak INTEGER NOT NULL DEFAULT 0
        CHECK(no_new_evidence_streak >= 0),
      max_attempts INTEGER NOT NULL DEFAULT 3
        CHECK(max_attempts >= 1),
      attempt_count INTEGER NOT NULL DEFAULT 0
        CHECK(attempt_count >= 0),
      active_attempt_id TEXT,
      budget_cap_micros INTEGER
        CHECK(budget_cap_micros IS NULL OR budget_cap_micros >= 0),
      deadline_at TEXT,
      superseded_by_revision INTEGER,
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      UNIQUE(run_id, logical_key)
    )
    """)

    execute("""
    CREATE UNIQUE INDEX idx_tasks_dedup_active
    ON tasks(run_id, query_fingerprint)
    WHERE status NOT IN ('superseded', 'cancelled', 'failed')
    """)

    execute("CREATE INDEX idx_tasks_claim_scan ON tasks(run_id, status, priority, inserted_at)")
    execute("CREATE INDEX idx_tasks_parent ON tasks(parent_task_id)")

    execute("""
    CREATE TABLE task_dependencies (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
      depends_on_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
      satisfaction_mode TEXT NOT NULL DEFAULT 'completed_confirmed'
        CHECK(satisfaction_mode IN ('completed_confirmed', 'completed_any_finding', 'integrated_edit', 'reproduced_failure', 'verified_candidate', 'published')),
      added_in_revision INTEGER NOT NULL,
      created_at TEXT NOT NULL,
      UNIQUE(task_id, depends_on_task_id),
      CHECK(task_id != depends_on_task_id)
    )
    """)

    execute("CREATE INDEX idx_deps_task ON task_dependencies(task_id)")
    execute("CREATE INDEX idx_deps_upstream ON task_dependencies(depends_on_task_id)")

    execute("""
    CREATE TABLE task_write_reservations (
      id TEXT PRIMARY KEY,
      run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
      task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
      path_norm TEXT NOT NULL
        CHECK(path_norm != '' AND instr(path_norm, '..') = 0 AND substr(path_norm, 1, 1) != '/'),
      is_active INTEGER NOT NULL DEFAULT 0
        CHECK(is_active IN (0, 1)),
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      UNIQUE(task_id, path_norm)
    )
    """)

    execute("""
    CREATE INDEX idx_write_res_active
    ON task_write_reservations(run_id, path_norm)
    WHERE is_active = 1
    """)
  end

  def down do
    execute("DROP TABLE IF EXISTS task_write_reservations")
    execute("DROP TABLE IF EXISTS task_dependencies")
    execute("DROP TABLE IF EXISTS tasks")
  end
end
