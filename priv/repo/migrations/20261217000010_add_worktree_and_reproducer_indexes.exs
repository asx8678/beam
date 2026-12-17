defmodule Beam.Repo.Migrations.AddWorktreeAndReproducerIndexes do
  use Ecto.Migration

  def up do
    execute("""
    CREATE INDEX idx_attempts_reconciliation_pending
    ON task_attempts(task_id, reconciliation_status)
    WHERE reconciliation_status = 'pending'
    """)

    execute("""
    CREATE INDEX idx_attempts_worktree_active
    ON task_attempts(run_id, worktree_path)
    WHERE worktree_path IS NOT NULL
    """)

    execute("""
    CREATE INDEX idx_evidence_verify_candidate
    ON evidence_items(task_id, commit_sha, applicability_status)
    WHERE evidence_kind = 'verification_check' AND assertions_passed = 1
    """)

    execute("""
    CREATE INDEX idx_tasks_reproducer_digest
    ON tasks(run_id, frozen_reproducer_digest)
    WHERE frozen_reproducer_digest IS NOT NULL
    """)
  end

  def down do
    execute("DROP INDEX IF EXISTS idx_tasks_reproducer_digest")
    execute("DROP INDEX IF EXISTS idx_evidence_verify_candidate")
    execute("DROP INDEX IF EXISTS idx_attempts_worktree_active")
    execute("DROP INDEX IF EXISTS idx_attempts_reconciliation_pending")
  end
end
