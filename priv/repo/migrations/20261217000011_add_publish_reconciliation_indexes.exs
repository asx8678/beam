defmodule Beam.Repo.Migrations.AddPublishReconciliationIndexes do
  use Ecto.Migration

  def up do
    execute("""
    CREATE INDEX idx_ext_actions_reconcile_queue
    ON external_actions(run_id, action_kind, status)
    WHERE status IN ('in_flight', 'uncertain_needs_reconcile')
    """)

    execute("""
    CREATE INDEX idx_ext_actions_publish_candidate
    ON external_actions(run_id, candidate_commit_sha, action_kind)
    WHERE action_kind IN ('git_push_branch', 'git_create_pr')
    """)

    execute("""
    CREATE INDEX idx_decisions_publish_approved
    ON pending_decisions(run_id, task_id, candidate_commit_sha)
    WHERE decision_kind = 'git_publish_pr' AND status = 'approved_consumed'
    """)

    execute("""
    CREATE INDEX idx_budget_res_uncertain
    ON budget_reservations(run_id, status)
    WHERE status = 'uncertain_reconciling'
    """)
  end

  def down do
    execute("DROP INDEX IF EXISTS idx_budget_res_uncertain")
    execute("DROP INDEX IF EXISTS idx_decisions_publish_approved")
    execute("DROP INDEX IF EXISTS idx_ext_actions_publish_candidate")
    execute("DROP INDEX IF EXISTS idx_ext_actions_reconcile_queue")
  end
end
