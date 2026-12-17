defmodule Beam.Repo.Migrations.CreateCommandReceipts do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE command_receipts (
      id TEXT PRIMARY KEY,
      scope_key TEXT NOT NULL,
      run_id TEXT REFERENCES runs(id) ON DELETE CASCADE,
      request_id TEXT NOT NULL,
      command_type TEXT NOT NULL,
      actor TEXT NOT NULL,
      payload_digest TEXT NOT NULL
        CHECK(length(payload_digest) = 64),
      outcome TEXT NOT NULL
        CHECK(outcome IN ('accepted', 'rejected')),
      response_json TEXT NOT NULL
        CHECK(json_valid(response_json)),
      created_at TEXT NOT NULL,
      UNIQUE(scope_key, request_id)
    )
    """)

    execute("CREATE INDEX idx_command_receipts_run ON command_receipts(run_id, created_at)")
  end

  def down do
    execute("DROP TABLE IF EXISTS command_receipts")
  end
end
