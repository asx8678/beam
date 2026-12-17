defmodule Beam.Repo.Migrations.CreateProjects do
  use Ecto.Migration

  def up do
    execute("""
    CREATE TABLE projects (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL UNIQUE,
      repo_url TEXT NOT NULL,
      local_mirror_path TEXT,
      default_branch TEXT NOT NULL DEFAULT 'main',
      allowed_companion_repos_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(allowed_companion_repos_json) AND json_type(allowed_companion_repos_json) = 'array'),
      named_checks_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(named_checks_json) AND json_type(named_checks_json) = 'array'),
      sandbox_profile_json TEXT NOT NULL DEFAULT '{}'
        CHECK(json_valid(sandbox_profile_json) AND json_type(sandbox_profile_json) = 'object'),
      permitted_connectors_json TEXT NOT NULL DEFAULT '[]'
        CHECK(json_valid(permitted_connectors_json) AND json_type(permitted_connectors_json) = 'array'),
      risk_rules_json TEXT NOT NULL DEFAULT '{}'
        CHECK(json_valid(risk_rules_json) AND json_type(risk_rules_json) = 'object'),
      effort_fallback_policy TEXT NOT NULL DEFAULT 'block_and_ask'
        CHECK(effort_fallback_policy IN ('block_and_ask', 'downgrade_to_haiku_standard')),
      pr_automation_reaches_prod TEXT NOT NULL DEFAULT 'unknown'
        CHECK(pr_automation_reaches_prod IN ('no', 'yes', 'unknown')),
      safe_publish_branch_prefix TEXT NOT NULL DEFAULT 'beam/',
      production_branch_patterns_json TEXT NOT NULL DEFAULT '["main","master","prod/*","release/*"]'
        CHECK(json_valid(production_branch_patterns_json) AND json_type(production_branch_patterns_json) = 'array'),
      policy_version INTEGER NOT NULL DEFAULT 1
        CHECK(policy_version >= 1),
      inserted_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
    """)
  end

  def down do
    execute("DROP TABLE IF EXISTS projects")
  end
end
