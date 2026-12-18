defmodule Beam.Workflow.ProposalSchema do
  @moduledoc """
  JSON schema parser and normalizer for dynamic planner proposals and
  amendments covering all 11 Section 4.4 runtime workflow operations:

  1. `create_task`
  2. `create_subplan`
  3. `request_workers`
  4. `parallelize`
  5. `add_dependency`
  6. `revise_plan`
  7. `require_evidence`
  8. `request_verification`
  9. `request_test_access`
  10. `escalate`
  11. `complete_task`

  Supports both shorthand top-level `requested_workers` + `tasks[]` envelopes
  and explicit typed `operations[]` envelopes, normalizing shorthand keys into
  canonical typed operations before `Beam.Workflow.Validator` runs.
  """

  @doc "Lists all 11 supported operation names."
  @spec supported_operations() :: [String.t()]
  defdelegate supported_operations(), to: Beam.Workflow.ProposalSchema.Proposal

  @doc """
  Parses and validates a raw JSON string or Elixir map proposal into a
  canonical normalized map with `operations` list.
  """
  @spec parse(String.t() | map()) :: {:ok, map()} | {:error, map()}
  defdelegate parse(json), to: Beam.Workflow.ProposalSchema.Proposal

  @doc """
  Computes the canonical 64-character lowercase hex SHA-256 `query_fingerprint`
  for duplicate-task detection (`Beam.Workflow.LoopGuard` & SQLite
  `idx_tasks_dedup_active`).
  """
  @spec query_fingerprint(map()) :: String.t()
  defdelegate query_fingerprint(task_spec), to: Beam.Workflow.ProposalSchema.Proposal

  @doc """
  Validates and normalizes a single `task_spec` map.
  """
  @spec normalize_task_spec(map(), String.t() | nil) :: {:ok, map()} | {:error, map()}
  defdelegate normalize_task_spec(raw, default_profile \\ nil),
    to: Beam.Workflow.ProposalSchema.Proposal
end
