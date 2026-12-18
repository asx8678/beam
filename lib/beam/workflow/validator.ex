defmodule Beam.Workflow.Validator do
  @moduledoc """
  Pure server-side validator for planner proposals and runtime workflow
  amendments (`IMPLEMENTATION_PLAN.md` §4.4).

  Enforces all global admission invariants before `RevisionEngine` mutates SQLite:
  - Optimistic concurrency lock: `based_on_revision == run.current_plan_revision`.
  - Full-DAG Kahn topological sort rejecting cycles across existing + new edges.
  - Zero history rewrites: forbids superseding `completed` tasks.
  - Read-only enforcement: rejects `edit` and `publish` tasks when
    `run.read_only_mode == true`.
  - Never authorizes publication via amendment (`publish` tasks always start in
    `awaiting_approval` and reject `authorize_publish: true`).
  - Read-only auto-admission vs. scope-expansion approval gating (`edit`
    amendments introducing new write paths outside already-authorized write scope
    start in `awaiting_approval` with a `scope_expansion` decision).
  - Duplicate `query_fingerprint` deduplication (admitting only missing tasks in
    a discovery fan-out batch, or rejecting duplicate-only proposals).
  - Subplan depth (`<= 3`), fan-out caps, budget & deadline bounds, and
    `parallelize` independence + non-overlapping write-path checks.
  """

  @doc """
  Validates a raw or parsed proposal against `state` (`%{run, project, tasks, dependencies}`).

  Returns `{:ok, validated_plan}` or `{:error, %{code: atom(), reason: String.t(), details: map()}}`.
  """
  @spec validate(String.t() | map(), map(), keyword()) :: {:ok, map()} | {:error, map()}
  defdelegate validate(raw_proposal, state, opts \\ []), to: Beam.Workflow.Validator.Admission

  @doc """
  Runs Kahn's topological sort on a directed graph (`nodes` list/MapSet, `edges`
  list of `{from_dep, to_dependent}` tuples).

  Returns `{:ok, topo_order}` or `{:error, :cycle_detected}`.
  """
  @spec kahn_sort(Enumerable.t(), [{String.t(), String.t()}]) ::
          {:ok, [String.t()]} | {:error, :cycle_detected}
  defdelegate kahn_sort(nodes, edges), to: Beam.Workflow.Validator.Admission

  @doc """
  Checks whether two normalized POSIX write paths overlap using the exact
  prefix rule enforced by `Beam.Scheduler`.
  """
  @spec paths_overlap?(String.t(), String.t()) :: boolean()
  defdelegate paths_overlap?(a, b), to: Beam.Workflow.Validator.Admission
end
