defmodule Beam.Verification.Runner do
  @moduledoc """
  Deterministic sandboxed verification & frozen reproducer runner
  (`IMPLEMENTATION_PLAN.md` §5.2, §5.3, M6/M7).

  Responsibilities:
  - Evaluates `Beam.Sandbox.Policy.evaluate/2` and executes checks strictly
    through `Beam.Sandbox.Manager.execute/2` (fail-closed on macOS unless
    `FakeRunner` in `:test` or a configured `LinuxWorker`).
  - Computes canonical `composite_binding_digest` and `frozen_reproducer_digest`,
    redacts & bounds raw outputs into `artifact_records`, and persists
    cryptographically bound `evidence_items`.
  - Freezes `runs.frozen_reproducer_digest` on baseline reproducer failure
    (`run_reproducer/3`) and verifies verbatim reproducer integrity before
    running candidate checks (`verify_candidate_commit/3` & `run_verification/3`),
    aborting immediately with `{:error, :reproducer_tampered}` if modified.
  - Re-evaluates evidence applicability (`evidence_applicability/3`) against
    current commit, inputs, check definition, environment, policy version, and
    freshness TTL for `ReviewLive` and `HistoryLive`.
  """

  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run

  @doc """
  Runs a `reproduce` task against `run.base_commit_sha` in a clean offline
  sandbox, verifies the expected failure occurs, freezes
  `runs.frozen_reproducer_digest`, records `evidence_items`
  (`evidence_kind: "reproduction_failure"`) and redacted `artifact_records`,
  and marks the `reproduce` task `completed` with `accepted_confirmed`.
  """
  @spec run_reproducer(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  defdelegate run_reproducer(task_id, attempt_id, opts \\ []),
    to: Beam.Verification.Runner.Reproducer

  @doc """
  Runs a `verify` task against the run's candidate commit (or `opts[:candidate_sha]`)
  in a fresh clean offline sandbox with approved read-only fixtures, verifying
  verbatim frozen reproducer integrity when `runs.frozen_reproducer_digest` is
  set, persisting redacted `artifact_records` and `evidence_items`
  (`evidence_kind: "verification_check"`).
  """
  @spec run_verification(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  defdelegate run_verification(task_id, attempt_id, opts \\ []),
    to: Beam.Verification.Runner.Candidate

  @doc """
  Verifies `candidate_sha` BEFORE Git CAS ref promotion (`Beam.Git.Integrator`
  Step 5).

  1. If `runs.frozen_reproducer_digest` is set, verifies the frozen reproducer
     file at `candidate_sha` (or `opts[:worktree_path]`) matches the frozen
     digest verbatim — aborting immediately with `{:error, :reproducer_tampered}`
     if tampered.
  2. Executes all required candidate checks (the frozen reproducer plus any
     registered/scheduled verification checks) in clean offline sandboxes under
     `'sandbox_slot'` (preserving strict lock ordering `'git_integration_slot'`
     -> `'sandbox_slot'`).
  3. Persists redacted `artifact_records` and `evidence_items`
     (`evidence_kind: "verification_check"`) bound to exact `candidate_sha`.

  Returns `{:ok, %{passed?: boolean(), evidence_ids: [String.t()], candidate_commit_sha: String.t(), results: [map()]}}`.
  """
  @spec verify_candidate_commit(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  defdelegate verify_candidate_commit(run_id, candidate_sha, opts \\ []),
    to: Beam.Verification.Runner.Candidate

  @doc """
  Pure/deterministic evidence applicability evaluator for `ReviewLive` and
  `HistoryLive`.

  Re-computes current `(commit_sha, inputs_digest, check_digest,
  frozen_reproducer_digest, environment_digest, policy_version)` and checks
  stored applicability + freshness TTL.

  Returns `:applicable` or `{:invalidated, reason_atom}`.
  """
  @spec evidence_applicability(EvidenceItem.t() | map(), Project.t() | map(), keyword()) ::
          :applicable | {:invalidated, atom()}
  defdelegate evidence_applicability(evidence_item, project, opts \\ []),
    to: Beam.Verification.Runner.Candidate

  @doc """
  Computes the canonical 64-character SHA-256 `frozen_reproducer_digest` over
  the reproducer path, reproducer file bytes digest, check command/definition,
  and sorted fixture digests.
  """
  @spec compute_frozen_reproducer_digest(map()) :: String.t()
  defdelegate compute_frozen_reproducer_digest(params), to: Beam.Verification.Runner.Candidate

  @doc """
  Verifies that if `run.frozen_reproducer_digest` is set, the reproducer file at
  `commit_sha` (or `opts[:worktree_path]`) has NOT been modified or deleted.

  Returns `:ok` or `{:error, :reproducer_tampered}`.
  """
  @spec verify_reproducer_integrity(Run.t(), Project.t(), String.t(), keyword()) ::
          :ok | {:error, :reproducer_tampered}
  defdelegate verify_reproducer_integrity(run, project, commit_sha, opts \\ []),
    to: Beam.Verification.Runner.Reproducer
end
