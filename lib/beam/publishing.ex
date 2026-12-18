defmodule Beam.Publishing do
  @moduledoc """
  Server-authorized, safety-gated, idempotent local branch delivery and Draft PR
  publication context (`IMPLEMENTATION_PLAN.md` §5.3, M7/M8).

  Key invariants:
  - `publish_gates/2` enforces ALL four publication requirements:
    1. `read_only_mode == false` (PR review runs can never publish or push),
    2. valid passing verification evidence for exact `runs.candidate_commit_sha`
       (and matching `frozen_reproducer_digest` when present),
    3. Critical review satisfied (`opus_final_review_candidate_sha == candidate_commit_sha`
       OR `human_critical_review_candidate_sha == candidate_commit_sha`),
    4. `Beam.Git.Safety.evaluate/2` (blocking remote push with
       `{:error, {:local_branch_only, safety_decision}}` and `push_count == 0`
       whenever `pr_automation_reaches_prod` is `'unknown'` or `'yes'`, or branch
       prefix/protected-pattern checks fail).
  - `publish_draft_pr/4` and `publish_task_attempt/2` ALWAYS persist an
    `external_actions` row (`action_kind: "git_create_pr"`, deterministic
    `idempotency_key`, `status: "in_flight"`) BEFORE calling the provider, ALWAYS
    invoke `Beam.Git.Publisher.find_existing_pr/3` BEFORE `push_branch/3` or
    `create_draft_pr/3`, and persist confirmed `remote_branch` + `PRIdentity`
    ONLY after the provider confirms.
  """

  alias Beam.Auth
  alias Beam.Schemas.ExternalAction

  @doc """
  Computes the complete observable publication gate report for `run_id`:
  - `writable?` (`read_only_mode == false`)
  - `has_candidate?`
  - `checks_valid?` (all required verification checks `valid` & passing for exact
    `runs.candidate_commit_sha`, plus matching `frozen_reproducer_digest`)
  - `critical_review_satisfied?` (`opus_final_review_candidate_sha == candidate_sha`
    OR `human_critical_review_candidate_sha == candidate_sha` for Critical runs)
  - `safety_allowed?` and `safety_decision` (`%Beam.Git.Safety.Decision{}`)
  """
  @spec publish_gates(String.t(), keyword()) :: {:ok, map()} | {:error, :run_not_found}
  defdelegate publish_gates(run_id, opts \\ []), to: Beam.Publishing.Delivery

  @doc """
  Server-authorized, `request_id`-deduplicated delivery of the verified candidate
  commit to a local branch ref (`refs/beam/runs/<run_id>` + local branch
  `refs/heads/<safe_publish_branch_prefix><slug>`) with ZERO remote pushes.
  """
  @spec deliver_local_branch(Auth.Operator.t() | term(), String.t(), map(), keyword()) ::
          {:ok, map()} | {:error, term()}
  defdelegate deliver_local_branch(actor, run_id, params \\ %{}, opts \\ []),
    to: Beam.Publishing.Delivery

  @doc """
  Server-authorized, `request_id`-deduplicated Draft PR publication.

  Enforces ALL `publish_gates/2` (rejecting `read_only_mode`, missing/expired
  checks, unsatisfied Critical review, or `Git.Safety` block — returning
  `{:error, {:local_branch_only, safety_decision}}` with `push_count == 0`).

  Inserts `external_actions` (`action_kind: "git_create_pr"`, deterministic
  `idempotency_key`, `status: "in_flight"`), ALWAYS calls
  `Beam.Git.Publisher.find_existing_pr/3` BEFORE `push_branch/3` and
  `create_draft_pr/3`, and persists confirmed `remote_branch` + `PRIdentity` ONLY
  after provider confirmation.
  """
  @spec publish_draft_pr(Auth.Operator.t() | term(), String.t(), map(), keyword()) ::
          {:ok, map()} | {:error, term()}
  defdelegate publish_draft_pr(actor, run_id, params \\ %{}, opts \\ []),
    to: Beam.Publishing.Delivery

  @doc """
  Executes a claimed `publish` task attempt through the exact same
  `publish_gates/2` + `external_actions` + `find_existing_pr/3` -> `push_branch/3`
  -> `create_draft_pr/3` pipeline.
  """
  @spec publish_task_attempt(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate publish_task_attempt(attempt_id, opts \\ []), to: Beam.Publishing.Delivery

  @doc """
  Shared crash-reconciliation entry point called by `Beam.Recovery.Reconciler`
  for `'in_flight'` / `'uncertain_needs_reconcile'` `'git_create_pr'` or
  `'git_push_branch'` `external_actions`.

  Calls `Beam.Git.Publisher.find_existing_pr/3` OUTSIDE any SQLite
  transaction and, when found, restores the exact accepted PR into SQLite with
  ZERO duplicate `create_draft_pr/3` calls.
  """
  @spec reconcile_external_publish_action(ExternalAction.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  defdelegate reconcile_external_publish_action(ext_action, opts \\ []), to: Beam.Publishing.Gates
end
