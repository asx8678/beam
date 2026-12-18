defmodule Beam.Approvals do
  @moduledoc """
  Server-authorized, single-use transactional approval and non-overridable
  policy-block engine (`IMPLEMENTATION_PLAN.md` §3.4(c), §5.2, M6).

  Key invariants:
  - Server-generated fields (`exact_operation`, `what_leaves_machine`,
    `what_test_receives`, `request_binding_digest`, `expires_at`) are strictly
    computed by Elixir (`Beam.Sandbox.Policy` + `Beam.Connectors.Source`)
    and kept separate from untrusted `agent_rationale`.
  - `blocked_no_override` records unconditionally reject every decision or
    forged override action with `{:error, :policy_blocked_no_override}`.
  - `decide/5` executes inside ONE SQLite `BEGIN IMMEDIATE` transaction,
    re-verifying `Beam.Auth.authorize!/3`, deduplicating via
    `command_receipts`, enforcing single-use transitions (`pending ->
    approved_consumed | denied`), checking `expires_at`, checking live commit /
    policy / inputs / binding-digest drift (guarding nullable `task_id`), and
    checking the uncertain-external-action reconciliation barrier.
  - `execute_approved_fetch/2` invokes `Beam.Connectors.Source.fetch_pinned/2`
    strictly OUTSIDE any SQLite transaction so DB locks are never held during
    connector I/O, records content-addressed `artifact_records`, attaches the
    read-only fixture to `tasks.input_refs_json`, and moves the task to `ready`.
  """

  alias Beam.Auth.Operator
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Schemas.PendingDecision

  @doc """
  Fetches a single `%PendingDecision{}` by ID, returning `nil` if not found.
  """
  @spec get_decision(String.t(), keyword()) :: PendingDecision.t() | nil
  defdelegate get_decision(id, opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Lists decisions for a specific `run_id` or `:all` runs, ordered newest first.

  Options:
  - `:status` — single status string or list of statuses
  - `:policy_outcome` — `"approval_needed"` or `"blocked"`
  - `:decision_kind` — filter by decision kind
  - `:task_id` — filter by task ID
  - `:limit` — optional row cap
  - `:repo` — Ecto repo module
  """
  @spec list_decisions(String.t() | :all | nil, keyword()) :: [PendingDecision.t()]
  defdelegate list_decisions(run_id_or_all \\ :all, opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Lists currently pending decisions (ordered soonest-expiring first).
  Pass `run_id: run_id` in `opts` to scope to a single run.
  """
  @spec list_pending(keyword()) :: [PendingDecision.t()]
  defdelegate list_pending(opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Creates a server-generated approval request (`pending_decisions`) inside a
  `BEGIN IMMEDIATE` transaction, moving any dependent task to
  `'awaiting_approval'` and broadcasting post-commit on `"run:\#{run_id}"` and
  `"approvals:pending"`.

  For `test_access_fetch` (or any request specifying `:resource` /
  `:external_resource`), evaluates `Beam.Sandbox.Policy.evaluate/2` and
  `Beam.Connectors.Source.describe_request/1` so all security-relevant
  descriptions and binding digests are strictly server-authored:
  - If policy evaluates to `:blocked`, persists a `blocked_no_override` record
    and returns `{:blocked, %PendingDecision{}}`.
  - If policy evaluates to `:automatic`, returns `{:automatic, %PolicyDecision{}}`.
  - If policy evaluates to `:approval_needed`, inserts (or deduplicates) the
    `'pending'` decision and returns `{:ok, %PendingDecision{}}`.
  """
  @spec create_request(map(), keyword()) ::
          {:ok, PendingDecision.t()}
          | {:blocked, PendingDecision.t()}
          | {:automatic, PolicyDecision.t()}
          | {:error, term()}
  defdelegate create_request(attrs, opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Persists a non-overridable policy block (`policy_outcome: "blocked"`,
  `status: "blocked_no_override"`) with policy rule, explanation, and concrete
  remediation; moves any dependent task (`task_id != nil`) to `'blocked'` and
  broadcasts post-commit on `"run:\#{run_id}"` and `"approvals:pending"`.
  """
  @spec create_blocked_record(map(), keyword()) ::
          {:ok, PendingDecision.t()} | {:error, term()}
  defdelegate create_blocked_record(attrs, opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Consumes or denies a pending decision atomically inside ONE SQLite
  `BEGIN IMMEDIATE` transaction per `IMPLEMENTATION_PLAN.md` §3.4(c).

  Primary signature: `decide(actor, decision_id, action, params \\\\ %{}, opts \\\\ [])`
  where `action` is `:fetch_once | :approve_once | :deny` (or string equivalent).

  Also accepts `(run_id, decision_id, action, params, %Beam.Auth.Operator{})`
  for compatibility with the §3.4(c) argument order.
  """
  @spec decide(
          Operator.t() | String.t() | term(),
          String.t(),
          atom() | String.t(),
          map(),
          keyword() | Operator.t()
        ) :: {:ok, map()} | {:error, term()}
  defdelegate decide(actor_or_run_id, decision_id, action, params \\ %{}, opts_or_actor \\ []),
    to: Beam.Approvals.Decisions

  @doc """
  Executes the pinned read-only connector fetch for an approved
  `test_access_fetch` decision strictly OUTSIDE any SQLite transaction.

  Idempotency & crash-safety:
  - If the associated `external_actions` row already `'succeeded'`, returns it
    without issuing a second fetch.
  - If the row is `'uncertain_needs_reconcile'`, refuses with
    `{:error, :reconcile_uncertain_fetch_first}` so restart reconciliation
    inspects the durable receipt first.
  - Transitions `'planned' -> 'in_flight'` BEFORE calling
    `Beam.Connectors.Source.fetch_pinned/2`, then persists the SHA-256
    `artifact_records` row, updates `external_actions` to `'succeeded'`,
    attaches the read-only fixture to `tasks.input_refs_json`, and moves the
    task to `'ready'`.
  """
  @spec execute_approved_fetch(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate execute_approved_fetch(decision_id, opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Atomically finalizes a connector fetch (or crash-recovered durable receipt)
  in SQLite: inserts `artifact_records`, marks `external_actions` `'succeeded'`,
  attaches the read-only fixture to `tasks.input_refs_json`, transitions the
  task from `'awaiting_approval'` to `'ready'`, and appends a `run_events` entry.

  Called by both `execute_approved_fetch/2` and `Beam.Recovery.Reconciler`.
  """
  @spec finalize_reconciled_fetch(String.t(), FetchResult.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  defdelegate finalize_reconciled_fetch(external_action_id, fetch_result, opts \\ []),
    to: Beam.Approvals.Decisions

  @doc """
  Marks all `'pending'` decisions whose `expires_at <= now_utc` as `'expired'`,
  moves any dependent `'awaiting_approval'` tasks to `'blocked'` / `'unverified'`
  (leaving independent tasks undisturbed), emits `decision_expired` events, and
  broadcasts post-commit.
  """
  @spec expire_stale_decisions(keyword()) ::
          {:ok, %{expired_ids: [String.t()], count: non_neg_integer(), events: list()}}
          | {:error, term()}
  defdelegate expire_stale_decisions(opts \\ []), to: Beam.Approvals.Decisions

  @doc """
  Proactively invalidates `'pending'` decisions for `run_id` due to commit,
  policy, check, input, or environment drift.

  Options:
  - `:task_id` — limit invalidation to a single task
  - `:candidate_commit_sha_not` — only invalidate decisions bound to a different candidate SHA
  - `:policy_version_lt` — only invalidate decisions bound to an older policy version
  - `:actor` — audit actor string (default `"system"`)
  - `:broadcast` — whether to broadcast post-commit (default `true`)
  - `:repo` — Ecto repo module
  """
  @spec invalidate_for_drift(String.t(), atom() | String.t(), keyword()) ::
          {:ok, %{invalidated_ids: [String.t()], count: non_neg_integer(), events: list()}}
          | {:error, term()}
  defdelegate invalidate_for_drift(run_id, reason, opts \\ []), to: Beam.Approvals.Requests
end
